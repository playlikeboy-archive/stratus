package s3

import (
	"encoding/xml"
	"net/http"
	"net/url"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// Object lock: a bucket created with it (or given it with a PutObjectLock-
// Configuration once versioned) can hold object versions under a retention
// period or a legal hold. DeleteObject of a version is refused while one
// holds; a delete that creates a delete marker is not, as in S3. Lifecycle
// expiry does not look at locks.

const (
	modeGovernance = "GOVERNANCE"
	modeCompliance = "COMPLIANCE"
)

// objectLockConfig is a bucket's object lock configuration.
type objectLockConfig struct {
	// Mode, with Days or Years, is the default retention of new versions; empty: none.
	Mode  string `json:"mode,omitempty"`
	Days  int    `json:"days,omitempty"`
	Years int    `json:"years,omitempty"`
}

// objectState is what changes after an object version is stored: its ACL,
// retention and legal hold. It is read and written under the service's lock only.
type objectState struct {
	ACL       *aclPolicy `json:"acl,omitempty"`
	Mode      string     `json:"mode,omitempty"`
	Until     time.Time  `json:"until,omitzero"`
	LegalHold string     `json:"legalHold,omitempty"` // "ON", "OFF" or empty: never set
}

func (o *object) stateForWrite() *objectState {
	if o.state == nil {
		o.state = &objectState{}
	}
	return o.state
}

func (st *objectState) clone() *objectState {
	if st == nil {
		return nil
	}
	c := *st
	c.ACL = st.ACL.clone()
	return &c
}

func errNoObjectLockConfiguration() *awsapi.Error {
	return s3Error(http.StatusNotFound, "NoSuchObjectLockConfiguration",
		"The specified object does not have a ObjectLock configuration")
}

func errObjectLockMissing() *awsapi.Error {
	return errInvalidRequest("Bucket is missing Object Lock Configuration")
}

func errLocked() *awsapi.Error {
	return errAccessDenied("Access Denied because object protected by object lock.")
}

type objectLockConfigurationXML struct {
	XMLName           xml.Name `xml:"ObjectLockConfiguration"`
	ObjectLockEnabled string   `xml:"ObjectLockEnabled,omitempty"`
	Rule              *struct {
		DefaultRetention struct {
			Mode  string `xml:"Mode"`
			Days  int    `xml:"Days"`
			Years int    `xml:"Years"`
		} `xml:"DefaultRetention"`
	} `xml:"Rule"`
}

type objectLockOutXML struct {
	XMLName           xml.Name        `xml:"ObjectLockConfiguration"`
	ObjectLockEnabled string          `xml:"ObjectLockEnabled"`
	Rule              *objectLockRule `xml:"Rule"`
}

type objectLockRule struct {
	DefaultRetention struct {
		Mode  string `xml:"Mode"`
		Days  int    `xml:"Days,omitempty"`
		Years int    `xml:"Years,omitempty"`
	} `xml:"DefaultRetention"`
}

func (s *Service) putObjectLockConfiguration(w http.ResponseWriter, r *http.Request, name string) error {
	var doc objectLockConfigurationXML
	if err := readXML(r, &doc); err != nil {
		return err
	}
	if doc.ObjectLockEnabled != "Enabled" {
		return errMalformedXML()
	}
	cfg := &objectLockConfig{}
	if doc.Rule != nil {
		d := doc.Rule.DefaultRetention
		if (d.Mode != modeGovernance && d.Mode != modeCompliance) || (d.Days > 0) == (d.Years > 0) || d.Days < 0 || d.Years < 0 {
			return errMalformedXML()
		}
		cfg.Mode, cfg.Days, cfg.Years = d.Mode, d.Days, d.Years
	}
	if err := s.updateBucket(name, func(b *bucket) error {
		if b.versioning != versioningEnabled {
			return errInvalidBucketState("Versioning must be 'Enabled' on the bucket to apply a Object Lock configuration")
		}
		b.cfg.ObjectLock = cfg
		return nil
	}); err != nil {
		return err
	}
	w.WriteHeader(http.StatusOK)
	return nil
}

func (s *Service) getObjectLockConfiguration(w http.ResponseWriter, name string) error {
	cfg, err := withBucket(s, name, func(b *bucket) *objectLockConfig {
		if b.cfg.ObjectLock == nil {
			return nil
		}
		c := *b.cfg.ObjectLock
		return &c
	})
	if err != nil {
		return err
	}
	if cfg == nil {
		return errNoSuchObjectLockConf()
	}
	out := objectLockOutXML{XMLName: xmlName("ObjectLockConfiguration"), ObjectLockEnabled: "Enabled"}
	if cfg.Mode != "" {
		rule := &objectLockRule{}
		rule.DefaultRetention.Mode, rule.DefaultRetention.Days, rule.DefaultRetention.Years = cfg.Mode, cfg.Days, cfg.Years
		out.Rule = rule
	}
	writeXML(w, out)
	return nil
}

// defaultRetentionUntil is when the bucket's default retention, applied to a
// version stored at now, ends; zero when the bucket has none.
func (c *objectLockConfig) defaultRetentionUntil(now time.Time) time.Time {
	if c == nil || c.Mode == "" {
		return time.Time{}
	}
	return now.AddDate(c.Years, 0, c.Days)
}

// applyObjectLock gives a version about to be stored its retention: the one
// its request asked for, else the bucket's default. The caller holds s.mu.
func (s *Service) applyObjectLock(b *bucket, obj *object) error {
	if obj.state != nil && (obj.state.Mode != "" || obj.state.LegalHold != "") && b.cfg.ObjectLock == nil {
		return errObjectLockMissing()
	}
	if b.cfg.ObjectLock == nil || (obj.state != nil && obj.state.Mode != "") {
		return nil
	}
	if until := b.cfg.ObjectLock.defaultRetentionUntil(s.clock.Now()); !until.IsZero() {
		st := obj.stateForWrite()
		st.Mode, st.Until = b.cfg.ObjectLock.Mode, until
	}
	return nil
}

// lockHeadersOf reads the x-amz-object-lock-* headers of a write.
func lockHeadersOf(h http.Header, now time.Time) (mode string, until time.Time, hold string, err error) {
	mode, rawUntil, hold := h.Get("x-amz-object-lock-mode"), h.Get("x-amz-object-lock-retain-until-date"), h.Get("x-amz-object-lock-legal-hold")
	if (mode == "") != (rawUntil == "") {
		return "", time.Time{}, "", errInvalidArgument("x-amz-object-lock-retain-until-date and x-amz-object-lock-mode must both be supplied")
	}
	if mode != "" {
		if mode != modeGovernance && mode != modeCompliance {
			return "", time.Time{}, "", errInvalidArgument("Unknown wormMode directive.")
		}
		if until, err = time.Parse(time.RFC3339, rawUntil); err != nil {
			return "", time.Time{}, "", errInvalidArgument("The retain until date must be provided in ISO 8601 format")
		}
		if !until.After(now) {
			return "", time.Time{}, "", errInvalidArgument("The retain until date must be in the future!")
		}
	}
	if hold != "" && hold != "ON" && hold != "OFF" {
		return "", time.Time{}, "", errInvalidArgument("Legal Hold must be either ON or OFF")
	}
	return mode, until.UTC(), hold, nil
}

// retentionActive tells whether the version is under retention at now.
func (st *objectState) retentionActive(now time.Time) bool {
	return st != nil && st.Mode != "" && now.Before(st.Until)
}

// checkDeleteVersion refuses to delete a version that is under a legal
// hold or retention; governance retention gives way to the bypass header.
func (s *Service) checkDeleteVersion(o *object, bypassGovernance bool) error {
	st := o.state
	if st == nil {
		return nil
	}
	if st.LegalHold == "ON" {
		return errLocked()
	}
	if st.retentionActive(s.clock.Now()) && (st.Mode == modeCompliance || !bypassGovernance) {
		return errLocked()
	}
	return nil
}

// lockHeaders sets the x-amz-object-lock-* headers of a GET or HEAD.
func (s *Service) lockHeaders(h http.Header, bucketName string, o *object) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, ok := s.buckets[bucketName]
	if !ok || b.cfg.ObjectLock == nil || o.state == nil {
		return
	}
	if o.state.Mode != "" {
		h.Set("x-amz-object-lock-mode", o.state.Mode)
		h.Set("x-amz-object-lock-retain-until-date", o.state.Until.UTC().Format(time.RFC3339))
	}
	if o.state.LegalHold != "" {
		h.Set("x-amz-object-lock-legal-hold", o.state.LegalHold)
	}
}

type retentionXML struct {
	XMLName         xml.Name `xml:"Retention"`
	Mode            string   `xml:"Mode,omitempty"`
	RetainUntilDate string   `xml:"RetainUntilDate,omitempty"`
}

// lockedVersion resolves the version a retention or legal hold request names.
// The caller holds s.mu.
func lockedVersion(b *bucket, key, versionID string) (*object, error) {
	if b.cfg.ObjectLock == nil {
		return nil, errObjectLockMissing()
	}
	return resolveTagTarget(b, key, versionID)
}

func (s *Service) putObjectRetention(w http.ResponseWriter, r *http.Request, bucketName, key string, q url.Values) error {
	var doc retentionXML
	if err := readXML(r, &doc); err != nil {
		return err
	}
	bypass := r.Header.Get("x-amz-bypass-governance-retention") == "true"
	var until time.Time
	if doc.Mode != "" || doc.RetainUntilDate != "" {
		if doc.Mode != modeGovernance && doc.Mode != modeCompliance {
			return errMalformedXML()
		}
		var err error
		if until, err = time.Parse(time.RFC3339, doc.RetainUntilDate); err != nil {
			return errMalformedXML()
		}
	}
	var target *object
	if err := s.updateBucket(bucketName, func(b *bucket) error {
		o, err := lockedVersion(b, key, q.Get("versionId"))
		if err != nil {
			return err
		}
		now := s.clock.Now()
		if doc.Mode != "" && !until.After(now) {
			return errInvalidArgument("The retain until date must be in the future!")
		}
		if st := o.state; st.retentionActive(now) {
			upgrade := st.Mode == modeGovernance && doc.Mode == modeCompliance
			shortens := (doc.Mode != st.Mode && !upgrade) || until.Before(st.Until)
			if (st.Mode == modeCompliance && shortens) || (st.Mode == modeGovernance && shortens && !bypass) {
				return errLocked()
			}
		}
		st := o.stateForWrite()
		st.Mode, st.Until = doc.Mode, until.UTC()
		target = o
		return nil
	}); err != nil {
		return err
	}
	setVersionHeader(w.Header(), target)
	w.WriteHeader(http.StatusOK)
	return nil
}

func (s *Service) getObjectRetention(w http.ResponseWriter, bucketName, key string, q url.Values) error {
	s.mu.RLock()
	b, err := s.bucketOf(bucketName)
	var o *object
	var mode string
	var until time.Time
	if err == nil {
		o, err = lockedVersion(b, key, q.Get("versionId"))
	}
	if err == nil && (o.state == nil || o.state.Mode == "") {
		err = errNoObjectLockConfiguration()
	}
	if err == nil {
		mode, until = o.state.Mode, o.state.Until
	}
	s.mu.RUnlock()
	if err != nil {
		return err
	}
	setVersionHeader(w.Header(), o)
	writeXML(w, retentionXML{XMLName: xmlName("Retention"), Mode: mode, RetainUntilDate: xmlTime(until)})
	return nil
}

type legalHoldXML struct {
	XMLName xml.Name `xml:"LegalHold"`
	Status  string   `xml:"Status"`
}

func (s *Service) putObjectLegalHold(w http.ResponseWriter, r *http.Request, bucketName, key string, q url.Values) error {
	var doc legalHoldXML
	if err := readXML(r, &doc); err != nil {
		return err
	}
	if doc.Status != "ON" && doc.Status != "OFF" {
		return errMalformedXML()
	}
	var target *object
	if err := s.updateBucket(bucketName, func(b *bucket) error {
		o, err := lockedVersion(b, key, q.Get("versionId"))
		if err != nil {
			return err
		}
		o.stateForWrite().LegalHold = doc.Status
		target = o
		return nil
	}); err != nil {
		return err
	}
	setVersionHeader(w.Header(), target)
	w.WriteHeader(http.StatusOK)
	return nil
}

func (s *Service) getObjectLegalHold(w http.ResponseWriter, bucketName, key string, q url.Values) error {
	s.mu.RLock()
	b, err := s.bucketOf(bucketName)
	var o *object
	var status string
	if err == nil {
		o, err = lockedVersion(b, key, q.Get("versionId"))
	}
	if err == nil && (o.state == nil || o.state.LegalHold == "") {
		err = errNoObjectLockConfiguration()
	}
	if err == nil {
		status = o.state.LegalHold
	}
	s.mu.RUnlock()
	if err != nil {
		return err
	}
	setVersionHeader(w.Header(), o)
	writeXML(w, legalHoldXML{XMLName: xmlName("LegalHold"), Status: status})
	return nil
}
