package s3

import (
	"encoding/xml"
	"maps"
	"slices"
	"strings"
	"time"
)

const day = 24 * time.Hour

// lifecycleConfiguration is the wire form of a lifecycle configuration.
type lifecycleConfiguration struct {
	XMLName xml.Name
	Rules   []lifecycleRuleXML `xml:"Rule"`
}

type lifecycleRuleXML struct {
	ID                             string               `xml:"ID,omitempty"`
	Prefix                         *string              `xml:"Prefix"` // the legacy, filter-less form
	Filter                         *lifecycleFilterXML  `xml:"Filter"`
	Status                         string               `xml:"Status"`
	Expiration                     *expirationXML       `xml:"Expiration"`
	Transitions                    []transitionXML      `xml:"Transition"`
	NoncurrentVersionTransitions   []noncurrentTransXML `xml:"NoncurrentVersionTransition"`
	NoncurrentVersionExpiration    *noncurrentXML       `xml:"NoncurrentVersionExpiration"`
	AbortIncompleteMultipartUpload *abortXML            `xml:"AbortIncompleteMultipartUpload"`
}

type lifecycleFilterXML struct {
	Prefix                *string          `xml:"Prefix"`
	Tag                   *tagXML          `xml:"Tag"`
	ObjectSizeGreaterThan int64            `xml:"ObjectSizeGreaterThan,omitempty"`
	ObjectSizeLessThan    int64            `xml:"ObjectSizeLessThan,omitempty"`
	And                   *lifecycleAndXML `xml:"And"`
}

type lifecycleAndXML struct {
	Prefix                string   `xml:"Prefix,omitempty"`
	Tags                  []tagXML `xml:"Tag"`
	ObjectSizeGreaterThan int64    `xml:"ObjectSizeGreaterThan,omitempty"`
	ObjectSizeLessThan    int64    `xml:"ObjectSizeLessThan,omitempty"`
}

type expirationXML struct {
	Days                      int    `xml:"Days,omitempty"`
	Date                      string `xml:"Date,omitempty"`
	ExpiredObjectDeleteMarker bool   `xml:"ExpiredObjectDeleteMarker,omitempty"`
}

type transitionXML struct {
	Days         *int   `xml:"Days"`
	Date         string `xml:"Date,omitempty"`
	StorageClass string `xml:"StorageClass"`
}

type noncurrentTransXML struct {
	NoncurrentDays          *int   `xml:"NoncurrentDays"`
	NewerNoncurrentVersions int    `xml:"NewerNoncurrentVersions,omitempty"`
	StorageClass            string `xml:"StorageClass"`
}

type noncurrentXML struct {
	NoncurrentDays          int `xml:"NoncurrentDays,omitempty"`
	NewerNoncurrentVersions int `xml:"NewerNoncurrentVersions,omitempty"`
}

type abortXML struct {
	DaysAfterInitiation int `xml:"DaysAfterInitiation"`
}

// maxLifecycleRules is the most rules a configuration may have.
const maxLifecycleRules = 1000

// maxNewerNoncurrentVersions bounds NewerNoncurrentVersions (1 to 100).
const maxNewerNoncurrentVersions = 100

// transitionStorageClasses are the storage classes a transition may name.
var transitionStorageClasses = map[string]bool{
	"GLACIER": true, "STANDARD_IA": true, "ONEZONE_IA": true, "INTELLIGENT_TIERING": true,
	"DEEP_ARCHIVE": true, "GLACIER_IR": true,
}

// rulesFromXML converts a wire configuration into rules.
func rulesFromXML(cfg lifecycleConfiguration) ([]LifecycleRule, error) {
	if len(cfg.Rules) == 0 || len(cfg.Rules) > maxLifecycleRules {
		return nil, errMalformedXML()
	}
	rules := make([]LifecycleRule, 0, len(cfg.Rules))
	for _, x := range cfg.Rules {
		r, err := ruleFromXML(x)
		if err != nil {
			return nil, err
		}
		rules = append(rules, r)
	}
	return rules, validateLifecycle(rules)
}

func ruleFromXML(x lifecycleRuleXML) (LifecycleRule, error) {
	if x.Status != "Enabled" && x.Status != "Disabled" {
		return LifecycleRule{}, errMalformedXML()
	}
	r := LifecycleRule{ID: x.ID, Disabled: x.Status == "Disabled"}
	if x.Prefix != nil {
		r.Prefix = *x.Prefix
	}
	if f := x.Filter; f != nil {
		if err := r.setFilter(f); err != nil {
			return LifecycleRule{}, err
		}
	}
	if e := x.Expiration; e != nil {
		r.ExpirationDays, r.ExpiredObjectDeleteMarker = e.Days, e.ExpiredObjectDeleteMarker
		if e.Date != "" {
			date, err := time.Parse(time.RFC3339, e.Date)
			if err != nil {
				return LifecycleRule{}, errInvalidArgument("The lifecycle expiration date is not an ISO 8601 date.")
			}
			r.ExpirationDate = date
		}
	}
	for _, t := range x.Transitions {
		tr := LifecycleTransition{Days: t.Days, StorageClass: t.StorageClass}
		if t.Date != "" {
			date, err := time.Parse(time.RFC3339, t.Date)
			if err != nil {
				return LifecycleRule{}, errInvalidArgument("The lifecycle transition date is not an ISO 8601 date.")
			}
			tr.Date = &date
		}
		r.Transitions = append(r.Transitions, tr)
	}
	for _, t := range x.NoncurrentVersionTransitions {
		r.NoncurrentVersionTransitions = append(r.NoncurrentVersionTransitions, LifecycleNoncurrentTransition{
			NoncurrentDays: t.NoncurrentDays, NewerNoncurrentVersions: t.NewerNoncurrentVersions, StorageClass: t.StorageClass,
		})
	}
	if n := x.NoncurrentVersionExpiration; n != nil {
		r.NoncurrentDays, r.NewerNoncurrentVersions = n.NoncurrentDays, n.NewerNoncurrentVersions
	}
	if a := x.AbortIncompleteMultipartUpload; a != nil {
		r.AbortIncompleteUploadDays = a.DaysAfterInitiation
	}
	usesNewer := r.NewerNoncurrentVersions != 0
	for _, t := range r.NoncurrentVersionTransitions {
		usesNewer = usesNewer || t.NewerNoncurrentVersions != 0
	}
	if usesNewer && x.Filter == nil {
		// Documented: "If you don't specify a <Filter> element, Amazon S3
		// generates an InvalidRequest error".
		return LifecycleRule{}, errInvalidRequest("NewerNoncurrentVersions requires a Filter element in the lifecycle rule.")
	}
	return r, nil
}

// setFilter reads a Filter: a prefix, one tag, a size bound, or an And of
// several of them.
func (r *LifecycleRule) setFilter(f *lifecycleFilterXML) error {
	single := 0
	if f.Prefix != nil {
		r.Prefix = *f.Prefix
		single++
	}
	if f.Tag != nil {
		r.Tags = map[string]string{f.Tag.Key: f.Tag.Value}
		single++
	}
	if f.ObjectSizeGreaterThan != 0 || f.ObjectSizeLessThan != 0 {
		r.ObjectSizeGreaterThan, r.ObjectSizeLessThan = f.ObjectSizeGreaterThan, f.ObjectSizeLessThan
		single++
	}
	if a := f.And; a != nil {
		if single > 0 {
			return errMalformedXML() // the filter is one predicate or an And
		}
		r.Prefix = a.Prefix
		r.ObjectSizeGreaterThan, r.ObjectSizeLessThan = a.ObjectSizeGreaterThan, a.ObjectSizeLessThan
		if len(a.Tags) > 0 {
			r.Tags = make(map[string]string, len(a.Tags))
			for _, t := range a.Tags {
				if _, dup := r.Tags[t.Key]; dup {
					return errInvalidArgument("Duplicate Tag Keys are not allowed.")
				}
				r.Tags[t.Key] = t.Value
			}
		}
	}
	for k, v := range r.Tags {
		if err := validateTag(k, v); err != nil {
			return err
		}
	}
	return nil
}

func validateLifecycle(rules []LifecycleRule) error {
	for _, r := range rules {
		if r.ExpirationDays < 0 || r.NoncurrentDays < 0 || r.AbortIncompleteUploadDays < 0 {
			return errInvalidArgument("Lifecycle day counts must be positive.")
		}
		if r.ExpirationDays > 0 && !r.ExpirationDate.IsZero() {
			return errMalformedXML()
		}
		if r.NewerNoncurrentVersions < 0 || r.NewerNoncurrentVersions > maxNewerNoncurrentVersions {
			return errInvalidArgument("NewerNoncurrentVersions must be between 1 and 100.")
		}
		if err := validateTransitions(r); err != nil {
			return err
		}
	}
	return nil
}

// validateTransitions checks the transition actions of a rule: a valid
// storage class, exactly one of Days (0 or more) and Date (at midnight UTC),
// and no mix of Date and Days actions in the rule.
func validateTransitions(r LifecycleRule) error {
	days, dates := r.ExpirationDays > 0, !r.ExpirationDate.IsZero()
	for _, t := range r.Transitions {
		if !transitionStorageClasses[t.StorageClass] {
			return errInvalidStorageClass(t.StorageClass)
		}
		if (t.Days == nil) == (t.Date == nil) {
			return errInvalidArgument("A Transition needs exactly one of Days and Date.")
		}
		if t.Days != nil && *t.Days < 0 {
			return errInvalidArgument("'Days' in Transition action must be nonnegative.")
		}
		if t.Date != nil && !t.Date.UTC().Equal(t.Date.UTC().Truncate(day)) {
			return errInvalidArgument("'Date' must be at midnight GMT.")
		}
		days, dates = days || t.Days != nil, dates || t.Date != nil
	}
	if days && dates {
		return errInvalidRequest("Found mixed 'Date' and 'Days' based Expiration and Transition actions in lifecycle rule for prefix '" +
			r.Prefix + "'")
	}
	for _, t := range r.NoncurrentVersionTransitions {
		if !transitionStorageClasses[t.StorageClass] {
			return errInvalidStorageClass(t.StorageClass)
		}
		if t.NoncurrentDays == nil || *t.NoncurrentDays < 0 {
			return errInvalidArgument("A NoncurrentVersionTransition needs a nonnegative NoncurrentDays.")
		}
		if t.NewerNoncurrentVersions < 0 || t.NewerNoncurrentVersions > maxNewerNoncurrentVersions {
			return errInvalidArgument("NewerNoncurrentVersions must be between 1 and 100.")
		}
	}
	return nil
}

// rulesToXML is the wire form a GET returns.
func rulesToXML(rules []LifecycleRule) lifecycleConfiguration {
	var cfg lifecycleConfiguration
	for _, r := range rules {
		x := lifecycleRuleXML{ID: r.ID, Status: "Enabled", Filter: filterToXML(r)}
		if r.Disabled {
			x.Status = "Disabled"
		}
		if r.ExpirationDays > 0 || !r.ExpirationDate.IsZero() || r.ExpiredObjectDeleteMarker {
			x.Expiration = &expirationXML{Days: r.ExpirationDays, ExpiredObjectDeleteMarker: r.ExpiredObjectDeleteMarker}
			if !r.ExpirationDate.IsZero() {
				x.Expiration.Date = r.ExpirationDate.UTC().Format(timeFormatXML)
			}
		}
		for _, t := range r.Transitions {
			tx := transitionXML{Days: t.Days, StorageClass: t.StorageClass}
			if t.Date != nil {
				tx.Date = t.Date.UTC().Format(timeFormatXML)
			}
			x.Transitions = append(x.Transitions, tx)
		}
		for _, t := range r.NoncurrentVersionTransitions {
			x.NoncurrentVersionTransitions = append(x.NoncurrentVersionTransitions, noncurrentTransXML{
				NoncurrentDays: t.NoncurrentDays, NewerNoncurrentVersions: t.NewerNoncurrentVersions, StorageClass: t.StorageClass,
			})
		}
		if r.NoncurrentDays > 0 || r.NewerNoncurrentVersions > 0 {
			x.NoncurrentVersionExpiration = &noncurrentXML{NoncurrentDays: r.NoncurrentDays, NewerNoncurrentVersions: r.NewerNoncurrentVersions}
		}
		if r.AbortIncompleteUploadDays > 0 {
			x.AbortIncompleteMultipartUpload = &abortXML{DaysAfterInitiation: r.AbortIncompleteUploadDays}
		}
		cfg.Rules = append(cfg.Rules, x)
	}
	return cfg
}

// filterToXML is a rule's Filter: a lone tag as Tag, a size bound or several
// predicates as an And, otherwise the prefix.
func filterToXML(r LifecycleRule) *lifecycleFilterXML {
	sized := r.ObjectSizeGreaterThan > 0 || r.ObjectSizeLessThan > 0
	if len(r.Tags) == 1 && r.Prefix == "" && !sized {
		for k, v := range r.Tags {
			return &lifecycleFilterXML{Tag: &tagXML{Key: k, Value: v}}
		}
	}
	if len(r.Tags) == 0 && !sized {
		prefix := r.Prefix
		return &lifecycleFilterXML{Prefix: &prefix}
	}
	and := &lifecycleAndXML{Prefix: r.Prefix, ObjectSizeGreaterThan: r.ObjectSizeGreaterThan, ObjectSizeLessThan: r.ObjectSizeLessThan}
	for _, k := range slices.Sorted(maps.Keys(r.Tags)) {
		and.Tags = append(and.Tags, tagXML{Key: k, Value: r.Tags[k]})
	}
	return &lifecycleFilterXML{And: and}
}

// ExpireLifecycle applies the Expiration, NoncurrentVersionExpiration
// (with NewerNoncurrentVersions) and AbortIncompleteMultipartUpload rules of
// every bucket, with their prefix, tag and size filters, at the injected
// clock's time; transitions are not applied, as every object stays in
// STANDARD. It returns and returns how many current objects it expired plus how
// many versions, delete markers and uploads it removed. Nothing expires in
// the background: a test or a host calls this when it wants time to act.
func (s *Service) ExpireLifecycle() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	n := 0
	for _, b := range s.buckets {
		for _, r := range b.lifecycle {
			if !r.Disabled {
				n += b.applyRule(r, now)
			}
		}
	}
	return n
}

func (b *bucket) applyRule(r LifecycleRule, now time.Time) int {
	n := 0
	for _, key := range b.sortedKeys() {
		if strings.HasPrefix(key, r.Prefix) {
			n += b.expireKey(r, key, now)
		}
	}
	for id, u := range b.uploads {
		if r.AbortIncompleteUploadDays > 0 && strings.HasPrefix(u.key, r.Prefix) &&
			!now.Before(expiryOf(u.initiated, r.AbortIncompleteUploadDays)) {
			delete(b.uploads, id)
			n++
		}
	}
	return n
}

func (b *bucket) expireKey(r LifecycleRule, key string, now time.Time) int {
	n := 0
	if cur := b.current(key); cur != nil && b.ruleMatches(r, cur) && r.currentExpired(cur.lastModified, now) {
		b.deleteKey(key, now)
		n++
	}
	if r.NoncurrentDays > 0 || r.NewerNoncurrentVersions > 0 {
		versions := b.objects[key]
		kept := make([]*object, 0, len(versions))
		for i, v := range versions {
			// A version became noncurrent when its successor was written.
			// The NewerNoncurrentVersions newest noncurrent versions stay.
			newerNoncurrent := len(versions) - 2 - i
			if i < len(versions)-1 && newerNoncurrent >= r.NewerNoncurrentVersions && b.ruleMatches(r, v) &&
				!now.Before(expiryOf(versions[i+1].lastModified, r.NoncurrentDays)) {
				n++
				continue
			}
			kept = append(kept, v)
		}
		b.setVersions(key, kept)
	}
	if versions := b.objects[key]; r.ExpiredObjectDeleteMarker && len(versions) == 1 && versions[0].deleteMarker {
		b.setVersions(key, nil)
		n++
	}
	return n
}

// ruleMatches tells whether a version is under a rule's size and tag
// filters (the caller has checked the prefix).
func (b *bucket) ruleMatches(r LifecycleRule, v *object) bool {
	if !r.sizeMatches(v.size()) {
		return false
	}
	if len(r.Tags) == 0 {
		return true
	}
	tags := b.objectTags[tagTarget{key: v.key, versionID: v.versionID}]
	for k, want := range r.Tags {
		if got, ok := tags[k]; !ok || got != want {
			return false
		}
	}
	return true
}

func (r LifecycleRule) sizeMatches(size int64) bool {
	return (r.ObjectSizeGreaterThan == 0 || size > r.ObjectSizeGreaterThan) &&
		(r.ObjectSizeLessThan == 0 || size < r.ObjectSizeLessThan)
}

func (r LifecycleRule) currentExpired(created, now time.Time) bool {
	if !r.ExpirationDate.IsZero() && !now.Before(r.ExpirationDate) {
		return true
	}
	return r.ExpirationDays > 0 && !now.Before(expiryOf(created, r.ExpirationDays))
}

// expiryOf is start plus days, rounded up to the next midnight UTC, which is
// how S3 schedules lifecycle actions.
func expiryOf(start time.Time, days int) time.Time {
	t := start.UTC().Add(time.Duration(days) * day)
	midnight := t.Truncate(day)
	if midnight.Equal(t) {
		return t
	}
	return midnight.Add(day)
}
