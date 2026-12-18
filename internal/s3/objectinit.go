package s3

import (
	"encoding/xml"
	"net/http"
	"slices"
	"strings"
)

// encInfo is the server-side encryption an object is stored with. Nothing is
// encrypted: the settings are kept and echoed, as S3 reports them.
type encInfo struct {
	Algorithm string `json:"algorithm,omitempty"`
	KMSKeyID  string `json:"kmsKeyId,omitempty"`
	BucketKey string `json:"bucketKey,omitempty"` // "true" or "false"; empty: not stated
}

var sseAlgorithms = []string{"AES256", "aws:kms", "aws:kms:dsse"}

const defaultSSE = "AES256"

func encFromHeaders(h http.Header) (encInfo, error) {
	e := encInfo{
		Algorithm: h.Get("x-amz-server-side-encryption"),
		KMSKeyID:  h.Get("x-amz-server-side-encryption-aws-kms-key-id"),
		BucketKey: h.Get("x-amz-server-side-encryption-bucket-key-enabled"),
	}
	if e.Algorithm != "" && !slices.Contains(sseAlgorithms, e.Algorithm) {
		return encInfo{}, errInvalidArgument("The encryption method specified is not supported")
	}
	if e.KMSKeyID != "" && e.Algorithm != "aws:kms" && e.Algorithm != "aws:kms:dsse" {
		return encInfo{}, errInvalidArgument("The encryption method specified is not supported")
	}
	return e, nil
}

func setEncryptionHeaders(h http.Header, e encInfo) {
	if e.Algorithm == "" {
		return
	}
	h.Set("x-amz-server-side-encryption", e.Algorithm)
	if e.KMSKeyID != "" {
		h.Set("x-amz-server-side-encryption-aws-kms-key-id", e.KMSKeyID)
	}
	if e.BucketKey != "" {
		h.Set("x-amz-server-side-encryption-bucket-key-enabled", e.BucketKey)
	}
}

type encryptionConfigurationXML struct {
	XMLName xml.Name `xml:"ServerSideEncryptionConfiguration"`
	Rules   []struct {
		Default struct {
			Algorithm string `xml:"SSEAlgorithm"`
			KMSKeyID  string `xml:"KMSMasterKeyID"`
		} `xml:"ApplyServerSideEncryptionByDefault"`
		BucketKeyEnabled bool `xml:"BucketKeyEnabled"`
	} `xml:"Rule"`
}

// validateEncryption checks a ServerSideEncryptionConfiguration document.
func validateEncryption(doc string) error {
	var cfg encryptionConfigurationXML
	if err := xml.Unmarshal([]byte(doc), &cfg); err != nil || len(cfg.Rules) == 0 {
		return errMalformedXML()
	}
	for _, r := range cfg.Rules {
		if !slices.Contains(sseAlgorithms, r.Default.Algorithm) {
			return errMalformedXML()
		}
	}
	return nil
}

// defaultEncryption is the encryption a version stored without a request for
// one gets: the bucket's default, which is SSE-S3 unless configured.
func (c *bucketConfig) defaultEncryption() encInfo {
	var cfg encryptionConfigurationXML
	if doc := c.Raw["encryption"]; doc != "" && xml.Unmarshal([]byte(doc), &cfg) == nil && len(cfg.Rules) > 0 {
		r := cfg.Rules[0]
		e := encInfo{Algorithm: r.Default.Algorithm, KMSKeyID: r.Default.KMSKeyID}
		if r.BucketKeyEnabled {
			e.BucketKey = "true"
		}
		return e
	}
	return encInfo{Algorithm: defaultSSE}
}

// objectWriteHeaders reads what a write request says about the version it
// stores: encryption, ACL and object lock. Retention and legal hold are
// checked against the bucket when the version is stored.
func (s *Service) objectWriteHeaders(h http.Header) (encInfo, *objectState, error) {
	enc, err := encFromHeaders(h)
	if err != nil {
		return encInfo{}, nil, err
	}
	acl, err := s.aclFromHeaders(h)
	if err != nil {
		return encInfo{}, nil, err
	}
	mode, until, hold, err := lockHeadersOf(h, s.clock.Now())
	if err != nil {
		return encInfo{}, nil, err
	}
	if acl == nil && mode == "" && hold == "" {
		return enc, nil, nil
	}
	return enc, &objectState{ACL: acl, Mode: mode, Until: until, LegalHold: hold}, nil
}

// finishWrite completes a version about to be stored: it gets the bucket's
// default encryption and retention where the request set none. It fails when
// the request asked for object lock on a bucket without it. The caller holds s.mu.
func (s *Service) finishWrite(b *bucket, obj *object) error {
	if err := s.applyObjectLock(b, obj); err != nil {
		return err
	}
	if obj.enc.Algorithm == "" {
		obj.enc = b.cfg.defaultEncryption()
	}
	return nil
}

// validateBucketConfig checks the configuration a bucket is created with.
func validateBucketConfig(opts BucketOptions) error {
	if err := validateCORS(opts.CORS); err != nil {
		return err
	}
	if opts.Policy != "" {
		return validatePolicy(opts.Policy)
	}
	return nil
}

func ownershipDocument(ownership string) string {
	return `<OwnershipControls xmlns="` + s3Namespace + `"><Rule><ObjectOwnership>` + ownership +
		`</ObjectOwnership></Rule></OwnershipControls>`
}

// createBucketOptions reads the headers of CreateBucket that configure the
// bucket: a canned ACL or grants, object lock and object ownership.
func (s *Service) createBucketOptions(h http.Header) (BucketOptions, error) {
	var opts BucketOptions
	var err error
	if opts.acl, err = s.aclFromHeaders(h); err != nil {
		return opts, err
	}
	switch v := h.Get("x-amz-bucket-object-lock-enabled"); strings.ToLower(v) {
	case "true":
		opts.objectLock = true
	case "false", "":
	default:
		return opts, errInvalidArgument("x-amz-bucket-object-lock-enabled must be true or false.")
	}
	if v := h.Get("x-amz-object-ownership"); v != "" {
		if err := validateOwnership(ownershipDocument(v)); err != nil {
			return opts, errInvalidArgument("Invalid x-amz-object-ownership: " + v)
		}
		opts.ownership = v
	}
	return opts, nil
}

// ValidateCORS checks CORS rules as PutBucketCors does.
func ValidateCORS(rules []CORSRule) error { return validateCORS(rules) }

// ValidatePolicy checks that a bucket policy is a JSON object with a Statement.
func ValidatePolicy(policy string) error { return validatePolicy(policy) }
