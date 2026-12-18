package s3

import (
	"encoding/json"
	"encoding/xml"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// maxPolicyBytes is the largest bucket policy S3 accepts.
const maxPolicyBytes = 20 * 1024

// rawKind describes a bucket configuration kept as the XML document that was
// put: Get answers with it, as sent, or with the default, or with notFound.
type rawKind struct {
	param    string
	root     string
	notFound func() *awsapi.Error // nil: Get answers deflt
	deflt    string               // the document a Get answers when none was put
	canPut   bool
	canDel   bool
	putOK    int
	validate func(doc string, b *bucket) error
}

var rawKinds = []rawKind{
	{param: "website", root: "WebsiteConfiguration", notFound: errNoSuchWebsite, canPut: true, canDel: true, putOK: http.StatusOK,
		validate: func(doc string, _ *bucket) error { return validateWebsite(doc) }},
	{param: "logging", root: "BucketLoggingStatus", deflt: emptyDocument("BucketLoggingStatus"), canPut: true, putOK: http.StatusOK},
	{param: "encryption", root: "ServerSideEncryptionConfiguration", deflt: defaultEncryptionDocument, canPut: true, canDel: true,
		putOK: http.StatusOK, validate: func(doc string, _ *bucket) error { return validateEncryption(doc) }},
	{param: "publicAccessBlock", root: "PublicAccessBlockConfiguration", notFound: errNoSuchPublicAccess, canPut: true, canDel: true,
		putOK: http.StatusOK},
	{param: "ownershipControls", root: "OwnershipControls", notFound: errNoSuchOwnership, canPut: true, canDel: true,
		putOK: http.StatusOK, validate: func(doc string, _ *bucket) error { return validateOwnership(doc) }},
	{param: "replication", root: "ReplicationConfiguration", notFound: errNoSuchReplication, canPut: true, canDel: true,
		putOK: http.StatusOK, validate: validateReplication},
	{param: "accelerate", root: "AccelerateConfiguration", deflt: emptyDocument("AccelerateConfiguration"), canPut: true,
		putOK: http.StatusOK, validate: func(doc string, _ *bucket) error { return validateAccelerate(doc) }},
	{param: "requestPayment", root: "RequestPaymentConfiguration",
		deflt:  `<RequestPaymentConfiguration xmlns="` + s3Namespace + `"><Payer>BucketOwner</Payer></RequestPaymentConfiguration>`,
		canPut: true, putOK: http.StatusOK, validate: func(doc string, _ *bucket) error { return validateRequestPayment(doc) }},
}

const defaultEncryptionDocument = `<ServerSideEncryptionConfiguration xmlns="` + s3Namespace +
	`"><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault>` +
	`<BucketKeyEnabled>false</BucketKeyEnabled></Rule></ServerSideEncryptionConfiguration>`

// idKind describes a configuration a bucket may hold several of, each with an id.
type idKind struct {
	param, root, listRoot string
}

var idKinds = []idKind{
	{"analytics", "AnalyticsConfiguration", "ListBucketAnalyticsConfigurationResult"},
	{"metrics", "MetricsConfiguration", "ListMetricsConfigurationsResult"},
	{"inventory", "InventoryConfiguration", "ListInventoryConfigurationsResult"},
	{"intelligent-tiering", "IntelligentTieringConfiguration", "ListBucketIntelligentTieringConfigurationsResult"},
}

// routeBucketConfig serves the bucket subresources that are stored and
// returned; it reports whether the request was one of them.
func (s *Service) routeBucketConfig(w http.ResponseWriter, r *http.Request, name string, q url.Values) (bool, error) {
	op := func(get, put, del func() error) (bool, error) {
		var fn func() error
		switch r.Method {
		case http.MethodGet:
			fn = get
		case http.MethodPut:
			fn = put
		case http.MethodDelete:
			fn = del
		}
		if fn == nil {
			return true, errMethodNotAllowed()
		}
		return true, fn()
	}
	switch {
	case q.Has("cors"):
		return op(func() error { return s.getBucketCors(w, name) }, func() error { return s.putBucketCors(w, r, name) },
			func() error { return s.deleteBucketCors(w, name) })
	case q.Has("policy"):
		return op(func() error { return s.getBucketPolicy(w, name) }, func() error { return s.putBucketPolicy(w, r, name) },
			func() error { return s.deleteBucketPolicy(w, name) })
	case q.Has("policyStatus"):
		return op(func() error { return s.getBucketPolicyStatus(w, name) }, nil, nil)
	case q.Has("acl"):
		return op(func() error { return s.getBucketAcl(w, name) }, func() error { return s.putBucketAcl(w, r, name) }, nil)
	case q.Has("object-lock"):
		return op(func() error { return s.getObjectLockConfiguration(w, name) },
			func() error { return s.putObjectLockConfiguration(w, r, name) }, nil)
	}
	for _, k := range rawKinds {
		if q.Has(k.param) {
			return op(func() error { return s.getRaw(w, name, k) },
				ifTrue(k.canPut, func() error { return s.putRaw(w, r, name, k) }),
				ifTrue(k.canDel, func() error { return s.deleteRaw(w, name, k) }))
		}
	}
	for _, k := range idKinds {
		if q.Has(k.param) {
			id := q.Get("id")
			if id == "" {
				return op(func() error { return s.listIDConfigs(w, name, k) }, nil, nil)
			}
			return op(func() error { return s.getIDConfig(w, name, k, id) },
				func() error { return s.putIDConfig(w, r, name, k, id) },
				func() error { return s.deleteIDConfig(w, name, k, id) })
		}
	}
	return false, nil
}

func ifTrue(ok bool, fn func() error) func() error {
	if ok {
		return fn
	}
	return nil
}

func (s *Service) getRaw(w http.ResponseWriter, name string, k rawKind) error {
	doc, err := withBucket(s, name, func(b *bucket) string { return b.cfg.Raw[k.param] })
	if err != nil {
		return err
	}
	switch {
	case doc != "":
	case k.notFound != nil:
		return k.notFound()
	default:
		doc = k.deflt
	}
	writeRawXML(w, doc)
	return nil
}

func (s *Service) putRaw(w http.ResponseWriter, r *http.Request, name string, k rawKind) error {
	doc, err := rawDocument(r, k.root)
	if err != nil {
		return err
	}
	if err := s.updateBucket(name, func(b *bucket) error {
		if k.validate != nil {
			if err := k.validate(doc, b); err != nil {
				return err
			}
		}
		b.cfg.setRaw(k.param, doc)
		return nil
	}); err != nil {
		return err
	}
	w.WriteHeader(k.putOK)
	return nil
}

func (s *Service) deleteRaw(w http.ResponseWriter, name string, k rawKind) error {
	if err := s.updateBucket(name, func(b *bucket) error { b.cfg.setRaw(k.param, ""); return nil }); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func decodeDoc(doc string, v any) error {
	if err := xml.Unmarshal([]byte(doc), v); err != nil {
		return errMalformedXML()
	}
	return nil
}

func validateWebsite(doc string) error {
	var cfg struct {
		Index    *struct{ Suffix string }   `xml:"IndexDocument"`
		Redirect *struct{ HostName string } `xml:"RedirectAllRequestsTo"`
		Routing  *struct{}                  `xml:"RoutingRules"`
	}
	if err := decodeDoc(doc, &cfg); err != nil {
		return err
	}
	switch {
	case cfg.Redirect != nil && (cfg.Index != nil || cfg.Routing != nil):
		return errInvalidRequest("RedirectAllRequestsTo cannot be provided in conjunction with other Routing Rules.")
	case cfg.Redirect != nil && cfg.Redirect.HostName == "":
		return errMalformedXML()
	case cfg.Redirect == nil && (cfg.Index == nil || cfg.Index.Suffix == ""):
		return errInvalidArgument("A value for IndexDocument Suffix must be provided if RedirectAllRequestsTo is empty")
	}
	return nil
}

func validateOwnership(doc string) error {
	var cfg struct {
		Rules []struct{ ObjectOwnership string } `xml:"Rule"`
	}
	if err := decodeDoc(doc, &cfg); err != nil || len(cfg.Rules) != 1 {
		return errMalformedXML()
	}
	if !slices.Contains([]string{"BucketOwnerEnforced", "BucketOwnerPreferred", "ObjectWriter"}, cfg.Rules[0].ObjectOwnership) {
		return errMalformedXML()
	}
	return nil
}

func validateReplication(doc string, b *bucket) error {
	var cfg struct {
		Role  string                                     `xml:"Role"`
		Rules []struct{ Status, ID, Destination string } `xml:"Rule"`
	}
	if err := decodeDoc(doc, &cfg); err != nil {
		return err
	}
	if cfg.Role == "" || len(cfg.Rules) == 0 {
		return errMalformedXML()
	}
	if b.versioning != versioningEnabled {
		return errInvalidRequest("Versioning must be 'Enabled' on the bucket to apply a replication configuration")
	}
	return nil
}

func validateAccelerate(doc string) error {
	var cfg struct{ Status string }
	if err := decodeDoc(doc, &cfg); err != nil {
		return err
	}
	if cfg.Status != "Enabled" && cfg.Status != "Suspended" {
		return errMalformedXML()
	}
	return nil
}

func validateRequestPayment(doc string) error {
	var cfg struct{ Payer string }
	if err := decodeDoc(doc, &cfg); err != nil {
		return err
	}
	if cfg.Payer != "Requester" && cfg.Payer != "BucketOwner" {
		return errMalformedXML()
	}
	return nil
}

func errMalformedPolicy(message string) *awsapi.Error {
	return s3Error(http.StatusBadRequest, "MalformedPolicy", message)
}

// validatePolicy checks that a bucket policy is a JSON object with a Statement.
func validatePolicy(policy string) error {
	if len(policy) > maxPolicyBytes {
		return s3Error(http.StatusBadRequest, "PolicyTooLarge", "Policies must be 20 KB or smaller.")
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal([]byte(policy), &doc); err != nil {
		return errMalformedPolicy("This policy contains invalid Json")
	}
	if _, ok := doc["Statement"]; !ok {
		return errMalformedPolicy("Missing required field Statement")
	}
	return nil
}

func (s *Service) putBucketPolicy(w http.ResponseWriter, r *http.Request, name string) error {
	p, err := readPayload(r, maxXMLBody)
	if err != nil {
		return err
	}
	policy := strings.TrimSpace(string(p.data))
	if err := validatePolicy(policy); err != nil {
		return err
	}
	if err := s.updateBucket(name, func(b *bucket) error { b.cfg.Policy = policy; return nil }); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Service) getBucketPolicy(w http.ResponseWriter, name string) error {
	policy, err := withBucket(s, name, func(b *bucket) string { return b.cfg.Policy })
	if err != nil {
		return err
	}
	if policy == "" {
		return errNoSuchBucketPolicy()
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(policy))
	return nil
}

func (s *Service) deleteBucketPolicy(w http.ResponseWriter, name string) error {
	if err := s.updateBucket(name, func(b *bucket) error { b.cfg.Policy = ""; return nil }); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

type policyStatusXML struct {
	XMLName  xml.Name `xml:"PolicyStatus"`
	IsPublic bool     `xml:"IsPublic"`
}

func (s *Service) getBucketPolicyStatus(w http.ResponseWriter, name string) error {
	policy, err := withBucket(s, name, func(b *bucket) string { return b.cfg.Policy })
	if err != nil {
		return err
	}
	if policy == "" {
		return errNoSuchBucketPolicy()
	}
	writeXML(w, policyStatusXML{XMLName: xmlName("PolicyStatus"), IsPublic: policyIsPublic(policy)})
	return nil
}

// policyIsPublic is a reading of the policy as S3 does it: an Allow statement
// for every principal that has no Condition makes the bucket public.
func policyIsPublic(policy string) bool {
	var doc struct {
		Statement json.RawMessage
	}
	if json.Unmarshal([]byte(policy), &doc) != nil {
		return false
	}
	type statement struct {
		Effect    string
		Principal json.RawMessage
		Condition json.RawMessage
	}
	var list []statement
	if json.Unmarshal(doc.Statement, &list) != nil {
		var one statement
		if json.Unmarshal(doc.Statement, &one) != nil {
			return false
		}
		list = []statement{one}
	}
	for _, st := range list {
		if st.Effect != "Allow" || len(st.Condition) > 0 {
			continue
		}
		var star string
		var aws struct{ AWS json.RawMessage }
		switch {
		case json.Unmarshal(st.Principal, &star) == nil && star == "*":
			return true
		case json.Unmarshal(st.Principal, &aws) == nil && principalIsStar(aws.AWS):
			return true
		}
	}
	return false
}

func principalIsStar(raw json.RawMessage) bool {
	var one string
	if json.Unmarshal(raw, &one) == nil {
		return one == "*"
	}
	var many []string
	return json.Unmarshal(raw, &many) == nil && slices.Contains(many, "*")
}

func (s *Service) getIDConfig(w http.ResponseWriter, name string, k idKind, id string) error {
	doc, err := withBucket(s, name, func(b *bucket) string { return b.cfg.IDConfigs[k.param][id] })
	if err != nil {
		return err
	}
	if doc == "" {
		return errNoSuchConfiguration()
	}
	writeRawXML(w, doc)
	return nil
}

func (s *Service) putIDConfig(w http.ResponseWriter, r *http.Request, name string, k idKind, id string) error {
	doc, err := rawDocument(r, k.root)
	if err != nil {
		return err
	}
	var cfg struct {
		ID string `xml:"Id"`
	}
	if err := decodeDoc(doc, &cfg); err != nil {
		return err
	}
	if cfg.ID != id {
		return errInvalidArgument("Id does not match the Id of the configuration in the request body.")
	}
	if err := s.updateBucket(name, func(b *bucket) error { b.cfg.setIDConfig(k.param, id, doc); return nil }); err != nil {
		return err
	}
	w.WriteHeader(http.StatusOK)
	return nil
}

func (s *Service) deleteIDConfig(w http.ResponseWriter, name string, k idKind, id string) error {
	if err := s.updateBucket(name, func(b *bucket) error {
		if b.cfg.IDConfigs[k.param][id] == "" {
			return errNoSuchConfiguration()
		}
		b.cfg.setIDConfig(k.param, id, "")
		return nil
	}); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// listIDConfigs lists every configuration of a kind, by id, in one page.
func (s *Service) listIDConfigs(w http.ResponseWriter, name string, k idKind) error {
	docs, err := withBucket(s, name, func(b *bucket) []string {
		m := b.cfg.IDConfigs[k.param]
		ids := make([]string, 0, len(m))
		for id := range m {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		out := make([]string, len(ids))
		for i, id := range ids {
			out[i] = m[id]
		}
		return out
	})
	if err != nil {
		return err
	}
	var b strings.Builder
	b.WriteString("<" + k.listRoot + ` xmlns="` + s3Namespace + `"><IsTruncated>false</IsTruncated>`)
	for _, doc := range docs {
		b.WriteString(strings.Replace(doc, ` xmlns="`+s3Namespace+`"`, "", 1))
	}
	b.WriteString("</" + k.listRoot + ">")
	writeRawXML(w, b.String())
	return nil
}
