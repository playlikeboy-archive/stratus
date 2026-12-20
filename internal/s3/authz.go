package s3

import (
	"net/http"
	"net/url"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetAuthorizer turns IAM enforcement on, for every account's Service of
// the emulator: every operation asks a first. It must be called before the
// service serves requests.
func (s *Service) SetAuthorizer(a awsapi.Authorizer) { s.authz = a }

// configNames names the stored configurations in an operation's name, by
// the query parameter that selects them.
var configNames = map[string]string{
	"website": "BucketWebsite", "logging": "BucketLogging", "encryption": "BucketEncryption",
	"publicAccessBlock": "PublicAccessBlock", "ownershipControls": "BucketOwnershipControls",
	"replication": "BucketReplication", "accelerate": "BucketAccelerateConfiguration",
	"requestPayment": "BucketRequestPayment", "analytics": "BucketAnalyticsConfiguration",
	"metrics": "BucketMetricsConfiguration", "inventory": "BucketInventoryConfiguration",
	"intelligent-tiering": "BucketIntelligentTieringConfiguration",
}

// operationOf names the operation a request is, as the routing of serve
// decides it; "" when the request is none this emulator serves, which the
// routing answers with an error. The two must agree: a test holds them
// together.
func operationOf(r *http.Request, bucketName, key string, q url.Values) string {
	switch {
	case bucketName == "":
		if r.Method == http.MethodGet {
			return "ListBuckets"
		}
		return ""
	case key == "":
		return bucketOperation(r, q)
	}
	return objectOperation(r, q)
}

// byMethod picks the operation of the request's method; "" is none.
func byMethod(r *http.Request, get, put, del string) string {
	switch r.Method {
	case http.MethodGet:
		return get
	case http.MethodPut:
		return put
	case http.MethodDelete:
		return del
	}
	return ""
}

func bucketOperation(r *http.Request, q url.Values) string {
	// As routeBucketConfig.
	switch {
	case q.Has("cors"):
		return byMethod(r, "GetBucketCors", "PutBucketCors", "DeleteBucketCors")
	case q.Has("policy"):
		return byMethod(r, "GetBucketPolicy", "PutBucketPolicy", "DeleteBucketPolicy")
	case q.Has("policyStatus"):
		return byMethod(r, "GetBucketPolicyStatus", "", "")
	case q.Has("acl"):
		return byMethod(r, "GetBucketAcl", "PutBucketAcl", "")
	case q.Has("object-lock"):
		return byMethod(r, "GetObjectLockConfiguration", "PutObjectLockConfiguration", "")
	}
	for _, k := range rawKinds {
		if q.Has(k.param) {
			name := configNames[k.param]
			put, del := "", ""
			if k.canPut {
				put = "Put" + name
			}
			if k.canDel {
				del = "Delete" + name
			}
			return byMethod(r, "Get"+name, put, del)
		}
	}
	for _, k := range idKinds {
		if q.Has(k.param) {
			name := configNames[k.param]
			if q.Get("id") == "" {
				return byMethod(r, "List"+name+"s", "", "")
			}
			return byMethod(r, "Get"+name, "Put"+name, "Delete"+name)
		}
	}
	// As routeBucket and routeBucketGet.
	if unsupportedOperation(r.Method, q, bucketSubresources) != "" {
		return ""
	}
	switch r.Method {
	case http.MethodGet:
		switch {
		case q.Has("location"):
			return "GetBucketLocation"
		case q.Has("versioning"):
			return "GetBucketVersioning"
		case q.Has("lifecycle"):
			return "GetBucketLifecycleConfiguration"
		case q.Has("notification"):
			return "GetBucketNotificationConfiguration"
		case q.Has("tagging"):
			return "GetBucketTagging"
		case q.Has("uploads"):
			return "ListMultipartUploads"
		case q.Has("versions"):
			return "ListObjectVersions"
		case q.Get("list-type") == "2":
			return "ListObjectsV2"
		}
		return "ListObjects"
	case http.MethodPut:
		switch {
		case q.Has("versioning"):
			return "PutBucketVersioning"
		case q.Has("lifecycle"):
			return "PutBucketLifecycleConfiguration"
		case q.Has("notification"):
			return "PutBucketNotificationConfiguration"
		case q.Has("tagging"):
			return "PutBucketTagging"
		}
		return "CreateBucket"
	case http.MethodHead:
		return "HeadBucket"
	case http.MethodDelete:
		switch {
		case q.Has("lifecycle"):
			return "DeleteBucketLifecycle"
		case q.Has("tagging"):
			return "DeleteBucketTagging"
		}
		return "DeleteBucket"
	case http.MethodPost:
		if q.Has("delete") {
			return "DeleteObjects"
		}
	}
	return ""
}

func objectOperation(r *http.Request, q url.Values) string {
	// As routeObjectConfig.
	switch {
	case q.Has("attributes") && r.Method == http.MethodGet:
		return "GetObjectAttributes"
	case q.Has("restore") && r.Method == http.MethodPost:
		return "RestoreObject"
	case q.Has("acl"):
		return byMethod(r, "GetObjectAcl", "PutObjectAcl", "")
	case q.Has("retention"):
		return byMethod(r, "GetObjectRetention", "PutObjectRetention", "")
	case q.Has("legal-hold"):
		return byMethod(r, "GetObjectLegalHold", "PutObjectLegalHold", "")
	}
	// As routeObject.
	if unsupportedOperation(r.Method, q, objectSubresources) != "" {
		return ""
	}
	copying := r.Header.Get("x-amz-copy-source") != ""
	switch r.Method {
	case http.MethodGet:
		switch {
		case q.Has("uploadId"):
			return "ListParts"
		case q.Has("tagging"):
			return "GetObjectTagging"
		}
		return "GetObject"
	case http.MethodHead:
		return "HeadObject"
	case http.MethodPut:
		switch {
		case q.Has("tagging"):
			return "PutObjectTagging"
		case q.Has("uploadId") && copying:
			return "UploadPartCopy"
		case q.Has("uploadId"):
			return "UploadPart"
		case copying:
			return "CopyObject"
		}
		return "PutObject"
	case http.MethodDelete:
		switch {
		case q.Has("tagging"):
			return "DeleteObjectTagging"
		case q.Has("uploadId"):
			return "AbortMultipartUpload"
		}
		return "DeleteObject"
	case http.MethodPost:
		switch {
		case q.Has("uploads"):
			return "CreateMultipartUpload"
		case q.Has("uploadId"):
			return "CompleteMultipartUpload"
		}
	}
	return ""
}

// authCall is what an authorization reads of a request.
type authCall struct {
	s      *Service
	r      *http.Request
	bucket string
	key    string
	q      url.Values
}

// authorization says what IAM authorizes for a request of one operation.
// It reads the request line and the headers only, never the body: an
// upload is decided before a byte of it is read.
type authorization func(c *authCall) []awsapi.Access

func bucketARN(name string) string { return "arn:aws:s3:::" + name }

func objectARN(bucketName, key string) string { return "arn:aws:s3:::" + bucketName + "/" + key }

// bucketAccess is the action on the ARN, which is the bucket's or one of
// its objects', with the bucket's policy and owner. A bucket that does not
// exist has no policy and counts as the caller's.
func (s *Service) bucketAccess(action, arn, bucketName string) awsapi.Access {
	a := awsapi.Allow(action, arn)
	a.ResourceAccount = s.identity.Account
	s.mu.RLock()
	defer s.mu.RUnlock()
	if b, ok := s.buckets[bucketName]; ok {
		a.ResourceAccount = b.owner
		a = a.With(b.cfg.Policy)
		if arn == bucketARN(bucketName) {
			a = a.ResourceTags(b.tags)
		}
	}
	return a
}

// onBucket is an operation that needs actions on the bucket.
func onBucket(actions ...string) authorization {
	return func(c *authCall) []awsapi.Access {
		out := make([]awsapi.Access, len(actions))
		for i, action := range actions {
			out[i] = c.s.bucketAccess(action, bucketARN(c.bucket), c.bucket)
		}
		return out
	}
}

// listingOf is a list of a bucket, with the condition keys of a listing.
func listingOf(action string) authorization {
	return func(c *authCall) []awsapi.Access {
		a := c.s.bucketAccess(action, bucketARN(c.bucket), c.bucket)
		// A listing without a prefix or a delimiter has the key, empty:
		// that is how a policy tells the listing of the whole bucket.
		a = a.Key("s3:prefix", c.q.Get("prefix")).Key("s3:delimiter", c.q.Get("delimiter")).
			Key("s3:max-keys", firstOf(c.q.Get("max-keys"), c.q.Get("max-uploads")))
		if a.Context == nil {
			a.Context = map[string][]string{}
		}
		if _, ok := a.Context["s3:prefix"]; !ok {
			a.Context["s3:prefix"] = []string{""}
		}
		if _, ok := a.Context["s3:delimiter"]; !ok {
			a.Context["s3:delimiter"] = []string{""}
		}
		return []awsapi.Access{a}
	}
}

func firstOf(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// objectAccess is the action on the object of the call.
func (c *authCall) objectAccess(action string) awsapi.Access {
	return c.s.bucketAccess(action, objectARN(c.bucket, c.key), c.bucket)
}

// onObject is an operation that needs an action on the object: versioned
// when the request names a version and the action has a form for that.
func onObject(action, versioned string) authorization {
	return func(c *authCall) []awsapi.Access {
		return []awsapi.Access{c.versionAccess(action, versioned)}
	}
}

func (c *authCall) versionAccess(action, versioned string) awsapi.Access {
	if id := c.q.Get("versionId"); id != "" && versioned != "" {
		return c.objectAccess(versioned).Key("s3:VersionId", id)
	}
	return c.objectAccess(action)
}

// writing is what storing an object needs: s3:PutObject and, for the
// headers that set them, the actions of the ACL, the tags and the lock.
func writing(c *authCall) []awsapi.Access {
	h := c.r.Header
	acl := h.Get("x-amz-acl")
	put := c.objectAccess("s3:PutObject").Key("s3:x-amz-acl", acl).
		Key("s3:x-amz-server-side-encryption", h.Get("x-amz-server-side-encryption")).
		Key("s3:x-amz-storage-class", h.Get("x-amz-storage-class")).
		Key("s3:object-lock-mode", h.Get("x-amz-object-lock-mode")).
		Key("s3:object-lock-legal-hold", h.Get("x-amz-object-lock-legal-hold"))
	out := []awsapi.Access{put}
	if acl != "" || hasGrantHeader(h) {
		out = append(out, c.objectAccess("s3:PutObjectAcl").Key("s3:x-amz-acl", acl))
	}
	if h.Get("x-amz-tagging") != "" {
		out = append(out, c.objectAccess("s3:PutObjectTagging"))
	}
	if h.Get("x-amz-object-lock-mode") != "" || h.Get("x-amz-object-lock-retain-until-date") != "" {
		out = append(out, c.objectAccess("s3:PutObjectRetention"))
	}
	if h.Get("x-amz-object-lock-legal-hold") != "" {
		out = append(out, c.objectAccess("s3:PutObjectLegalHold"))
	}
	return out
}

func hasGrantHeader(h http.Header) bool {
	for name := range h {
		if strings.HasPrefix(strings.ToLower(name), "x-amz-grant-") {
			return true
		}
	}
	return false
}

// copySourceAccess is the read of the object a copy takes its bytes from.
// A source the header does not name is left to the handler to refuse.
func (c *authCall) copySourceAccess() []awsapi.Access {
	src, err := parseCopySource(c.r.Header.Get("x-amz-copy-source"))
	if err != nil {
		return nil
	}
	arn := objectARN(src.bucket, src.key)
	if src.versionID != "" {
		return []awsapi.Access{c.s.bucketAccess("s3:GetObjectVersion", arn, src.bucket).Key("s3:VersionId", src.versionID)}
	}
	return []awsapi.Access{c.s.bucketAccess("s3:GetObject", arn, src.bucket)}
}

// bypassing adds s3:BypassGovernanceRetention when the request asks to
// bypass a governance retention.
func (c *authCall) bypassing(out []awsapi.Access) []awsapi.Access {
	if strings.EqualFold(c.r.Header.Get("x-amz-bypass-governance-retention"), "true") {
		out = append(out, c.objectAccess("s3:BypassGovernanceRetention"))
	}
	return out
}

// authorizations names, for each operation, the IAM actions it needs and
// the bucket or object they are needed on (Service Authorization
// Reference, Amazon S3). Every operation has an entry: a test fails when
// one is missing.
var authorizations = map[string]authorization{
	"ListBuckets": func(*authCall) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("s3:ListAllMyBuckets", "*")}
	},
	// A bucket is created in the caller's account: one of the name that
	// another account owns is the handler's to refuse, not IAM's.
	"CreateBucket": func(c *authCall) []awsapi.Access {
		h := c.r.Header
		own := func(action string) awsapi.Access {
			a := awsapi.Allow(action, bucketARN(c.bucket))
			a.ResourceAccount = c.s.identity.Account
			return a
		}
		out := []awsapi.Access{own("s3:CreateBucket").Key("s3:x-amz-acl", h.Get("x-amz-acl"))}
		if h.Get("x-amz-acl") != "" || hasGrantHeader(h) {
			out = append(out, own("s3:PutBucketAcl"))
		}
		if strings.EqualFold(h.Get("x-amz-bucket-object-lock-enabled"), "true") {
			out = append(out, own("s3:PutBucketObjectLockConfiguration"), own("s3:PutBucketVersioning"))
		}
		if h.Get("x-amz-object-ownership") != "" {
			out = append(out, own("s3:PutBucketOwnershipControls"))
		}
		return out
	},
	"HeadBucket":           onBucket("s3:ListBucket"),
	"DeleteBucket":         onBucket("s3:DeleteBucket"),
	"GetBucketLocation":    onBucket("s3:GetBucketLocation"),
	"ListObjects":          listingOf("s3:ListBucket"),
	"ListObjectsV2":        listingOf("s3:ListBucket"),
	"ListObjectVersions":   listingOf("s3:ListBucketVersions"),
	"ListMultipartUploads": listingOf("s3:ListBucketMultipartUploads"),

	"GetBucketVersioning":                onBucket("s3:GetBucketVersioning"),
	"PutBucketVersioning":                onBucket("s3:PutBucketVersioning"),
	"GetBucketLifecycleConfiguration":    onBucket("s3:GetLifecycleConfiguration"),
	"PutBucketLifecycleConfiguration":    onBucket("s3:PutLifecycleConfiguration"),
	"DeleteBucketLifecycle":              onBucket("s3:PutLifecycleConfiguration"),
	"GetBucketNotificationConfiguration": onBucket("s3:GetBucketNotification"),
	"PutBucketNotificationConfiguration": onBucket("s3:PutBucketNotification"),
	"GetBucketTagging":                   onBucket("s3:GetBucketTagging"),
	"PutBucketTagging":                   onBucket("s3:PutBucketTagging"),
	"DeleteBucketTagging":                onBucket("s3:PutBucketTagging"),
	"GetBucketCors":                      onBucket("s3:GetBucketCORS"),
	"PutBucketCors":                      onBucket("s3:PutBucketCORS"),
	"DeleteBucketCors":                   onBucket("s3:PutBucketCORS"),
	"GetBucketPolicy":                    onBucket("s3:GetBucketPolicy"),
	"PutBucketPolicy":                    onBucket("s3:PutBucketPolicy"),
	"DeleteBucketPolicy":                 onBucket("s3:DeleteBucketPolicy"),
	"GetBucketPolicyStatus":              onBucket("s3:GetBucketPolicyStatus"),
	"GetBucketAcl":                       onBucket("s3:GetBucketAcl"),
	"PutBucketAcl": func(c *authCall) []awsapi.Access {
		return []awsapi.Access{c.s.bucketAccess("s3:PutBucketAcl", bucketARN(c.bucket), c.bucket).
			Key("s3:x-amz-acl", c.r.Header.Get("x-amz-acl"))}
	},
	"GetObjectLockConfiguration": onBucket("s3:GetBucketObjectLockConfiguration"),
	"PutObjectLockConfiguration": onBucket("s3:PutBucketObjectLockConfiguration"),

	"GetBucketWebsite":                 onBucket("s3:GetBucketWebsite"),
	"PutBucketWebsite":                 onBucket("s3:PutBucketWebsite"),
	"DeleteBucketWebsite":              onBucket("s3:DeleteBucketWebsite"),
	"GetBucketLogging":                 onBucket("s3:GetBucketLogging"),
	"PutBucketLogging":                 onBucket("s3:PutBucketLogging"),
	"GetBucketEncryption":              onBucket("s3:GetEncryptionConfiguration"),
	"PutBucketEncryption":              onBucket("s3:PutEncryptionConfiguration"),
	"DeleteBucketEncryption":           onBucket("s3:PutEncryptionConfiguration"),
	"GetPublicAccessBlock":             onBucket("s3:GetBucketPublicAccessBlock"),
	"PutPublicAccessBlock":             onBucket("s3:PutBucketPublicAccessBlock"),
	"DeletePublicAccessBlock":          onBucket("s3:PutBucketPublicAccessBlock"),
	"GetBucketOwnershipControls":       onBucket("s3:GetBucketOwnershipControls"),
	"PutBucketOwnershipControls":       onBucket("s3:PutBucketOwnershipControls"),
	"DeleteBucketOwnershipControls":    onBucket("s3:PutBucketOwnershipControls"),
	"GetBucketReplication":             onBucket("s3:GetReplicationConfiguration"),
	"PutBucketReplication":             onBucket("s3:PutReplicationConfiguration"),
	"DeleteBucketReplication":          onBucket("s3:PutReplicationConfiguration"),
	"GetBucketAccelerateConfiguration": onBucket("s3:GetAccelerateConfiguration"),
	"PutBucketAccelerateConfiguration": onBucket("s3:PutAccelerateConfiguration"),
	"GetBucketRequestPayment":          onBucket("s3:GetBucketRequestPayment"),
	"PutBucketRequestPayment":          onBucket("s3:PutBucketRequestPayment"),

	"GetBucketAnalyticsConfiguration":             onBucket("s3:GetAnalyticsConfiguration"),
	"PutBucketAnalyticsConfiguration":             onBucket("s3:PutAnalyticsConfiguration"),
	"DeleteBucketAnalyticsConfiguration":          onBucket("s3:PutAnalyticsConfiguration"),
	"ListBucketAnalyticsConfigurations":           onBucket("s3:GetAnalyticsConfiguration"),
	"GetBucketMetricsConfiguration":               onBucket("s3:GetMetricsConfiguration"),
	"PutBucketMetricsConfiguration":               onBucket("s3:PutMetricsConfiguration"),
	"DeleteBucketMetricsConfiguration":            onBucket("s3:PutMetricsConfiguration"),
	"ListBucketMetricsConfigurations":             onBucket("s3:GetMetricsConfiguration"),
	"GetBucketInventoryConfiguration":             onBucket("s3:GetInventoryConfiguration"),
	"PutBucketInventoryConfiguration":             onBucket("s3:PutInventoryConfiguration"),
	"DeleteBucketInventoryConfiguration":          onBucket("s3:PutInventoryConfiguration"),
	"ListBucketInventoryConfigurations":           onBucket("s3:GetInventoryConfiguration"),
	"GetBucketIntelligentTieringConfiguration":    onBucket("s3:GetIntelligentTieringConfiguration"),
	"PutBucketIntelligentTieringConfiguration":    onBucket("s3:PutIntelligentTieringConfiguration"),
	"DeleteBucketIntelligentTieringConfiguration": onBucket("s3:PutIntelligentTieringConfiguration"),
	"ListBucketIntelligentTieringConfigurations":  onBucket("s3:GetIntelligentTieringConfiguration"),

	"GetObject":  onObject("s3:GetObject", "s3:GetObjectVersion"),
	"HeadObject": onObject("s3:GetObject", "s3:GetObjectVersion"),
	"GetObjectAttributes": func(c *authCall) []awsapi.Access {
		return []awsapi.Access{
			c.versionAccess("s3:GetObject", "s3:GetObjectVersion"),
			c.versionAccess("s3:GetObjectAttributes", "s3:GetObjectVersionAttributes"),
		}
	},
	"PutObject":             writing,
	"CreateMultipartUpload": writing,
	"UploadPart":            onObject("s3:PutObject", ""),
	// Completing an upload stores the object: the same action again.
	"CompleteMultipartUpload": onObject("s3:PutObject", ""),
	"AbortMultipartUpload":    onObject("s3:AbortMultipartUpload", ""),
	"ListParts":               onObject("s3:ListMultipartUploadParts", ""),
	"CopyObject": func(c *authCall) []awsapi.Access {
		return append(c.copySourceAccess(), writing(c)...)
	},
	"UploadPartCopy": func(c *authCall) []awsapi.Access {
		return append(c.copySourceAccess(), c.objectAccess("s3:PutObject"))
	},
	"DeleteObject": func(c *authCall) []awsapi.Access {
		return c.bypassing([]awsapi.Access{c.versionAccess("s3:DeleteObject", "s3:DeleteObjectVersion")})
	},
	// The keys of a DeleteObjects are in its body: each is authorized as
	// it is deleted, and a key that is denied is an error of the result.
	"DeleteObjects":       func(*authCall) []awsapi.Access { return nil },
	"GetObjectTagging":    onObject("s3:GetObjectTagging", "s3:GetObjectVersionTagging"),
	"PutObjectTagging":    onObject("s3:PutObjectTagging", "s3:PutObjectVersionTagging"),
	"DeleteObjectTagging": onObject("s3:DeleteObjectTagging", "s3:DeleteObjectVersionTagging"),
	"GetObjectAcl":        onObject("s3:GetObjectAcl", "s3:GetObjectVersionAcl"),
	"PutObjectAcl": func(c *authCall) []awsapi.Access {
		return []awsapi.Access{c.versionAccess("s3:PutObjectAcl", "s3:PutObjectVersionAcl").
			Key("s3:x-amz-acl", c.r.Header.Get("x-amz-acl"))}
	},
	"GetObjectRetention": onObject("s3:GetObjectRetention", ""),
	"PutObjectRetention": func(c *authCall) []awsapi.Access {
		return c.bypassing([]awsapi.Access{c.objectAccess("s3:PutObjectRetention")})
	},
	"GetObjectLegalHold": onObject("s3:GetObjectLegalHold", ""),
	"PutObjectLegalHold": onObject("s3:PutObjectLegalHold", ""),
	"RestoreObject":      onObject("s3:RestoreObject", ""),
}

// authorize asks whether the caller may make the request. A request that
// is no operation of this emulator is not asked about: the routing answers
// it with an error.
func (s *Service) authorize(r *http.Request, bucketName, key string, q url.Values) error {
	op := operationOf(r, bucketName, key, q)
	if op == "" {
		return nil
	}
	fn, ok := authorizations[op]
	if !ok {
		return errAccessDenied("stratus has no authorization mapping for the S3 operation " + op + ".")
	}
	accesses := fn(&authCall{s: s, r: r, bucket: bucketName, key: key, q: q})
	if len(accesses) == 0 {
		return nil
	}
	if d := s.authz.Authorize(r, accesses...); d != nil {
		return errAccessDenied(d.Message)
	}
	return nil
}

// authorizeDelete asks whether the caller of a DeleteObjects may delete
// one of its keys.
func (s *Service) authorizeDelete(r *http.Request, bucketName, key, versionID string) error {
	action := "s3:DeleteObject"
	if versionID != "" {
		action = "s3:DeleteObjectVersion"
	}
	c := &authCall{s: s, r: r, bucket: bucketName, key: key}
	a := c.objectAccess(action).Key("s3:VersionId", versionID)
	if d := s.authz.Authorize(r, c.bypassing([]awsapi.Access{a})...); d != nil {
		return errAccessDenied(d.Message)
	}
	return nil
}
