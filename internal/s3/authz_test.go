package s3

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// routedHandlers are the methods the routing functions call to run an
// operation, with the operations each one runs.
var routedHandlers = map[string][]string{
	"listBuckets":                {"ListBuckets"},
	"createBucket":               {"CreateBucket"},
	"headBucket":                 {"HeadBucket"},
	"deleteBucket":               {"DeleteBucket"},
	"getBucketLocation":          {"GetBucketLocation"},
	"getBucketVersioning":        {"GetBucketVersioning"},
	"putBucketVersioning":        {"PutBucketVersioning"},
	"getBucketLifecycle":         {"GetBucketLifecycleConfiguration"},
	"putBucketLifecycle":         {"PutBucketLifecycleConfiguration"},
	"deleteBucketLifecycle":      {"DeleteBucketLifecycle"},
	"getBucketNotification":      {"GetBucketNotificationConfiguration"},
	"putBucketNotification":      {"PutBucketNotificationConfiguration"},
	"getBucketTagging":           {"GetBucketTagging"},
	"putBucketTagging":           {"PutBucketTagging"},
	"deleteBucketTagging":        {"DeleteBucketTagging"},
	"listMultipartUploads":       {"ListMultipartUploads"},
	"listObjectVersions":         {"ListObjectVersions"},
	"listObjectsV2":              {"ListObjectsV2"},
	"listObjectsV1":              {"ListObjects"},
	"deleteObjects":              {"DeleteObjects"},
	"getBucketCors":              {"GetBucketCors"},
	"putBucketCors":              {"PutBucketCors"},
	"deleteBucketCors":           {"DeleteBucketCors"},
	"getBucketPolicy":            {"GetBucketPolicy"},
	"putBucketPolicy":            {"PutBucketPolicy"},
	"deleteBucketPolicy":         {"DeleteBucketPolicy"},
	"getBucketPolicyStatus":      {"GetBucketPolicyStatus"},
	"getBucketAcl":               {"GetBucketAcl"},
	"putBucketAcl":               {"PutBucketAcl"},
	"getObjectLockConfiguration": {"GetObjectLockConfiguration"},
	"putObjectLockConfiguration": {"PutObjectLockConfiguration"},
	"getRaw": {"GetBucketWebsite", "GetBucketLogging", "GetBucketEncryption", "GetPublicAccessBlock",
		"GetBucketOwnershipControls", "GetBucketReplication", "GetBucketAccelerateConfiguration", "GetBucketRequestPayment"},
	"putRaw": {"PutBucketWebsite", "PutBucketLogging", "PutBucketEncryption", "PutPublicAccessBlock",
		"PutBucketOwnershipControls", "PutBucketReplication", "PutBucketAccelerateConfiguration", "PutBucketRequestPayment"},
	"deleteRaw": {"DeleteBucketWebsite", "DeleteBucketEncryption", "DeletePublicAccessBlock",
		"DeleteBucketOwnershipControls", "DeleteBucketReplication"},
	"listIDConfigs": {"ListBucketAnalyticsConfigurations", "ListBucketMetricsConfigurations",
		"ListBucketInventoryConfigurations", "ListBucketIntelligentTieringConfigurations"},
	"getIDConfig": {"GetBucketAnalyticsConfiguration", "GetBucketMetricsConfiguration",
		"GetBucketInventoryConfiguration", "GetBucketIntelligentTieringConfiguration"},
	"putIDConfig": {"PutBucketAnalyticsConfiguration", "PutBucketMetricsConfiguration",
		"PutBucketInventoryConfiguration", "PutBucketIntelligentTieringConfiguration"},
	"deleteIDConfig": {"DeleteBucketAnalyticsConfiguration", "DeleteBucketMetricsConfiguration",
		"DeleteBucketInventoryConfiguration", "DeleteBucketIntelligentTieringConfiguration"},
	"getObject":               {"GetObject", "HeadObject"},
	"putObject":               {"PutObject"},
	"copyObject":              {"CopyObject"},
	"deleteObjectHTTP":        {"DeleteObject"},
	"getObjectTagging":        {"GetObjectTagging"},
	"putObjectTagging":        {"PutObjectTagging"},
	"deleteObjectTagging":     {"DeleteObjectTagging"},
	"getObjectAttributes":     {"GetObjectAttributes"},
	"restoreObject":           {"RestoreObject"},
	"getObjectAcl":            {"GetObjectAcl"},
	"putObjectAcl":            {"PutObjectAcl"},
	"getObjectRetention":      {"GetObjectRetention"},
	"putObjectRetention":      {"PutObjectRetention"},
	"getObjectLegalHold":      {"GetObjectLegalHold"},
	"putObjectLegalHold":      {"PutObjectLegalHold"},
	"createMultipartUpload":   {"CreateMultipartUpload"},
	"uploadPart":              {"UploadPart"},
	"uploadPartCopy":          {"UploadPartCopy"},
	"completeMultipartUpload": {"CompleteMultipartUpload"},
	"abortMultipartUpload":    {"AbortMultipartUpload"},
	"listParts":               {"ListParts"},
}

// routingCalls are the methods of the service that serve and the functions
// named route* call, read from the source.
func routingCalls(t *testing.T) map[string]bool {
	t.Helper()
	pkgs, err := parser.ParseDir(token.NewFileSet(), ".", func(fi fs.FileInfo) bool { return !strings.HasSuffix(fi.Name(), "_test.go") }, 0)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, pkg := range pkgs {
		for _, file := range pkg.Files {
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Recv == nil || (fn.Name.Name != "serve" && !strings.HasPrefix(fn.Name.Name, "route")) {
					continue
				}
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					if call, ok := n.(*ast.CallExpr); ok {
						if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
							if x, ok := sel.X.(*ast.Ident); ok && x.Name == "s" {
								seen[sel.Sel.Name] = true
							}
						}
					}
					return true
				})
			}
		}
	}
	for name := range seen {
		if strings.HasPrefix(name, "route") || name == "authorize" || name == "fault" || name == "checkPresignedExpiry" {
			delete(seen, name)
		}
	}
	return seen
}

// TestEveryOperationHasAnAuthorization fails when the routing runs an
// operation that the authorizations do not know: with enforcement on, such
// an operation would not be checked.
func TestEveryOperationHasAnAuthorization(t *testing.T) {
	operations := map[string]bool{}
	for handler := range routingCalls(t) {
		names, ok := routedHandlers[handler]
		if !ok {
			t.Errorf("the routing calls %s, which routedHandlers does not name: add its operation there, to operationOf and to authorizations", handler)
		}
		for _, name := range names {
			operations[name] = true
		}
	}
	for name := range operations {
		if _, ok := authorizations[name]; !ok {
			t.Errorf("the operation %s has no entry in authorizations", name)
		}
	}
	for name := range authorizations {
		if !operations[name] {
			t.Errorf("authorizations names %s, which is no operation", name)
		}
	}
}

// TestOperationOf checks that a request of every operation is recognized
// as that operation, and that every operation is among them.
func TestOperationOf(t *testing.T) {
	type sample struct{ method, target, operation string }
	samples := []sample{
		{"GET", "/", "ListBuckets"},
		{"PUT", "/b", "CreateBucket"},
		{"HEAD", "/b", "HeadBucket"},
		{"DELETE", "/b", "DeleteBucket"},
		{"GET", "/b?location", "GetBucketLocation"},
		{"GET", "/b?versioning", "GetBucketVersioning"},
		{"PUT", "/b?versioning", "PutBucketVersioning"},
		{"GET", "/b?lifecycle", "GetBucketLifecycleConfiguration"},
		{"PUT", "/b?lifecycle", "PutBucketLifecycleConfiguration"},
		{"DELETE", "/b?lifecycle", "DeleteBucketLifecycle"},
		{"GET", "/b?notification", "GetBucketNotificationConfiguration"},
		{"PUT", "/b?notification", "PutBucketNotificationConfiguration"},
		{"GET", "/b?tagging", "GetBucketTagging"},
		{"PUT", "/b?tagging", "PutBucketTagging"},
		{"DELETE", "/b?tagging", "DeleteBucketTagging"},
		{"GET", "/b?uploads", "ListMultipartUploads"},
		{"GET", "/b?versions", "ListObjectVersions"},
		{"GET", "/b?list-type=2", "ListObjectsV2"},
		{"GET", "/b", "ListObjects"},
		{"POST", "/b?delete", "DeleteObjects"},
		{"GET", "/b?cors", "GetBucketCors"},
		{"PUT", "/b?cors", "PutBucketCors"},
		{"DELETE", "/b?cors", "DeleteBucketCors"},
		{"GET", "/b?policy", "GetBucketPolicy"},
		{"PUT", "/b?policy", "PutBucketPolicy"},
		{"DELETE", "/b?policy", "DeleteBucketPolicy"},
		{"GET", "/b?policyStatus", "GetBucketPolicyStatus"},
		{"GET", "/b?acl", "GetBucketAcl"},
		{"PUT", "/b?acl", "PutBucketAcl"},
		{"GET", "/b?object-lock", "GetObjectLockConfiguration"},
		{"PUT", "/b?object-lock", "PutObjectLockConfiguration"},
		{"GET", "/b/k", "GetObject"},
		{"HEAD", "/b/k", "HeadObject"},
		{"PUT", "/b/k", "PutObject"},
		{"PUT", "/b/k copy", "CopyObject"},
		{"DELETE", "/b/k", "DeleteObject"},
		{"GET", "/b/k?tagging", "GetObjectTagging"},
		{"PUT", "/b/k?tagging", "PutObjectTagging"},
		{"DELETE", "/b/k?tagging", "DeleteObjectTagging"},
		{"GET", "/b/k?attributes", "GetObjectAttributes"},
		{"POST", "/b/k?restore", "RestoreObject"},
		{"GET", "/b/k?acl", "GetObjectAcl"},
		{"PUT", "/b/k?acl", "PutObjectAcl"},
		{"GET", "/b/k?retention", "GetObjectRetention"},
		{"PUT", "/b/k?retention", "PutObjectRetention"},
		{"GET", "/b/k?legal-hold", "GetObjectLegalHold"},
		{"PUT", "/b/k?legal-hold", "PutObjectLegalHold"},
		{"POST", "/b/k?uploads", "CreateMultipartUpload"},
		{"PUT", "/b/k?partNumber=1&uploadId=u", "UploadPart"},
		{"PUT", "/b/k?partNumber=1&uploadId=u copy", "UploadPartCopy"},
		{"POST", "/b/k?uploadId=u", "CompleteMultipartUpload"},
		{"DELETE", "/b/k?uploadId=u", "AbortMultipartUpload"},
		{"GET", "/b/k?uploadId=u", "ListParts"},
		// No operation: the routing answers these with an error.
		{"POST", "/", ""},
		{"POST", "/b", ""},
		{"PATCH", "/b/k", ""},
		{"DELETE", "/b?acl", ""},
		{"DELETE", "/b?logging", ""},
		{"GET", "/b/k?torrent", ""},
	}
	for _, k := range rawKinds {
		name := configNames[k.param]
		samples = append(samples, sample{"GET", "/b?" + k.param, "Get" + name})
		if k.canPut {
			samples = append(samples, sample{"PUT", "/b?" + k.param, "Put" + name})
		}
		if k.canDel {
			samples = append(samples, sample{"DELETE", "/b?" + k.param, "Delete" + name})
		}
	}
	for _, k := range idKinds {
		name := configNames[k.param]
		samples = append(samples,
			sample{"GET", "/b?" + k.param, "List" + name + "s"},
			sample{"GET", "/b?" + k.param + "&id=1", "Get" + name},
			sample{"PUT", "/b?" + k.param + "&id=1", "Put" + name},
			sample{"DELETE", "/b?" + k.param + "&id=1", "Delete" + name})
	}
	reached := map[string]bool{}
	for _, tc := range samples {
		target, copying := strings.CutSuffix(tc.target, " copy")
		r := httptest.NewRequest(tc.method, target, http.NoBody)
		if copying {
			r.Header.Set("x-amz-copy-source", "/src/key")
		}
		bucketName, key, err := address(r)
		if err != nil {
			t.Fatal(err)
		}
		got := operationOf(r, bucketName, key, r.URL.Query())
		if got != tc.operation {
			t.Errorf("%s %s: got the operation %q, want %q", tc.method, tc.target, got, tc.operation)
		}
		reached[got] = true
	}
	for name := range authorizations {
		if !reached[name] {
			t.Errorf("no sample request is the operation %s", name)
		}
	}
	for name := range reached {
		if _, ok := authorizations[name]; name != "" && !ok {
			t.Errorf("operationOf names %s, which has no entry in authorizations", name)
		}
	}
}
