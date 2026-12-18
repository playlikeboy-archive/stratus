package server

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/sfn"
)

// s3Op maps an AWS SDK integration action of S3 to its REST request. S3 has
// no operation header to name, so each supported action is one row here;
// requests and responses are translated by the same code for every row.
type s3Op struct {
	method string
	object bool              // the request names a Key
	query  string            // fixed query, such as "list-type=2"
	params map[string]string // parameter name → query parameter
	header map[string]string // parameter name → request header
	body   bool              // the Body parameter is the request body
	keep   bool              // the XML root element stays in the output, as CopyObjectResult does
	read   bool              // the response body is the object, returned as Body
}

var s3Ops = map[string]s3Op{
	"listBuckets":  {method: http.MethodGet},
	"createBucket": {method: http.MethodPut},
	"deleteBucket": {method: http.MethodDelete},
	"headBucket":   {method: http.MethodHead},
	"listObjectsV2": {method: http.MethodGet, query: "list-type=2", params: map[string]string{
		"Prefix": "prefix", "Delimiter": "delimiter", "MaxKeys": "max-keys", "ContinuationToken": "continuation-token",
		"StartAfter": "start-after", "FetchOwner": "fetch-owner",
	}},
	"listObjects": {method: http.MethodGet, params: map[string]string{
		"Prefix": "prefix", "Delimiter": "delimiter", "MaxKeys": "max-keys", "Marker": "marker",
	}},
	"getObject": {method: http.MethodGet, object: true, read: true,
		params: map[string]string{"VersionId": "versionId", "PartNumber": "partNumber"},
		header: map[string]string{"Range": "Range", "IfMatch": "If-Match", "IfNoneMatch": "If-None-Match"}},
	"headObject": {method: http.MethodHead, object: true,
		params: map[string]string{"VersionId": "versionId"},
		header: map[string]string{"IfMatch": "If-Match", "IfNoneMatch": "If-None-Match"}},
	"putObject": {method: http.MethodPut, object: true, body: true,
		header: map[string]string{"ContentType": "Content-Type", "Tagging": "x-amz-tagging"}},
	"deleteObject": {method: http.MethodDelete, object: true, params: map[string]string{"VersionId": "versionId"}},
	"copyObject": {method: http.MethodPut, object: true, keep: true,
		header: map[string]string{"CopySource": "x-amz-copy-source", "MetadataDirective": "x-amz-metadata-directive"}},
	"getObjectTagging": {method: http.MethodGet, object: true, query: "tagging",
		params: map[string]string{"VersionId": "versionId"}},
}

// s3SDK runs the AWS SDK integrations of S3, "aws-sdk:s3:<action>", for the
// actions of s3Ops.
func s3SDK(buckets gateway.Service) sfn.SDKAction {
	return func(ctx context.Context, action string, parameters json.RawMessage) (json.RawMessage, error) {
		op, ok := s3Ops[action]
		if !ok {
			return nil, &sfn.IntegrationError{Name: "S3.S3Exception",
				Cause: "stratus does not emulate the S3 action " + action + " as an AWS SDK integration."}
		}
		var p map[string]any
		if err := json.Unmarshal(parameters, &p); err != nil {
			return nil, &sfn.IntegrationError{Name: "S3.S3Exception", Cause: "the parameters must be a JSON object"}
		}
		r, err := op.request(ctx, p)
		if err != nil {
			return nil, err
		}
		w := newSDKRecorder()
		buckets.ServeHTTP(w, r)
		if w.status >= http.StatusMultipleChoices {
			return nil, s3Failure(op, w)
		}
		return op.response(w)
	}
}

func s3Param(p map[string]any, name string) (string, bool) {
	v, ok := p[name]
	switch x := v.(type) {
	case nil:
		return "", false
	case string:
		return x, ok
	case json.Number:
		return x.String(), ok
	}
	b, _ := json.Marshal(v)
	return string(b), ok
}

func (op s3Op) request(ctx context.Context, p map[string]any) (*http.Request, error) {
	bucket, _ := s3Param(p, "Bucket")
	key, _ := s3Param(p, "Key")
	_, hasBucket := p["Bucket"]
	if (bucket == "" && hasBucket) || (op.object && key == "") {
		return nil, sdkError("S3", "InvalidRequest", "Bucket and Key are required")
	}
	path := "/"
	if bucket != "" {
		path += url.PathEscape(bucket)
		if op.object {
			path += "/" + strings.ReplaceAll(url.PathEscape(key), "%2F", "/")
		}
	}
	q := url.Values{}
	for param, name := range op.params {
		if v, ok := s3Param(p, param); ok {
			q.Set(name, v)
		}
	}
	raw := q.Encode()
	if op.query != "" {
		raw = strings.TrimSuffix(op.query+"&"+raw, "&")
	}
	var body io.Reader = http.NoBody
	if op.body {
		if v, ok := s3Param(p, "Body"); ok {
			body = strings.NewReader(v)
		}
	}
	r, err := http.NewRequestWithContext(ctx, op.method, "http://localhost"+path, body)
	if err != nil {
		return nil, sdkError("S3", "InvalidRequest", err.Error())
	}
	r.URL.RawQuery = raw
	for param, name := range op.header {
		if v, ok := s3Param(p, param); ok {
			r.Header.Set(name, v)
		}
	}
	if meta, ok := p["Metadata"].(map[string]any); ok && op.body {
		for k, v := range meta {
			if s, isStr := v.(string); isStr {
				r.Header.Set("x-amz-meta-"+k, s)
			}
		}
	}
	return r, nil
}

// s3Failure names an S3 error: the code of its XML body, or for a HEAD
// request, which has none, the code its status means.
func s3Failure(op s3Op, w *sdkRecorder) error {
	var e struct {
		Code    string
		Message string
	}
	_ = xml.Unmarshal(w.body.Bytes(), &e)
	if e.Code == "" && w.status == http.StatusNotFound {
		e.Code = "NoSuchBucket"
		if op.object {
			e.Code = "NoSuchKey"
		}
	}
	if e.Message == "" {
		e.Message = http.StatusText(w.status)
	}
	return sdkError("S3", e.Code, e.Message)
}

// s3Headers are the response headers an AWS SDK integration reports, by
// their field names.
var s3Headers = map[string]string{
	"ETag": "ETag", "Content-Type": "ContentType", "Content-Length": "ContentLength",
	"Last-Modified": "LastModified", "x-amz-version-id": "VersionId", "x-amz-delete-marker": "DeleteMarker",
	"Content-Range": "ContentRange", "Location": "Location", "Accept-Ranges": "AcceptRanges",
	"x-amz-tagging-count": "TagCount",
}

func (op s3Op) response(w *sdkRecorder) (json.RawMessage, error) {
	out := map[string]any{}
	for header, field := range s3Headers {
		v := w.header.Get(header)
		if v == "" || (field == "ContentType" && !op.read && op.method != http.MethodHead) {
			continue
		}
		out[field] = typedS3Value(field, v)
	}
	if field := "ContentLength"; out[field] != nil && !op.read && op.method != http.MethodHead {
		delete(out, field)
	}
	meta := map[string]any{}
	for name, values := range w.header {
		if m, ok := strings.CutPrefix(strings.ToLower(name), "x-amz-meta-"); ok && len(values) > 0 {
			meta[m] = values[0]
		}
	}
	if len(meta) > 0 {
		out["Metadata"] = meta
	}
	switch {
	case op.read:
		out["Body"] = w.body.String()
	case w.body.Len() > 0:
		doc, err := xmlToJSON(w.body.Bytes(), op.keep)
		if err != nil {
			return nil, sdkError("S3", "", "stratus could not read the S3 response: "+err.Error())
		}
		for k, v := range doc {
			out[k] = v
		}
	}
	return json.Marshal(out)
}

// The XML elements of S3 responses that are lists, and those that hold
// numbers or booleans.
var (
	s3Lists    = map[string]bool{"Contents": true, "CommonPrefixes": true, "Buckets": true, "TagSet": true}
	s3Wrappers = map[string]bool{"Buckets": true, "TagSet": true} // a list of the elements inside
	s3Numbers  = map[string]bool{"Size": true, "KeyCount": true, "MaxKeys": true, "ContentLength": true, "TagCount": true}
	s3Booleans = map[string]bool{"IsTruncated": true, "DeleteMarker": true}
)

func typedS3Value(name, v string) any {
	switch {
	case s3Numbers[name]:
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	case s3Booleans[name]:
		return v == "true"
	}
	return v
}

// xmlNode is one element of an XML document.
type xmlNode struct {
	name     string
	text     string
	children []*xmlNode
}

// xmlToJSON turns an S3 response document into the fields of the output:
// the root's children, or the root itself with keep.
func xmlToJSON(doc []byte, keep bool) (map[string]any, error) {
	dec := xml.NewDecoder(bytes.NewReader(doc))
	var stack []*xmlNode
	var root *xmlNode
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			n := &xmlNode{name: t.Name.Local}
			if len(stack) > 0 {
				parent := stack[len(stack)-1]
				parent.children = append(parent.children, n)
			} else {
				root = n
			}
			stack = append(stack, n)
		case xml.CharData:
			if len(stack) > 0 {
				stack[len(stack)-1].text += string(t)
			}
		case xml.EndElement:
			stack = stack[:len(stack)-1]
		}
	}
	if root == nil {
		return nil, fmt.Errorf("an empty document")
	}
	if keep {
		return map[string]any{root.name: root.value()}, nil
	}
	v, _ := root.value().(map[string]any)
	if v == nil {
		v = map[string]any{}
	}
	return v, nil
}

func (n *xmlNode) value() any {
	if len(n.children) == 0 {
		if s3Lists[n.name] && s3Wrappers[n.name] {
			return []any{}
		}
		return typedS3Value(n.name, n.text)
	}
	if s3Wrappers[n.name] {
		list := make([]any, len(n.children))
		for i, c := range n.children {
			list[i] = c.value()
		}
		return list
	}
	out := map[string]any{}
	for _, c := range n.children {
		v := c.value()
		prev, seen := out[c.name]
		switch {
		case !seen && s3Lists[c.name] && !s3Wrappers[c.name]:
			out[c.name] = []any{v}
		case !seen:
			out[c.name] = v
		default:
			list, isList := prev.([]any)
			if !isList {
				list = []any{prev}
			}
			out[c.name] = append(list, v)
		}
	}
	return out
}
