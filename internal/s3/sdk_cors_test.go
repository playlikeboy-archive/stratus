package s3_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/s3"
)

func TestSDKCorsRoundTrip(t *testing.T) {
	e := start(t, clock.System{})
	e.mustCreateBucket(t, "web", s3.BucketOptions{})
	ctx := t.Context()
	_, err := e.client.GetBucketCors(ctx, &s3sdk.GetBucketCorsInput{Bucket: aws.String("web")})
	wantAPIError(t, err, "NoSuchCORSConfiguration")
	wantStatus(t, err, 404)

	rules := []types.CORSRule{
		{ID: aws.String("uploads"), AllowedMethods: []string{"PUT", "POST"}, AllowedOrigins: []string{"https://*.example.com"},
			AllowedHeaders: []string{"*"}, ExposeHeaders: []string{"ETag", "x-amz-request-id"}, MaxAgeSeconds: aws.Int32(3000)},
		{AllowedMethods: []string{"GET"}, AllowedOrigins: []string{"*"}},
	}
	if _, err := e.client.PutBucketCors(ctx, &s3sdk.PutBucketCorsInput{
		Bucket: aws.String("web"), CORSConfiguration: &types.CORSConfiguration{CORSRules: rules},
	}); err != nil {
		t.Fatalf("PutBucketCors: %v", err)
	}
	got, err := e.client.GetBucketCors(ctx, &s3sdk.GetBucketCorsInput{Bucket: aws.String("web")})
	if err != nil || len(got.CORSRules) != 2 {
		t.Fatalf("GetBucketCors = %+v, %v", got, err)
	}
	first := got.CORSRules[0]
	if aws.ToString(first.ID) != "uploads" || strings.Join(first.AllowedMethods, ",") != "PUT,POST" ||
		strings.Join(first.AllowedOrigins, ",") != "https://*.example.com" || strings.Join(first.AllowedHeaders, ",") != "*" ||
		strings.Join(first.ExposeHeaders, ",") != "ETag,x-amz-request-id" || aws.ToInt32(first.MaxAgeSeconds) != 3000 {
		t.Errorf("first rule = %+v", first)
	}
	if second := got.CORSRules[1]; second.MaxAgeSeconds != nil || second.ID != nil || second.AllowedOrigins[0] != "*" {
		t.Errorf("second rule = %+v", second)
	}

	_, err = e.client.PutBucketCors(ctx, &s3sdk.PutBucketCorsInput{Bucket: aws.String("web"), CORSConfiguration: &types.CORSConfiguration{
		CORSRules: []types.CORSRule{{AllowedMethods: []string{"PATCH"}, AllowedOrigins: []string{"*"}}},
	}})
	wantAPIError(t, err, "InvalidRequest")
	_, err = e.client.PutBucketCors(ctx, &s3sdk.PutBucketCorsInput{Bucket: aws.String("web"), CORSConfiguration: &types.CORSConfiguration{
		CORSRules: []types.CORSRule{{AllowedMethods: []string{"GET"}, AllowedOrigins: []string{"https://*.*.example.com"}}},
	}})
	wantAPIError(t, err, "InvalidRequest")

	if _, err := e.client.DeleteBucketCors(ctx, &s3sdk.DeleteBucketCorsInput{Bucket: aws.String("web")}); err != nil {
		t.Fatalf("DeleteBucketCors: %v", err)
	}
	_, err = e.client.GetBucketCors(ctx, &s3sdk.GetBucketCorsInput{Bucket: aws.String("web")})
	wantAPIError(t, err, "NoSuchCORSConfiguration")
	_, err = e.client.GetBucketCors(ctx, &s3sdk.GetBucketCorsInput{Bucket: aws.String("missing")})
	wantAPIError(t, err, "NoSuchBucket")
}

const corsXML = `<CORSConfiguration>
<CORSRule><ID>up</ID><AllowedOrigin>https://*.example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod>
<AllowedHeader>content-*</AllowedHeader><AllowedHeader>x-amz-meta-*</AllowedHeader><ExposeHeader>ETag</ExposeHeader><MaxAgeSeconds>600</MaxAgeSeconds></CORSRule>
<CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>HEAD</AllowedMethod></CORSRule>
</CORSConfiguration>`

func TestCorsPreflightAndActualRequests(t *testing.T) {
	e := start(t, clock.System{})
	e.mustCreateBucket(t, "web", s3.BucketOptions{})
	e.mustPut(t, "web", "a.txt", "hello")

	// Without a configuration every preflight is refused.
	status, _, body := raw(t, e, http.MethodOptions, "/web/a.txt", "", map[string]string{
		"Origin": "https://app.example.com", "Access-Control-Request-Method": "PUT"})
	if status != http.StatusForbidden || !strings.Contains(body, "<Code>AccessForbidden</Code>") ||
		!strings.Contains(body, "CORS is not enabled for this bucket.") {
		t.Fatalf("preflight without CORS: %d %s", status, body)
	}
	if status, _, body = raw(t, e, http.MethodPut, "/web?cors", corsXML, nil); status != http.StatusOK {
		t.Fatalf("PutBucketCors: %d %s", status, body)
	}

	preflight := func(origin, method, headers string) (int, http.Header, string) {
		h := map[string]string{"Origin": origin, "Access-Control-Request-Method": method}
		if headers != "" {
			h["Access-Control-Request-Headers"] = headers
		}
		return raw(t, e, http.MethodOptions, "/web/a.txt", "", h)
	}
	status, h, _ := preflight("https://app.example.com", "PUT", "Content-Type, x-amz-meta-owner")
	if status != http.StatusOK ||
		h.Get("Access-Control-Allow-Origin") != "https://app.example.com" ||
		h.Get("Access-Control-Allow-Methods") != "PUT" ||
		h.Get("Access-Control-Allow-Headers") != "Content-Type, x-amz-meta-owner" ||
		h.Get("Access-Control-Expose-Headers") != "ETag" ||
		h.Get("Access-Control-Max-Age") != "600" ||
		h.Get("Access-Control-Allow-Credentials") != "true" ||
		!strings.Contains(h.Get("Vary"), "Origin") {
		t.Errorf("matching preflight: %d %v", status, h)
	}
	// The wildcard origin rule answers *, and the first matching rule wins.
	status, h, _ = preflight("https://other.org", "GET", "")
	if status != http.StatusOK || h.Get("Access-Control-Allow-Origin") != "*" || h.Get("Access-Control-Allow-Methods") != "GET, HEAD" {
		t.Errorf("wildcard preflight: %d %v", status, h)
	}
	for name, c := range map[string]struct{ origin, method, headers string }{
		"origin not allowed":   {"https://other.org", "PUT", ""},
		"method not allowed":   {"https://app.example.com", "DELETE", ""},
		"header not allowed":   {"https://app.example.com", "PUT", "authorization"},
		"wildcard needs a dot": {"https://example.com", "PUT", ""},
	} {
		status, _, body := preflight(c.origin, c.method, c.headers)
		if status != http.StatusForbidden || !strings.Contains(body, "<Code>AccessForbidden</Code>") ||
			!strings.Contains(body, "This CORS request is not allowed") {
			t.Errorf("%s: %d %s", name, status, body)
		}
	}
	if status, _, body := raw(t, e, http.MethodOptions, "/web/a.txt", "", map[string]string{"Access-Control-Request-Method": "GET"}); status != http.StatusBadRequest ||
		!strings.Contains(body, "Origin request header needed") {
		t.Errorf("preflight without Origin: %d %s", status, body)
	}
	if status, _, body := raw(t, e, http.MethodOptions, "/nope/a.txt", "", map[string]string{
		"Origin": "https://app.example.com", "Access-Control-Request-Method": "GET"}); status != http.StatusNotFound ||
		!strings.Contains(body, "NoSuchBucket") {
		t.Errorf("preflight on a missing bucket: %d %s", status, body)
	}

	// An actual request carrying an Origin gets the rule's headers, errors included.
	status, h, body = raw(t, e, http.MethodGet, "/web/a.txt", "", map[string]string{"Origin": "https://app.example.com"})
	if status != http.StatusOK || body != "hello" || h.Get("Access-Control-Allow-Origin") != "*" {
		t.Errorf("GET with Origin: %d %q %v", status, body, h)
	}
	status, h, _ = raw(t, e, http.MethodPut, "/web/b.txt", "x", map[string]string{"Origin": "https://app.example.com"})
	if status != http.StatusOK || h.Get("Access-Control-Allow-Origin") != "https://app.example.com" ||
		h.Get("Access-Control-Expose-Headers") != "ETag" {
		t.Errorf("PUT with Origin: %d %v", status, h)
	}
	status, h, _ = raw(t, e, http.MethodGet, "/web/missing", "", map[string]string{"Origin": "https://app.example.com"})
	if status != http.StatusNotFound || h.Get("Access-Control-Allow-Origin") != "*" {
		t.Errorf("404 with Origin: %d %v", status, h)
	}
	_, h, _ = raw(t, e, http.MethodDelete, "/web/b.txt", "", map[string]string{"Origin": "https://other.org"})
	if h.Get("Access-Control-Allow-Origin") != "" {
		t.Errorf("DELETE from an origin no rule allows got %v", h)
	}
	_, h, _ = raw(t, e, http.MethodGet, "/web/a.txt", "", nil)
	if h.Get("Access-Control-Allow-Origin") != "" {
		t.Errorf("a request without Origin got %v", h)
	}

	// A browser uploads through a presigned URL: preflight unsigned, then the signed PUT.
	url := e.srv.URL + "/web/c.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=test%2F20260101%2Feu-central-1%2Fs3%2Faws4_request&X-Amz-Date=20260101T000000Z&X-Amz-Expires=604800&X-Amz-Signature=x"
	pre, _ := http.NewRequestWithContext(t.Context(), http.MethodOptions, url, nil)
	pre.Header.Set("Origin", "https://app.example.com")
	pre.Header.Set("Access-Control-Request-Method", "PUT")
	if resp := do(t, pre); resp.StatusCode != http.StatusOK || resp.Header.Get("Access-Control-Allow-Origin") == "" {
		t.Errorf("presigned preflight: %d %v", resp.StatusCode, resp.Header)
	}

	// Deleting the configuration turns enforcement off again.
	raw(t, e, http.MethodDelete, "/web?cors", "", nil)
	if status, _, _ := preflight("https://app.example.com", "PUT", ""); status != http.StatusForbidden {
		t.Errorf("preflight after DeleteBucketCors: %d", status)
	}
}
