package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The configuration of a bucket and the lock state of its objects are kept
// with the bucket, and a reset drops what a test added.
func TestBucketConfigurationIsKeptAcrossARestartAndClearedByAReset(t *testing.T) {
	const text = `
sqs:
  queues:
    - name: jobs
s3:
  buckets:
    - name: docs
      cors:
        - allowedOrigins: ["https://app.example.com"]
          allowedMethods: [PUT]
          maxAgeSeconds: 60
      policy:
        Version: "2012-10-17"
        Statement: []
`
	dir := t.TempDir()
	first := newStateServer(t, dir, text)
	send := func(s *Server, method, target, body string, headers map[string]string) (int, string) {
		req := httptest.NewRequest(method, target, strings.NewReader(body))
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, req)
		out, _ := io.ReadAll(rec.Body)
		return rec.Code, string(out)
	}
	if status, body := send(first, http.MethodPut, "/docs?website", `<WebsiteConfiguration><IndexDocument><Suffix>i.html</Suffix></IndexDocument></WebsiteConfiguration>`, nil); status != 200 {
		t.Fatalf("PutBucketWebsite: %d %s", status, body)
	}
	if status, body := send(first, http.MethodPut, "/locked", "", map[string]string{"x-amz-bucket-object-lock-enabled": "true"}); status != 200 {
		t.Fatalf("CreateBucket: %d %s", status, body)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second := newStateServer(t, dir, text)
	defer func() { _ = second.Close() }()
	for target, want := range map[string]string{
		"/docs?website":       "i.html",
		"/docs?cors":          "https://app.example.com",
		"/docs?policy":        `"Statement":[]`,
		"/locked?object-lock": "Enabled",
	} {
		if status, body := send(second, http.MethodGet, target, "", nil); status != 200 || !strings.Contains(body, want) {
			t.Errorf("GET %s after a restart: %d %s; want %q", target, status, body, want)
		}
	}
	if status, body := send(second, http.MethodOptions, "/docs/a", "", map[string]string{
		"Origin": "https://app.example.com", "Access-Control-Request-Method": "PUT"}); status != 200 {
		t.Errorf("preflight after a restart: %d %s", status, body)
	}

	if status, body := send(second, http.MethodPost, "/_stratus/reset", "", nil); status >= 300 {
		t.Fatalf("reset: %d %s", status, body)
	}
	if status, body := send(second, http.MethodGet, "/docs?website", "", nil); status != 404 || !strings.Contains(body, "NoSuchWebsiteConfiguration") {
		t.Errorf("website after a reset: %d %s", status, body)
	}
	if status, body := send(second, http.MethodGet, "/docs?cors", "", nil); status != 200 || !strings.Contains(body, "app.example.com") {
		t.Errorf("the manifest's CORS after a reset: %d %s", status, body)
	}
	if status, _ := send(second, http.MethodGet, "/locked?object-lock", "", nil); status != 404 {
		t.Errorf("a bucket made by a test survived the reset: %d", status)
	}
}
