package s3

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
)

func call(t *testing.T, s *Service, method, target, body string, headers map[string]string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	return rec.Code, rec.Body.String()
}

func TestConfigurationSurvivesASnapshotAndAReset(t *testing.T) {
	identity := awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}
	clk := clock.NewFake(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	dir := t.TempDir()
	s := New(identity, clk, dir)
	if status, body := call(t, s, http.MethodPut, "/vault", "", map[string]string{"x-amz-bucket-object-lock-enabled": "true", "x-amz-acl": "public-read"}); status != 200 {
		t.Fatalf("CreateBucket: %d %s", status, body)
	}
	until := clk.Now().Add(time.Hour).Format(time.RFC3339)
	status, _ := call(t, s, http.MethodPut, "/vault/k", "data", map[string]string{
		"x-amz-object-lock-mode": "COMPLIANCE", "x-amz-object-lock-retain-until-date": until,
		"x-amz-server-side-encryption": "aws:kms", "x-amz-server-side-encryption-aws-kms-key-id": "k1", "x-amz-acl": "authenticated-read"})
	if status != 200 {
		t.Fatalf("PutObject: %d", status)
	}
	config := map[string]string{
		"cors":         `<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>`,
		"website":      `<WebsiteConfiguration><IndexDocument><Suffix>i.html</Suffix></IndexDocument></WebsiteConfiguration>`,
		"metrics&id=m": `<MetricsConfiguration><Id>m</Id></MetricsConfiguration>`,
	}
	for sub, doc := range config {
		if status, body := call(t, s, http.MethodPut, "/vault?"+sub, doc, nil); status != 200 {
			t.Fatalf("PUT ?%s: %d %s", sub, status, body)
		}
	}
	policy := `{"Statement":[]}`
	if status, body := call(t, s, http.MethodPut, "/vault?policy", policy, nil); status != 204 {
		t.Fatalf("PutBucketPolicy: %d %s", status, body)
	}

	data, err := s.Snapshot(nil)
	if err != nil {
		t.Fatal(err)
	}
	next := New(identity, clk, dir)
	if err := next.Restore(data, nil); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	for _, c := range []struct{ target, want string }{
		{"/vault?cors", "<AllowedOrigin>*</AllowedOrigin>"},
		{"/vault?website", "<Suffix>i.html</Suffix>"},
		{"/vault?metrics&id=m", "<Id>m</Id>"},
		{"/vault?policy", policy},
		{"/vault?acl", "AllUsers"},
		{"/vault?object-lock", "<ObjectLockEnabled>Enabled</ObjectLockEnabled>"},
		{"/vault/k?retention", "<Mode>COMPLIANCE</Mode>"},
		{"/vault/k?acl", "AuthenticatedUsers"},
	} {
		if status, body := call(t, next, http.MethodGet, c.target, "", nil); status != 200 || !strings.Contains(body, c.want) {
			t.Errorf("after Restore GET %s: %d %s; want %s", c.target, status, body, c.want)
		}
	}
	req := httptest.NewRequest(http.MethodHead, "/vault/k", nil)
	rec := httptest.NewRecorder()
	next.ServeHTTP(rec, req)
	if rec.Header().Get("x-amz-server-side-encryption") != "aws:kms" ||
		rec.Header().Get("x-amz-server-side-encryption-aws-kms-key-id") != "k1" ||
		rec.Header().Get("x-amz-object-lock-mode") != "COMPLIANCE" {
		t.Errorf("headers after Restore: %v", rec.Header())
	}

	next.Reset()
	if status, _ := call(t, next, http.MethodPut, "/vault", "", nil); status != 200 {
		t.Fatalf("CreateBucket after Reset: %d", status)
	}
	for _, target := range []string{"/vault?cors", "/vault?policy", "/vault?website", "/vault?object-lock", "/vault?metrics&id=m"} {
		if status, body := call(t, next, http.MethodGet, target, "", nil); status != http.StatusNotFound {
			t.Errorf("GET %s after Reset: %d %s", target, status, body)
		}
	}
}
