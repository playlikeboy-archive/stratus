package server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/iam"
	"github.com/stratus-emulator/stratus/internal/manifest"
)

func TestParseIAMMode(t *testing.T) {
	for in, want := range map[string]IAMMode{
		"": IAMOff, "false": IAMOff, "off": IAMOff, "true": IAMEnforce, "enforce": IAMEnforce, "on": IAMEnforce,
		"log": IAMLog, " LOG ": IAMLog,
	} {
		if got, err := ParseIAMMode(in); err != nil || got != want {
			t.Errorf("ParseIAMMode(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := ParseIAMMode("maybe"); err == nil {
		t.Error("ParseIAMMode(maybe) succeeded")
	}
}

func newEnforcingServer(t *testing.T, mode IAMMode) *Server {
	t.Helper()
	m, err := manifest.Parse([]byte(uiManifest))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := New(Config{Manifest: m, DataDir: t.TempDir(), IAM: mode})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return srv
}

// signedBy is a request signed with the access key.
func signedBy(key string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/", http.NoBody)
	if key != "" {
		r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+key+"/20260101/us-east-1/sqs/aws4_request, SignedHeaders=host, Signature=0")
	}
	return r
}

// A stored policy that cannot be parsed denies: it is never taken to allow.
// Only the root user of the resource's own account gets past it, so that
// the policy can be replaced.
func TestEnforcerFailsClosedOnABrokenPolicy(t *testing.T) {
	srv := newEnforcingServer(t, IAMEnforce)
	queue := "arn:aws:sqs:us-east-1:" + srv.identity.Account + ":jobs"
	broken := awsapi.Allow("sqs:SendMessage", queue).With(`{"Statement": "not a statement"`)

	other := signedBy("222222222222")
	d := srv.enforcer.Authorize(other, broken)
	if d == nil || !strings.Contains(d.Message, "cannot be evaluated") {
		t.Fatalf("another account with a broken queue policy: %+v", d)
	}
	if d := srv.enforcer.Authorize(signedBy(""), broken); d == nil {
		t.Error("an anonymous caller got past a broken queue policy")
	}
	if d := srv.enforcer.Authorize(signedBy(srv.identity.Account), broken); d != nil {
		t.Errorf("the owner's root user is shut out by a broken policy: %+v", d)
	}

	// A user whose own policy is broken is denied everything.
	if err := srv.targets.IAM.EnsureUser(iam.UserSpec{Name: "ann", Policies: map[string]string{
		"inline": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"NoSuchOperator":{"aws:username":"x"}}}]}`}}); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	req, err := http.NewRequest(http.MethodPost, ts.URL, strings.NewReader("Action=CreateAccessKey&Version=2010-05-08&UserName=ann"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/iam/aws4_request, SignedHeaders=host, Signature=0")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	_, rest, _ := strings.Cut(string(body), "<AccessKeyId>")
	key, _, ok := strings.Cut(rest, "</AccessKeyId>")
	if !ok {
		t.Fatalf("CreateAccessKey = %d %s", resp.StatusCode, body)
	}
	d = srv.enforcer.Authorize(signedBy(key), awsapi.Allow("sqs:ListQueues", "*"))
	if d == nil || !strings.Contains(d.Message, "cannot be evaluated") {
		t.Errorf("a user with a broken policy: %+v", d)
	}
	denials := srv.IAMDenials()
	if len(denials) != 3 || !strings.HasPrefix(denials[2].Reason, "ExplicitDeny: the policy") {
		t.Errorf("denials = %+v", denials)
	}
}

// The emulator's own calls and the control plane are never checked.
func TestEnforcerLeavesInternalCallsAlone(t *testing.T) {
	srv := newEnforcingServer(t, IAMEnforce)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)

	// An unsigned request to a service is anonymous and denied...
	resp, err := http.Get(ts.URL + "/files")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("anonymous listing = %d, want 403", resp.StatusCode)
	}
	// ...the web panel and the control endpoints, as unsigned, are served.
	for _, path := range []string{"/_stratus/ready", "/_stratus/ui", "/_stratus/ui/s3/files", "/_stratus/ui/sqs/jobs", "/_stratus/iam/denials"} {
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s = %d: %.200s", path, resp.StatusCode, body)
		}
	}
	// A call marked as the emulator's own is allowed whatever it asks.
	internal := signedBy("").WithContext(awsapi.WithCaller(context.Background(), awsapi.Caller{Account: srv.identity.Account, Internal: true}))
	if d := srv.enforcer.Authorize(internal, awsapi.Allow("sqs:DeleteQueue", "*")); d != nil {
		t.Errorf("an internal call was denied: %+v", d)
	}
	if err := srv.Reset(); err != nil {
		t.Fatal(err)
	}
	if len(srv.IAMDenials()) != 0 {
		t.Error("Reset kept the denials")
	}
}

// Without enforcement the services have no authorizer at all.
func TestEnforcerIsAbsentWhenOff(t *testing.T) {
	srv := newEnforcingServer(t, IAMOff)
	if srv.enforcer != nil || srv.IAMMode() != IAMOff || srv.IAMDenials() != nil {
		t.Errorf("enforcer = %v, mode %v", srv.enforcer, srv.IAMMode())
	}
}
