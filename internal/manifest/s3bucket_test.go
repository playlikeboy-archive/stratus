package manifest

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/dynamodb"
	"github.com/stratus-emulator/stratus/internal/kinesis"
	"github.com/stratus-emulator/stratus/internal/s3"
	"github.com/stratus-emulator/stratus/internal/sfn"
	"github.com/stratus-emulator/stratus/internal/sqs"
)

func targets(t *testing.T) Targets {
	t.Helper()
	c := clock.NewFake(time.Unix(0, 0))
	return Targets{Identity: identity, SQS: sqs.New(identity, c), Kinesis: kinesis.New(identity, c),
		S3: s3.New(identity, c, t.TempDir()), DynamoDB: dynamodb.New(identity, c), SFN: sfn.New(identity, c)}
}

func TestBucketCORSAndPolicyAreApplied(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "policy.json"), []byte("{\"Statement\": []}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "manifest.yaml")
	if err := os.WriteFile(file, []byte(`
s3:
  buckets:
    - name: web
      cors:
        - id: uploads
          allowedOrigins: ["https://*.example.com"]
          allowedMethods: [PUT, POST]
          allowedHeaders: ["*"]
          exposeHeaders: [ETag]
          maxAgeSeconds: 600
      policy: '{"Version":"2012-10-17","Statement":[]}'
    - name: filed
      policyFile: policy.json
    - name: mapped
      policy:
        Version: "2012-10-17"
        Statement:
          - Effect: Allow
            Principal: "*"
            Action: s3:GetObject
            Resource: arn:aws:s3:::mapped/*
`), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := Load(file)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	tg := targets(t)
	if err := m.Apply(tg); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	// Applying again, as after a restore or a reset, keeps working.
	if err := m.Apply(tg); err != nil {
		t.Fatalf("second Apply: %v", err)
	}
	for _, c := range []struct{ target, want string }{
		{"/web?cors", "<AllowedOrigin>https://*.example.com</AllowedOrigin>"},
		{"/web?cors", "<MaxAgeSeconds>600</MaxAgeSeconds>"},
		{"/web?policy", `{"Version":"2012-10-17","Statement":[]}`},
		{"/filed?policy", `{"Statement": []}`},
		{"/mapped?policy", `"Action":"s3:GetObject"`},
	} {
		rec := serve(tg.S3, c.target)
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), c.want) {
			t.Errorf("GET %s: %d %s; want %q", c.target, rec.Code, rec.Body, c.want)
		}
	}
}

func TestBucketCORSAndPolicyAreValidated(t *testing.T) {
	for name, c := range map[string]struct{ yaml, want string }{
		"a rule without origins":     {"      cors:\n        - allowedMethods: [GET]\n", "allowedOrigins"},
		"a method S3 lacks":          {"      cors:\n        - allowedOrigins: ['*']\n          allowedMethods: [PATCH]\n", "PATCH"},
		"an unknown cors key":        {"      cors:\n        - allowedOrigins: ['*']\n          allowedMethods: [GET]\n          origin: x\n", "origin"},
		"a policy that is no JSON":   {"      policy: 'not json'\n", "invalid Json"},
		"a policy without statement": {"      policy: '{}'\n", "Statement"},
		"policy and policyFile":      {"      policy: '{\"Statement\":[]}'\n      policyFile: p.json\n", "both"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte("s3:\n  buckets:\n    - name: b\n" + c.yaml))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error = %v, want one mentioning %q", err, c.want)
			}
		})
	}
	file := filepath.Join(t.TempDir(), "manifest.yaml")
	if err := os.WriteFile(file, []byte("s3:\n  buckets:\n    - name: b\n      policyFile: missing.json\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(file); err == nil || !strings.Contains(err.Error(), "missing.json") {
		t.Fatalf("Load with a missing policy file: %v", err)
	}
}

func serve(svc *s3.Service, target string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	svc.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	return rec
}
