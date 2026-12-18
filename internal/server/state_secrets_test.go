package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/manifest"
)

const secretsStateManifest = `
secretsManager:
  secrets:
    - name: kept
      value: from-manifest
    - name: scratch
      value: from-manifest
      persistence: false
ssm:
  parameters:
    - name: /kept
      value: from-manifest
    - name: /scratch
      value: from-manifest
      persistence: false
`

func TestSecretsAndParametersSurviveARestartAndAReset(t *testing.T) {
	dir := t.TempDir()
	m, err := manifest.Parse([]byte(secretsStateManifest))
	if err != nil {
		t.Fatal(err)
	}
	first, err := New(Config{Manifest: m, StateDir: dir, StateInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	// Changed through the API, so that a kept value differs from the manifest's.
	call := func(s *Server, target string, body string) string {
		t.Helper()
		rec := serveJSON(s, target, body)
		if rec.Code != 200 {
			t.Fatalf("%s %s = %d %s", target, body, rec.Code, rec.Body)
		}
		return rec.Body.String()
	}
	call(first, "secretsmanager.PutSecretValue", `{"SecretId":"kept","SecretString":"changed"}`)
	call(first, "secretsmanager.PutSecretValue", `{"SecretId":"scratch","SecretString":"changed"}`)
	call(first, "AmazonSSM.PutParameter", `{"Name":"/kept","Value":"changed","Overwrite":true}`)
	call(first, "AmazonSSM.PutParameter", `{"Name":"/scratch","Value":"changed","Overwrite":true}`)
	call(first, "AmazonSSM.PutParameter", `{"Name":"/extra","Value":"api"}`)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second, err := New(Config{Manifest: m, StateDir: dir, StateInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = second.Close() }()
	for target, want := range map[string][2]string{
		"secretsmanager.GetSecretValue": {`{"SecretId":"kept"}`, "changed"},
		"AmazonSSM.GetParameter":        {`{"Name":"/kept"}`, "changed"},
	} {
		if got := call(second, target, want[0]); !strings.Contains(got, want[1]) {
			t.Errorf("%s after a restart = %s, want %s", target, got, want[1])
		}
	}
	// Not kept: created again from the manifest.
	if got := call(second, "secretsmanager.GetSecretValue", `{"SecretId":"scratch"}`); !strings.Contains(got, "from-manifest") {
		t.Errorf("scratch secret after a restart = %s", got)
	}
	if got := call(second, "AmazonSSM.GetParameter", `{"Name":"/scratch"}`); !strings.Contains(got, "from-manifest") {
		t.Errorf("scratch parameter after a restart = %s", got)
	}
	// Created through the API, it follows its service: kept.
	if got := call(second, "AmazonSSM.GetParameter", `{"Name":"/extra"}`); !strings.Contains(got, "api") {
		t.Errorf("/extra after a restart = %s", got)
	}

	if err := second.Reset(); err != nil {
		t.Fatal(err)
	}
	if got := call(second, "secretsmanager.GetSecretValue", `{"SecretId":"kept"}`); !strings.Contains(got, "from-manifest") {
		t.Errorf("kept secret after a reset = %s", got)
	}
	if rec := serveJSON(second, "AmazonSSM.GetParameter", `{"Name":"/extra"}`); rec.Code != 400 {
		t.Errorf("/extra after a reset = %d, want 400", rec.Code)
	}
}

func serveJSON(s *Server, target, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
	req.Header.Set("X-Amz-Target", target)
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	return rec
}
