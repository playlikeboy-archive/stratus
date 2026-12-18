package manifest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/secretsmanager"
	"github.com/stratus-emulator/stratus/internal/ssm"
)

func TestSecretsAndParametersValidation(t *testing.T) {
	for name, tc := range map[string]struct{ yaml, want string }{
		"secret without name":   {"secretsManager:\n  secrets:\n    - value: x\n", "secretsManager.secrets[0]: name is required"},
		"secret twice":          {"secretsManager:\n  secrets:\n    - {name: a, value: x}\n    - {name: a, value: y}\n", `"a" is declared twice`},
		"secret without value":  {"secretsManager:\n  secrets:\n    - name: a\n", "exactly one of value and valueFile"},
		"secret with both":      {"secretsManager:\n  secrets:\n    - {name: a, value: x, valueFile: f}\n", "exactly one of value and valueFile"},
		"secret unknown key":    {"secretsManager:\n  secrets:\n    - {name: a, value: x, colour: red}\n", "colour"},
		"param without name":    {"ssm:\n  parameters:\n    - value: x\n", "ssm.parameters[0]: name is required"},
		"param twice":           {"ssm:\n  parameters:\n    - {name: /a, value: x}\n    - {name: /a, value: y}\n", `"/a" is declared twice`},
		"param without value":   {"ssm:\n  parameters:\n    - name: /a\n", "needs a value"},
		"param with a bad type": {"ssm:\n  parameters:\n    - {name: /a, value: x, type: Blob}\n", "String, StringList or SecureString"},
		"param unknown key":     {"ssm:\n  parameters:\n    - {name: /a, value: x, tier: Advanced}\n", "tier"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Parse = %v, want an error containing %q", err, tc.want)
			}
		})
	}
}

func TestApplyCreatesSecretsAndParameters(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "cert.pem"), []byte("-----BEGIN-----\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "manifest.yaml")
	if err := os.WriteFile(file, []byte(`
secretsManager:
  secrets:
    - name: db/password
      value: hunter2
    - name: tls/cert
      valueFile: cert.pem
ssm:
  parameters:
    - name: /app/feature-flag
      value: "on"
    - name: /app/hosts
      value: a,b
      type: StringList
    - name: /app/token
      value: t
      type: SecureString
`), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := Load(file)
	if err != nil {
		t.Fatal(err)
	}
	clk := clock.NewFake(time.Unix(0, 0))
	secrets, params := secretsmanager.New(identity, clk), ssm.New(identity, clk)
	targets := Targets{Identity: identity, SecretsManager: secrets, SSM: params}
	if err := m.Apply(targets); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	// Applied again, as after a restore, nothing changes and nothing fails.
	if err := m.Apply(targets); err != nil {
		t.Fatalf("second Apply: %v", err)
	}
	data, err := secrets.Snapshot(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"db/password"`, `"hunter2"`, `"tls/cert"`, "BEGIN"} {
		if !strings.Contains(string(data), want) {
			t.Errorf("the secrets %s lack %s", data, want)
		}
	}
	data, err = params.Snapshot(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"/app/feature-flag"`, `"on"`, `"StringList"`, `"SecureString"`} {
		if !strings.Contains(string(data), want) {
			t.Errorf("the parameters %s lack %s", data, want)
		}
	}

	if _, err := Load(filepath.Join(dir, "missing.yaml")); err == nil {
		t.Error("a missing manifest was loaded")
	}
	bad := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(bad, []byte("secretsManager:\n  secrets:\n    - {name: a, valueFile: nope.txt}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(bad); err == nil || !strings.Contains(err.Error(), `secret "a"`) {
		t.Errorf("Load of a manifest with a missing value file = %v", err)
	}
}

func TestPersistenceOfSecretsAndParameters(t *testing.T) {
	m, err := Parse([]byte(`
secretsManager:
  persistence: false
  secrets:
    - {name: kept, value: x, persistence: true}
    - {name: dropped, value: x}
ssm:
  parameters:
    - {name: /kept, value: x}
    - {name: /dropped, value: x, persistence: false}
`))
	if err != nil {
		t.Fatal(err)
	}
	p := m.PersistenceFor(true)
	for _, tc := range []struct {
		service, name string
		want          bool
	}{
		{ServiceSecretsManager, "kept", true}, {ServiceSecretsManager, "dropped", false}, {ServiceSecretsManager, "other", false},
		{ServiceSSM, "/kept", true}, {ServiceSSM, "/dropped", false}, {ServiceSSM, "/other", true},
	} {
		if got := p.Keeps(tc.service, tc.name); got != tc.want {
			t.Errorf("Keeps(%s, %s) = %v, want %v", tc.service, tc.name, got, tc.want)
		}
	}
}
