package manifest

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/iam"
)

const iamTrust = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}`

func TestParseRejectsIAM(t *testing.T) {
	tests := []struct {
		name, yaml, want string
	}{
		{"unknown key", "iam:\n  roles:\n    - name: r\n      assumeRolePolicy: t.json\n      maxSesionDuration: 3600\n", "maxSesionDuration"},
		{"unknown section key", "iam:\n  rolez: []\n", "rolez"},
		{"no name", "iam:\n  users:\n    - path: /x/\n", "iam.users[0]: name is required"},
		{"twice, ignoring case", "iam:\n  users:\n    - name: ci\n    - name: CI\n", "declared twice"},
		{"role without trust policy", "iam:\n  roles:\n    - name: r\n", "needs an assumeRolePolicy"},
		{"policy without document", "iam:\n  policies:\n    - name: p\n", "needs a document"},
		{"undeclared managed policy", "iam:\n  roles:\n    - name: r\n      assumeRolePolicy: t.json\n      managedPolicies: [nope]\n", `the policy "nope"`},
		{"undeclared group", "iam:\n  users:\n    - name: u\n      groups: [devs]\n", `the group "devs"`},
		{"unknown inline policy key", "iam:\n  users:\n    - name: u\n      policies:\n        - {name: p, documnt: x.json}\n", "documnt"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.yaml))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Parse: err = %v, want one naming %q", err, tt.want)
			}
		})
	}
}

func TestApplyIAM(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "trust.json"), []byte(iamTrust), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "send.json"), []byte(`{"Statement":[{"Effect":"Allow","Action":"sqs:*","Resource":"*"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "manifest.yaml")
	if err := os.WriteFile(path, []byte(`
iam:
  persistence: false
  policies:
    - name: read-orders
      document: {Statement: [{Effect: Allow, Action: "dynamodb:GetItem", Resource: "*"}]}
  groups:
    - name: devs
      managedPolicies: [read-orders]
  roles:
    - name: billing-worker
      persistence: true
      assumeRolePolicy: trust.json
      policies: [send.json]
      managedPolicies: [read-orders, "arn:aws:iam::aws:policy/ReadOnlyAccess"]
  users:
    - name: ci
      groups: [devs]
`), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	svc := iam.New(identity, clock.NewFake(time.Unix(0, 0)))
	if err := m.IAM.apply(svc); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if _, ok := svc.Role("arn:aws:iam::000000000000:role/billing-worker"); !ok {
		t.Fatal("the role was not created")
	}
	// Applying again over what exists changes nothing and fails on nothing.
	if err := m.IAM.apply(svc); err != nil {
		t.Fatalf("second apply: %v", err)
	}

	p := m.PersistenceFor(true)
	if !p.Keeps(ServiceIAM, iam.ResourceName(iam.KindRole, "billing-worker")) || p.Keeps(ServiceIAM, iam.ResourceName(iam.KindUser, "ci")) {
		t.Fatal("the persistence settings are not those of the manifest")
	}

	moved, err := Parse([]byte("iam:\n  roles:\n    - name: billing-worker\n      path: /other/\n      assumeRolePolicy: '" + iamTrust + "'\n"))
	if err != nil {
		t.Fatal(err)
	}
	if err := moved.IAM.apply(svc); err == nil || !errors.Is(err, iam.ErrConflict) {
		t.Fatalf("apply of a role moved to another path: err = %v, want a conflict", err)
	}

	bad, err := Parse([]byte("iam:\n  policies:\n    - name: bad\n      document: '{\"Version\":\"2012-10-17\"}'\n"))
	if err != nil {
		t.Fatal(err)
	}
	if err := bad.IAM.apply(svc); err == nil || !strings.Contains(err.Error(), "MalformedPolicyDocument") {
		t.Fatalf("apply of a policy without a Statement: err = %v", err)
	}
}
