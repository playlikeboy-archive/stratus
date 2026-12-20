package manifest

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestParseAccounts(t *testing.T) {
	m, err := Parse([]byte(`
sqs:
  queues: [{name: orders}]
accessKeys:
  AKIATEAMBLUE: "222222222222"
accounts:
  "222222222222":
    s3:
      buckets: [{name: lake}]
  "111111111111":
    persistence: false
    sqs:
      queues:
        - name: orders
          deadLetter: {queue: orders-dlq, maxReceiveCount: 2}
        - name: orders-dlq
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if got := m.AccountIDs(); !slices.Equal(got, []string{"111111111111", "222222222222"}) {
		t.Errorf("AccountIDs() = %v", got)
	}
	if got := m.Accounts["111111111111"].SQS.Queues; len(got) != 2 || got[0].Name != "orders" {
		t.Errorf("account 111111111111's queues: %+v", got)
	}
	if p := m.Accounts["111111111111"].Persistence; p == nil || *p {
		t.Errorf("account 111111111111's persistence: %v", p)
	}
	if m.Accounts["222222222222"].S3.Buckets[0].Name != "lake" || m.AccessKeys["AKIATEAMBLUE"] != "222222222222" {
		t.Errorf("the manifest: %+v", m)
	}
	if len(m.SQS.Queues) != 1 {
		t.Errorf("the top-level queues, the default account's: %+v", m.SQS.Queues)
	}
}

func TestParseRejectsAccounts(t *testing.T) {
	tests := []struct {
		name string
		yaml string
		want string
	}{
		{"an account id that is a name", "accounts:\n  prod:\n    sqs:\n      queues: [{name: a}]\n", `accounts: "prod" is not an account id: it must be 12 digits`},
		{"an account id of 11 digits", "accounts:\n  \"11111111111\": {}\n", "it must be 12 digits"},
		{"an unknown key in an account", "accounts:\n  \"111111111111\":\n    kafka: {}\n", "kafka"},
		{"an invalid resource in an account", "accounts:\n  \"111111111111\":\n    sqs:\n      queues:\n        - name: a\n        - name: a\n",
			`accounts.111111111111: sqs.queues: "a" is declared twice`},
		{"a dead-letter queue of another account", "sqs:\n  queues: [{name: dlq}]\naccounts:\n  \"111111111111\":\n    sqs:\n      queues:\n        - name: a\n          deadLetter: {queue: dlq, maxReceiveCount: 3}\n",
			`accounts.111111111111: sqs.queues: "a" has the dead-letter queue "dlq", which is not declared`},
		{"accounts in an account", "accounts:\n  \"111111111111\":\n    accounts:\n      \"222222222222\": {}\n", "accounts cannot be declared inside an account"},
		{"access keys in an account", "accounts:\n  \"111111111111\":\n    accessKeys: {AKIAX: \"111111111111\"}\n", "accessKeys is set at the top level"},
		{"a bucket in two accounts", "s3:\n  buckets: [{name: lake}]\naccounts:\n  \"111111111111\":\n    s3:\n      buckets: [{name: lake}]\n",
			`accounts.111111111111: s3.buckets: "lake" is declared in the default account too; bucket names are shared by all accounts`},
		{"a bucket in two declared accounts", "accounts:\n  \"111111111111\":\n    s3:\n      buckets: [{name: lake}]\n  \"222222222222\":\n    s3:\n      buckets: [{name: lake}]\n",
			`is declared in account 111111111111 too`},
		{"an access key mapped to a name", "accessKeys:\n  AKIAX: prod\n", `accessKeys: "AKIAX" maps to "prod", which is not an account id`},
		{"an access key that is an account id", "accessKeys:\n  \"111111111111\": \"222222222222\"\n", "is an account id already"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.yaml))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want one mentioning %q", err, tt.want)
			}
		})
	}
}

// Files an account's resources name are read relative to the manifest, as
// the top-level ones are.
func TestLoadReadsTheFilesOfAccounts(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "machine.json"), []byte(`{"StartAt":"Done","States":{"Done":{"Type":"Pass","End":true}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "stratus.yaml")
	if err := os.WriteFile(path, []byte(`
accounts:
  "111111111111":
    stepFunctions:
      stateMachines:
        - name: flow
          definitionFile: machine.json
`), 0o644); err != nil {
		t.Fatal(err)
	}
	m, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := m.Accounts["111111111111"].StepFunctions.StateMachines[0].Definition; !strings.Contains(got, `"StartAt"`) {
		t.Errorf("the definition of the account's state machine: %q", got)
	}
	if err := os.Remove(filepath.Join(dir, "machine.json")); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "accounts.111111111111") {
		t.Errorf("Load without the file = %v", err)
	}
}
