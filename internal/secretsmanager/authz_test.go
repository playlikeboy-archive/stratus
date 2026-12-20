package secretsmanager

import "testing"

// TestEveryOperationHasAnAuthorization fails when an operation is added
// without saying what IAM authorizes for it: with enforcement on, such an
// operation would be denied to everyone.
func TestEveryOperationHasAnAuthorization(t *testing.T) {
	for name := range operations {
		if _, ok := authorizations[name]; !ok {
			t.Errorf("the operation %s has no entry in authorizations", name)
		}
	}
	for name := range authorizations {
		if _, ok := operations[name]; !ok {
			t.Errorf("authorizations names %s, which is no operation", name)
		}
	}
}
