package dynamodb

import "testing"

// TestEveryOperationHasAnAuthorization fails when an operation is added
// without saying what IAM authorizes for it: with enforcement on, such an
// operation would be denied to everyone.
func TestEveryOperationHasAnAuthorization(t *testing.T) {
	check := func(kind string, ops map[string]operation, auth map[string]authorization) {
		for name := range ops {
			if _, ok := auth[name]; !ok {
				t.Errorf("the %s operation %s has no authorization", kind, name)
			}
		}
		for name := range auth {
			if _, ok := ops[name]; !ok {
				t.Errorf("the %s authorizations name %s, which is no operation", kind, name)
			}
		}
	}
	check("DynamoDB", operations, authorizations)
	check("DynamoDB Streams", streamOperations, streamAuthorizations)
}
