package manifest

import (
	"strings"
	"testing"
)

// A function's timeoutSeconds follows Lambda's Timeout: up to 1800.
func TestLambdaTimeoutRange(t *testing.T) {
	doc := func(timeout string) []byte {
		return []byte("lambda:\n  functions:\n    - name: fn\n      endpoint: http://localhost:9000\n      timeoutSeconds: " + timeout + "\n")
	}
	if _, err := Parse(doc("1800")); err != nil {
		t.Errorf("timeoutSeconds 1800: %v", err)
	}
	if _, err := Parse(doc("1801")); err == nil || !strings.Contains(err.Error(), "between 1 and 1800") {
		t.Errorf("timeoutSeconds 1801: %v", err)
	}
}
