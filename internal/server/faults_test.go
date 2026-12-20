package server

import (
	"slices"
	"testing"

	"github.com/stratus-emulator/stratus/internal/fault"
)

// TestEveryServiceCanBeFaulted fails when a service is added to the gateway
// without being a service a fault rule can name.
func TestEveryServiceCanBeFaulted(t *testing.T) {
	s, err := New(Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	known := fault.Services()
	for _, name := range s.gateway.Services() {
		if !slices.Contains(known, name) {
			t.Errorf("the service %s is not one a fault rule can name", name)
		}
	}
	for _, name := range known {
		if !slices.Contains(s.gateway.Services(), name) {
			t.Errorf("fault rules name the service %s, which the gateway does not have", name)
		}
	}
}
