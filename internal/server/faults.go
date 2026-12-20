package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/fault"
)

// FaultRule makes the API calls it matches fail, answer late, or both: see
// fault.Rule.
type FaultRule = fault.Rule

// maxFaultBytes bounds the body of POST /_stratus/faults.
const maxFaultBytes = 64 << 10

// AddFault adds a fault rule, after the rules there are, and returns it as
// the emulator keeps it, with its id. The calls the rule matches fail from
// then on, in every account unless the rule names one. The calls the
// emulator makes itself, as one service does on another's behalf, never
// fail.
func (s *Server) AddFault(rule FaultRule) (FaultRule, error) { return s.faults.Add(rule) }

// Faults lists the fault rules, oldest first. A rule whose count is used up
// is gone.
func (s *Server) Faults() []FaultRule { return s.faults.Rules() }

// RemoveFault drops the fault rule with the id and reports whether there
// was one.
func (s *Server) RemoveFault(id string) bool { return s.faults.Remove(id) }

// ClearFaults drops every fault rule, the manifest's included: those come
// back with a reset.
func (s *Server) ClearFaults() { s.faults.Clear() }

// applyManifestFaults adds the fault rules the manifest declares.
func (s *Server) applyManifestFaults() error {
	for i, f := range s.manifest.Faults {
		rule, err := f.Rule()
		if err == nil {
			_, err = s.faults.Add(rule)
		}
		if err != nil {
			return fmt.Errorf("faults[%d]: %w", i, err)
		}
	}
	return nil
}

func (s *Server) handleFaults(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxFaultBytes))
		var rule FaultRule
		if err == nil {
			err = json.Unmarshal(body, &rule)
		}
		if err == nil {
			rule, err = s.AddFault(rule)
		}
		if err != nil {
			awsapi.WriteJSON(w, "application/json", http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		awsapi.WriteJSON(w, "application/json", http.StatusCreated, rule)
	case http.MethodDelete:
		s.ClearFaults()
		w.WriteHeader(http.StatusNoContent)
	default:
		rules := s.Faults()
		if rules == nil {
			rules = []FaultRule{}
		}
		awsapi.WriteJSON(w, "application/json", http.StatusOK, map[string]any{"faults": rules})
	}
}

func (s *Server) handleFault(w http.ResponseWriter, r *http.Request) {
	if !s.RemoveFault(r.PathValue("id")) {
		awsapi.WriteJSON(w, "application/json", http.StatusNotFound,
			map[string]string{"error": "there is no fault rule " + r.PathValue("id")})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
