package secretsmanager

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

const (
	contentType     = "application/x-amz-json-1.1"
	maxRequestBytes = 1 << 20
)

type operation func(s *Service, body []byte) (any, error)

var operations = map[string]operation{
	"CreateSecret":             op((*Service).createSecret),
	"GetSecretValue":           op((*Service).getSecretValue),
	"BatchGetSecretValue":      op((*Service).batchGetSecretValue),
	"PutSecretValue":           op((*Service).putSecretValue),
	"UpdateSecret":             op((*Service).updateSecret),
	"DescribeSecret":           op((*Service).describeSecret),
	"ListSecrets":              op((*Service).listSecrets),
	"DeleteSecret":             op((*Service).deleteSecret),
	"RestoreSecret":            op((*Service).restoreSecret),
	"ListSecretVersionIds":     op((*Service).listSecretVersionIds),
	"UpdateSecretVersionStage": op((*Service).updateSecretVersionStage),
	"GetRandomPassword":        op((*Service).getRandomPassword),
	"TagResource":              op((*Service).tagResource),
	"UntagResource":            op((*Service).untagResource),
	"GetResourcePolicy":        op((*Service).getResourcePolicy),
	"PutResourcePolicy":        op((*Service).putResourcePolicy),
	"DeleteResourcePolicy":     op((*Service).deleteResourcePolicy),
	"ValidateResourcePolicy":   op((*Service).validateResourcePolicy),
	"RotateSecret":             op((*Service).rotateSecret),
	"CancelRotateSecret":       op((*Service).cancelRotateSecret),
}

// op adapts a typed operation: it decodes the request body into In.
func op[In any](fn func(*Service, In) (any, error)) operation {
	return func(s *Service, body []byte) (any, error) {
		var in In
		if len(body) > 0 {
			if err := json.Unmarshal(body, &in); err != nil {
				return nil, &awsapi.Error{
					Status:  http.StatusBadRequest,
					Code:    "SerializationException",
					Message: "The request body is not valid JSON for this operation: " + err.Error(),
				}
			}
		}
		return fn(s, in)
	}
}

func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	out, err := s.serve(w, r)
	if err != nil {
		var apiErr *awsapi.Error
		if !errors.As(err, &apiErr) {
			apiErr = &awsapi.Error{Status: http.StatusInternalServerError, Code: "InternalFailure", Message: err.Error()}
		}
		awsapi.WriteJSON(w, contentType, apiErr.Status, map[string]string{"__type": apiErr.Code, "message": apiErr.Message})
		return
	}
	awsapi.WriteJSON(w, contentType, http.StatusOK, out)
}

func (s *Service) serve(w http.ResponseWriter, r *http.Request) (any, error) {
	target := r.Header.Get("X-Amz-Target")
	if target == "" {
		return nil, &awsapi.Error{
			Status:  http.StatusBadRequest,
			Code:    "UnsupportedProtocol",
			Message: "stratus speaks only the Secrets Manager JSON protocol: the request has no X-Amz-Target header.",
		}
	}
	name := strings.TrimPrefix(target, targetPrefix)
	handle, ok := operations[name]
	if !ok {
		return nil, errUnsupported(name)
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBytes))
	if err != nil {
		return nil, errValidation("The request body could not be read or is too large.")
	}
	if s.authz != nil {
		if err := s.authorize(r, name, body); err != nil {
			return nil, err
		}
	}
	if s.faults != nil {
		if err := s.fault(r, name, body); err != nil {
			return nil, err
		}
	}
	return handle(s, body)
}

type empty struct{}

// epoch renders a time as the epoch seconds, with milliseconds, the JSON
// protocol uses for timestamps.
func epoch(t time.Time) float64 { return float64(t.UnixMilli()) / 1000 }

func epochPtr(t time.Time) *float64 {
	if t.IsZero() {
		return nil
	}
	v := epoch(t)
	return &v
}
