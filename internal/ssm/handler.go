package ssm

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
	"PutParameter":            op((*Service).putParameter),
	"GetParameter":            op((*Service).getParameter),
	"GetParameters":           op((*Service).getParameters),
	"GetParametersByPath":     op((*Service).getParametersByPath),
	"DescribeParameters":      op((*Service).describeParameters),
	"GetParameterHistory":     op((*Service).getParameterHistory),
	"DeleteParameter":         op((*Service).deleteParameter),
	"DeleteParameters":        op((*Service).deleteParameters),
	"LabelParameterVersion":   op((*Service).labelParameterVersion),
	"UnlabelParameterVersion": op((*Service).unlabelParameterVersion),
	"AddTagsToResource":       op((*Service).addTagsToResource),
	"RemoveTagsFromResource":  op((*Service).removeTagsFromResource),
	"ListTagsForResource":     op((*Service).listTagsForResource),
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
			Message: "stratus speaks only the Systems Manager JSON protocol: the request has no X-Amz-Target header.",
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
