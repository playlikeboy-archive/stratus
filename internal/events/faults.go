package events

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetFaultInjector lets tests make EventBridge fail: every operation asks f
// first, after IAM has authorized it. It must be called before the service
// serves requests.
func (s *Service) SetFaultInjector(f awsapi.FaultInjector) { s.faults = f }

// faultErrors are the errors EventBridge answers injected faults with: its
// InternalException, and the ThrottlingException and ServiceUnavailable of
// its common errors.
var faultErrors = awsapi.FaultErrors{
	awsapi.FaultThrottling: awsapi.CommonThrottling,
	awsapi.FaultInternalError: {Status: http.StatusInternalServerError, Code: "InternalException",
		Message: "This exception occurs due to unexpected causes."},
	awsapi.FaultUnavailable: awsapi.CommonUnavailable,
}

// fault is the error an injected fault answers the request with; nil runs
// the operation.
func (s *Service) fault(r *http.Request, operation string, body []byte) error {
	e := awsapi.InjectFault(s.faults, r, "events", operation, faultErrors, func() []string {
		fn, ok := authorizations[operation]
		if !ok {
			return nil
		}
		var in authInput
		awsapi.DecodeLenient(body, &in)
		return awsapi.Resources(fn(s, &in))
	})
	if e == nil {
		return nil
	}
	return e
}
