package scheduler

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetFaultInjector lets tests make EventBridge Scheduler fail: every operation asks f
// first, after IAM has authorized it. It must be called before the service
// serves requests.
func (s *Service) SetFaultInjector(f awsapi.FaultInjector) { s.faults = f }

// faultErrors are the errors EventBridge Scheduler answers injected faults
// with: its ThrottlingException and InternalServerException, and the
// ServiceUnavailable of its common errors.
var faultErrors = awsapi.FaultErrors{
	awsapi.FaultThrottling: {Status: http.StatusTooManyRequests, Code: "ThrottlingException",
		Message: "The request was denied due to request throttling."},
	awsapi.FaultInternalError: {Status: http.StatusInternalServerError, Code: "InternalServerException",
		Message: "Unexpected error encountered while processing the request."},
	awsapi.FaultUnavailable: awsapi.CommonUnavailable,
}

// fault is the error an injected fault answers the request with; nil runs
// the operation.
func (s *Service) fault(r *http.Request, operation, name string, body []byte) error {
	e := awsapi.InjectFault(s.faults, r, "scheduler", operation, faultErrors, func() []string {
		fn, ok := authorizations[operation]
		if !ok {
			return nil
		}
		in := authInput{name: name, query: r.URL.Query()}
		awsapi.DecodeLenient(body, &in)
		return awsapi.Resources(fn(s, &in))
	})
	if e == nil {
		return nil
	}
	return e
}
