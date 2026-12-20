package lambda

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetFaultInjector lets tests make Lambda fail: every operation asks f
// first, after IAM has authorized it. It must be called before the service
// serves requests.
func (s *Service) SetFaultInjector(f awsapi.FaultInjector) { s.faults = f }

// faultErrors are the errors Lambda answers injected faults with: its
// TooManyRequestsException and ServiceException, and the
// ServiceUnavailable of its common errors.
var faultErrors = awsapi.FaultErrors{
	awsapi.FaultThrottling: {Status: http.StatusTooManyRequests, Code: "TooManyRequestsException",
		Message: "The request throughput limit was exceeded."},
	awsapi.FaultInternalError: {Status: http.StatusInternalServerError, Code: "ServiceException",
		Message: "The AWS Lambda service encountered an internal error."},
	awsapi.FaultUnavailable: awsapi.CommonUnavailable,
}

// fault is the error an injected fault answers the request with; nil runs
// the operation. function is the function the path names, id the event
// source mapping or the ARN it names instead.
func (s *Service) fault(q request, operation, function, id string) error {
	e := awsapi.InjectFault(s.faults, q.r, "lambda", operation, faultErrors, func() []string {
		if function != "" {
			return []string{s.functionAccess("", function, q.query.Get("Qualifier")).Resource}
		}
		if id != "" {
			return []string{id}
		}
		return nil
	})
	if e == nil {
		return nil
	}
	return e
}
