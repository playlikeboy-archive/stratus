package secretsmanager

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetFaultInjector lets tests make Secrets Manager fail: every operation asks f
// first, after IAM has authorized it. It must be called before the service
// serves requests.
func (s *Service) SetFaultInjector(f awsapi.FaultInjector) { s.faults = f }

// faultErrors are the errors Secrets Manager answers injected faults with:
// its InternalServiceError, and the ThrottlingException and
// ServiceUnavailable of its common errors.
var faultErrors = awsapi.FaultErrors{
	awsapi.FaultThrottling: {Status: http.StatusBadRequest, Code: "ThrottlingException",
		Message: "The request was denied due to request throttling."},
	awsapi.FaultInternalError: {Status: http.StatusInternalServerError, Code: "InternalServiceError",
		Message: "An error occurred on the server side."},
	awsapi.FaultUnavailable: {Status: http.StatusServiceUnavailable, Code: "ServiceUnavailable",
		Message: "The request has failed due to a temporary failure of the server."},
}

// fault is the error an injected fault answers the request with; nil runs
// the operation.
func (s *Service) fault(r *http.Request, operation string, body []byte) error {
	e := awsapi.InjectFault(s.faults, r, "secretsmanager", operation, faultErrors, func() []string {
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
