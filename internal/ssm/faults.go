package ssm

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetFaultInjector lets tests make Systems Manager fail: every operation asks f
// first, after IAM has authorized it. It must be called before the service
// serves requests.
func (s *Service) SetFaultInjector(f awsapi.FaultInjector) { s.faults = f }

// faultErrors are the errors Systems Manager answers injected faults with:
// its InternalServerError, and the ThrottlingException and
// ServiceUnavailable of its common errors.
var faultErrors = awsapi.FaultErrors{
	awsapi.FaultThrottling: awsapi.CommonThrottling,
	awsapi.FaultInternalError: {Status: http.StatusInternalServerError, Code: "InternalServerError",
		Message: "An error occurred on the server side."},
	awsapi.FaultUnavailable: awsapi.CommonUnavailable,
}

// fault is the error an injected fault answers the request with; nil runs
// the operation.
func (s *Service) fault(r *http.Request, operation string, body []byte) error {
	e := awsapi.InjectFault(s.faults, r, "ssm", operation, faultErrors, func() []string {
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
