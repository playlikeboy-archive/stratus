package sns

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetFaultInjector lets tests make SNS fail: every operation asks f
// first, after IAM has authorized it. It must be called before the service
// serves requests.
func (s *Service) SetFaultInjector(f awsapi.FaultInjector) { s.faults = f }

// faultErrors are the errors SNS answers injected faults with: its
// InternalError, and the ThrottlingException and ServiceUnavailable of its
// common errors.
var faultErrors = awsapi.FaultErrors{
	awsapi.FaultThrottling: awsapi.CommonThrottling,
	awsapi.FaultInternalError: {Status: http.StatusInternalServerError, Code: "InternalErrorException", QueryCode: "InternalError",
		Message: "Indicates an internal service error."},
	awsapi.FaultUnavailable: awsapi.CommonUnavailable,
}

// fault is the error an injected fault answers the request with; nil runs
// the operation.
func (s *Service) fault(r *http.Request, operation string, p params) error {
	e := awsapi.InjectFault(s.faults, r, "sns", operation, faultErrors, func() []string {
		fn, ok := authorizations[operation]
		if !ok {
			return nil
		}
		return awsapi.Resources(fn(s, p))
	})
	if e == nil {
		return nil
	}
	return e
}
