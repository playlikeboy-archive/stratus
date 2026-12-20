package sfn

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetFaultInjector lets tests make Step Functions fail: every operation asks f
// first, after IAM has authorized it. It must be called before the service
// serves requests.
func (s *Service) SetFaultInjector(f awsapi.FaultInjector) { s.faults = f }

// faultErrors are the errors Step Functions answers injected faults with:
// the common errors of its API reference.
var faultErrors = awsapi.FaultErrors{
	awsapi.FaultThrottling:    awsapi.CommonThrottling,
	awsapi.FaultInternalError: awsapi.CommonInternalFailure,
	awsapi.FaultUnavailable:   awsapi.CommonUnavailable,
}

// fault is the error an injected fault answers the request with; nil runs
// the operation.
func (s *Service) fault(r *http.Request, operation string, body []byte) error {
	e := awsapi.InjectFault(s.faults, r, "states", operation, faultErrors, func() []string {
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
