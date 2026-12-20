package sts

import (
	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/awsquery"
)

// SetFaultInjector lets tests make STS fail: every operation asks f
// first, after IAM has authorized it. It must be called before the service
// serves requests.
func (s *Service) SetFaultInjector(f awsapi.FaultInjector) { s.faults = f }

// faultErrors are the errors STS answers injected faults with: the common
// errors of its API reference.
var faultErrors = awsapi.FaultErrors{
	awsapi.FaultThrottling:    awsapi.CommonThrottling,
	awsapi.FaultInternalError: awsapi.CommonInternalFailure,
	awsapi.FaultUnavailable:   awsapi.CommonUnavailable,
}

// fault is the error an injected fault answers the request with; nil runs
// the operation.
func (s *Service) fault(q *awsquery.Request) error {
	e := awsapi.InjectFault(s.faults, q.HTTP, "sts", q.Action, faultErrors, func() []string {
		fn, ok := authorizations[q.Action]
		if !ok {
			return nil
		}
		return awsapi.Resources(fn(s, q))
	})
	if e == nil {
		return nil
	}
	return e
}
