package kinesis

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetFaultInjector lets tests make Kinesis fail: every operation asks f
// first, after IAM has authorized it. It must be called before the service
// serves requests.
func (s *Service) SetFaultInjector(f awsapi.FaultInjector) { s.faults = f }

// faultErrors are the errors Kinesis answers injected faults with. The
// operations that read and write records are throttled with
// ProvisionedThroughputExceededException, the others with
// LimitExceededException.
func faultErrors(operation string) awsapi.FaultErrors {
	throttling := awsapi.Error{Status: http.StatusBadRequest, Code: "LimitExceededException",
		Message: "The requested resource exceeds the maximum number allowed, or the number of concurrent stream " +
			"requests exceeds the maximum number allowed."}
	switch operation {
	case "PutRecord", "PutRecords", "GetRecords", "GetShardIterator", "SubscribeToShard":
		throttling = awsapi.Error{Status: http.StatusBadRequest, Code: "ProvisionedThroughputExceededException",
			Message: "The request rate for the stream is too high, or the requested data is too large for the " +
				"available throughput. Reduce the frequency or size of your requests."}
	}
	return awsapi.FaultErrors{
		awsapi.FaultThrottling: throttling,
		awsapi.FaultInternalError: {Status: http.StatusInternalServerError, Code: "InternalFailureException",
			Message: "The processing of the request failed because of an unknown error, exception, or failure."},
		awsapi.FaultUnavailable: awsapi.CommonUnavailable,
	}
}

// fault is the error an injected fault answers the request with; nil runs
// the operation.
func (s *Service) fault(r *http.Request, operation string, body []byte) error {
	e := awsapi.InjectFault(s.faults, r, "kinesis", operation, faultErrors(operation), func() []string {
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
