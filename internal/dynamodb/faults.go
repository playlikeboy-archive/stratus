package dynamodb

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetFaultInjector lets tests make DynamoDB and DynamoDB Streams fail: every
// operation asks f first, after IAM has authorized it. It must be called
// before the service serves requests.
func (s *Service) SetFaultInjector(f awsapi.FaultInjector) { s.faults = f }

// provisionedThroughputExceeded is the message of DynamoDB's
// ProvisionedThroughputExceededException, as its developer guide has it.
const provisionedThroughputExceeded = "You exceeded your maximum allowed provisioned throughput for a table or for " +
	"one or more global secondary indexes. To view performance metrics for provisioned throughput vs. consumed " +
	"throughput, open the Amazon CloudWatch console."

// itemOperations are the operations that read and write items: the ones a
// table's throughput limits.
var itemOperations = map[string]bool{
	"PutItem": true, "GetItem": true, "UpdateItem": true, "DeleteItem": true, "Query": true, "Scan": true,
	"BatchGetItem": true, "BatchWriteItem": true, "TransactGetItems": true, "TransactWriteItems": true,
}

// faultErrors are the errors DynamoDB answers injected faults with. The
// operations on items are throttled with
// ProvisionedThroughputExceededException, the others, which manage tables,
// and those of DynamoDB Streams with ThrottlingException.
func faultErrors(operation string, streams bool) awsapi.FaultErrors {
	throttling := awsapi.Error{Status: http.StatusBadRequest, Code: "ThrottlingException",
		Message: "Rate of requests exceeds the allowed throughput."}
	if !streams && itemOperations[operation] {
		throttling = awsapi.Error{Status: http.StatusBadRequest, Code: "ProvisionedThroughputExceededException",
			Message: provisionedThroughputExceeded}
	}
	return awsapi.FaultErrors{
		awsapi.FaultThrottling: throttling,
		awsapi.FaultInternalError: {Status: http.StatusInternalServerError, Code: "InternalServerError",
			Message: "DynamoDB could not process your request."},
		awsapi.FaultUnavailable: {Status: http.StatusServiceUnavailable, Code: "ServiceUnavailable",
			Message: "DynamoDB is currently unavailable. (This should be a temporary state.)"},
	}
}

// fault is the error an injected fault answers the request with; nil runs
// the operation. table is the operation's authorizations: DynamoDB's or
// DynamoDB Streams'.
func (s *Service) fault(r *http.Request, service string, table map[string]authorization, operation string, body []byte) error {
	streams := service != "dynamodb"
	e := awsapi.InjectFault(s.faults, r, service, operation, faultErrors(operation, streams), func() []string {
		fn, ok := table[operation]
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
	return &apiError{status: e.Status, namespace: namespace, code: e.Code, message: e.Message}
}
