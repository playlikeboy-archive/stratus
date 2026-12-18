package sns

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// Every SNS error carries its shape name in Code, which is what Step
// Functions reports ("SNS.NotFoundException"), and in QueryCode the code the
// query protocol sends, which is what the SDKs map to their typed errors.

func apiError(status int, shape, code, message string) *awsapi.Error {
	return &awsapi.Error{Status: status, Code: shape, QueryCode: code, Message: message}
}

func errInvalidParameter(message string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "InvalidParameterException", "InvalidParameter", "Invalid parameter: "+message)
}

func errInvalidParameterValue(message string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "InvalidParameterValueException", "ParameterValueInvalid", message)
}

func errNotFound(message string) *awsapi.Error {
	return apiError(http.StatusNotFound, "NotFoundException", "NotFound", message)
}

func errTopicNotFound() *awsapi.Error { return errNotFound("Topic does not exist") }

func errSubscriptionNotFound() *awsapi.Error { return errNotFound("Subscription does not exist") }

func errResourceNotFound() *awsapi.Error {
	return apiError(http.StatusNotFound, "ResourceNotFoundException", "ResourceNotFound", "Resource does not exist")
}

func errTagLimitExceeded() *awsapi.Error {
	return apiError(http.StatusBadRequest, "TagLimitExceededException", "TagLimitExceeded",
		"Could not complete request: tag quota of per resource exceeded")
}

func errAuthorization(message string) *awsapi.Error {
	return apiError(http.StatusForbidden, "AuthorizationErrorException", "AuthorizationError", message)
}

func errInvalidAction(action string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "InvalidAction", "InvalidAction",
		"stratus does not implement the SNS operation "+action+".")
}

func batchError(shape, code, message string) *awsapi.Error {
	return apiError(http.StatusBadRequest, shape, code, message)
}

func errEmptyBatch() *awsapi.Error {
	return batchError("EmptyBatchRequestException", "EmptyBatchRequest", "The batch request doesn't contain any entries.")
}

func errTooManyEntries() *awsapi.Error {
	return batchError("TooManyEntriesInBatchRequestException", "TooManyEntriesInBatchRequest",
		"The batch request contains more entries than permissible.")
}

func errBatchIDsNotDistinct() *awsapi.Error {
	return batchError("BatchEntryIdsNotDistinctException", "BatchEntryIdsNotDistinct",
		"Two or more batch entries in the request have the same Id.")
}

func errInvalidBatchEntryID() *awsapi.Error {
	return batchError("InvalidBatchEntryIdException", "InvalidBatchEntryId",
		"A batch entry id can only contain alphanumeric characters, hyphens and underscores. It can be at most 80 letters long.")
}

func errBatchTooLong() *awsapi.Error {
	return batchError("BatchRequestTooLongException", "BatchRequestTooLong",
		"The length of all the messages put together is more than the limit.")
}
