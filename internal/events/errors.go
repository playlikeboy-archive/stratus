package events

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// Every EventBridge error is sent with its bare shape name in "__type".

func apiError(status int, code, message string) *awsapi.Error {
	return &awsapi.Error{Status: status, Code: code, Message: message}
}

func errValidation(message string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "ValidationException", message)
}

func errNotFound(message string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "ResourceNotFoundException", message)
}

func errAlreadyExists(message string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "ResourceAlreadyExistsException", message)
}

func errLimitExceeded(message string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "LimitExceededException", message)
}

func errInvalidPattern(reason string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "InvalidEventPatternException", "Event pattern is not valid. Reason: "+reason)
}

func errPolicyLength() *awsapi.Error {
	return apiError(http.StatusBadRequest, "PolicyLengthExceededException", "The policy is too long.")
}

// errUnsupported names the operation, so a client knows it is the emulator
// and not its own request that is wrong.
func errUnsupported(operation string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "UnsupportedOperation",
		"stratus does not emulate the EventBridge operation "+operation+".")
}

func errSerialization(message string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "SerializationException", message)
}
