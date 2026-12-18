package ssm

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// Every Systems Manager error is an HTTP 400 whose "__type" is the bare shape name.

func apiError(code, message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusBadRequest, Code: code, Message: message}
}

func errValidation(message string) *awsapi.Error { return apiError("ValidationException", message) }

// errConstraint is the ValidationException the real service sends for a
// parameter outside its documented range.
func errConstraint(field, constraint string) *awsapi.Error {
	return errValidation("1 validation error detected: Value at '" + field + "' failed to satisfy constraint: " + constraint)
}

func errParameterNotFound(name string) *awsapi.Error {
	return apiError("ParameterNotFound", "Parameter "+name+" not found.")
}

func errVersionNotFound(message string) *awsapi.Error {
	return apiError("ParameterVersionNotFound", message)
}

func errInvalidResourceID() *awsapi.Error {
	return apiError("InvalidResourceId", "The resource ID is not valid. Verify the ID and try again.")
}

func errInvalidToken() *awsapi.Error {
	return apiError("InvalidNextToken", "The specified token is not valid.")
}

// errUnsupported names the operation, so a client knows it is the emulator and
// not its own request that is wrong.
func errUnsupported(operation string) *awsapi.Error {
	return apiError("UnsupportedOperation", "stratus does not implement the Systems Manager operation "+operation+".")
}
