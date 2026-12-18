package secretsmanager

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// Every Secrets Manager error is an HTTP 400 whose "__type" is the bare shape name.

func apiError(code, message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusBadRequest, Code: code, Message: message}
}

func errNotFound(message string) *awsapi.Error {
	return apiError("ResourceNotFoundException", message)
}

func errSecretNotFound() *awsapi.Error {
	return errNotFound("Secrets Manager can't find the specified secret.")
}

func errExists(message string) *awsapi.Error { return apiError("ResourceExistsException", message) }

func errInvalidRequest(message string) *awsapi.Error {
	return apiError("InvalidRequestException", message)
}

func errInvalidParameter(message string) *awsapi.Error {
	return apiError("InvalidParameterException", message)
}

func errInvalidToken() *awsapi.Error {
	return apiError("InvalidNextTokenException", "You provided an invalid value for NextToken.")
}

func errLimit(message string) *awsapi.Error { return apiError("LimitExceededException", message) }

func errMalformedPolicy(message string) *awsapi.Error {
	return apiError("MalformedPolicyDocumentException", message)
}

func errValidation(message string) *awsapi.Error { return apiError("ValidationException", message) }

// errConstraint is the ValidationException the real service sends for a
// parameter outside its documented range.
func errConstraint(field, constraint string) *awsapi.Error {
	return errValidation("1 validation error detected: Value at '" + field + "' failed to satisfy constraint: " + constraint)
}

func errMarkedForDeletion() *awsapi.Error {
	return errInvalidRequest("You can't perform this operation on the secret because it was marked for deletion.")
}

// errUnsupported names the operation, so a client knows it is the emulator and
// not its own request that is wrong.
func errUnsupported(operation string) *awsapi.Error {
	return apiError("UnsupportedOperation", "stratus does not implement the Secrets Manager operation "+operation+".")
}
