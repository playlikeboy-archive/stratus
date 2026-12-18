package iam

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

func errNoSuchEntity(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusNotFound, Code: "NoSuchEntity", Message: message}
}

func errAlreadyExists(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusConflict, Code: "EntityAlreadyExists", Message: message}
}

func errDeleteConflict(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusConflict, Code: "DeleteConflict", Message: message}
}

func errLimitExceeded(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusConflict, Code: "LimitExceeded", Message: message}
}

func errMalformedPolicy(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusBadRequest, Code: "MalformedPolicyDocument", Message: message}
}

func errInvalidInput(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusBadRequest, Code: "InvalidInput", Message: message}
}

func errValidation(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusBadRequest, Code: "ValidationError", Message: message}
}

func errMissing(name string) *awsapi.Error {
	return errValidation("1 validation error detected: Value null at '" + lowerFirst(name) + "' failed to satisfy constraint: Member must not be null")
}

func errAWSManaged(arn string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusForbidden, Code: "AccessDenied",
		Message: "The policy " + arn + " is managed by AWS and cannot be changed."}
}

func lowerFirst(s string) string {
	if s == "" {
		return s
	}
	b := []byte(s)
	if b[0] >= 'A' && b[0] <= 'Z' {
		b[0] += 'a' - 'A'
	}
	return string(b)
}
