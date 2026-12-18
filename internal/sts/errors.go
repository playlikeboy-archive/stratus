package sts

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

func errValidation(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusBadRequest, Code: "ValidationError", Message: message}
}

func errMissing(name string) *awsapi.Error {
	return errValidation("1 validation error detected: Value null at '" + lowerFirst(name) +
		"' failed to satisfy constraint: Member must not be null")
}

func errExpiredToken() *awsapi.Error {
	return &awsapi.Error{Status: http.StatusBadRequest, Code: "ExpiredTokenException",
		Message: "The security token included in the request is expired"}
}

func errInvalidClientTokenID() *awsapi.Error {
	return &awsapi.Error{Status: http.StatusForbidden, Code: "InvalidClientTokenId",
		Message: "The security token included in the request is invalid."}
}

func errAccessDenied(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusForbidden, Code: "AccessDenied", Message: message}
}

func errMalformedPolicy(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusBadRequest, Code: "MalformedPolicyDocument", Message: message}
}

func errPackedPolicyTooLarge() *awsapi.Error {
	return &awsapi.Error{Status: http.StatusBadRequest, Code: "PackedPolicyTooLarge",
		Message: "Packed policy consumes more than 100 percent of the allotted size."}
}

func errInvalidIdentityToken(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusBadRequest, Code: "InvalidIdentityToken", Message: message}
}

func lowerFirst(s string) string {
	if s == "" || s[0] < 'A' || s[0] > 'Z' {
		return s
	}
	return string(s[0]+'a'-'A') + s[1:]
}
