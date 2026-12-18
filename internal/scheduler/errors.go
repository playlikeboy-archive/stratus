package scheduler

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

func errValidation(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusBadRequest, Code: "ValidationException", Message: message}
}

func errNotFound(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusNotFound, Code: "ResourceNotFoundException", Message: message}
}

func errConflict(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusConflict, Code: "ConflictException", Message: message}
}
