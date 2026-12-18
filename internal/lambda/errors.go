package lambda

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// Lambda speaks REST-JSON: an error is its shape name in the
// X-Amzn-ErrorType header and a body with Type and message, which the SDKs
// map to their typed errors.

func apiError(status int, code, message string) *awsapi.Error {
	return &awsapi.Error{Status: status, Code: code, Message: message}
}

func errInvalidParameter(message string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "InvalidParameterValueException", message)
}

func errInvalidRequestContent(message string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "InvalidRequestContentException", message)
}

func errNotFound(message string) *awsapi.Error {
	return apiError(http.StatusNotFound, "ResourceNotFoundException", message)
}

func errFunctionNotFound(arn string) *awsapi.Error {
	return errNotFound("Function not found: " + arn)
}

func errConflict(message string) *awsapi.Error {
	return apiError(http.StatusConflict, "ResourceConflictException", message)
}

func errPreconditionFailed() *awsapi.Error {
	return apiError(http.StatusPreconditionFailed, "PreconditionFailedException",
		"The Revision Id provided does not match the latest Revision Id. Call the GetFunction/GetAlias API to retrieve the latest Revision Id")
}

func errTooManyRequests(reason string) *awsapi.Error {
	return apiError(http.StatusTooManyRequests, "TooManyRequestsException", "Rate Exceeded. Reason: "+reason)
}

func errRequestTooLarge(message string) *awsapi.Error {
	return apiError(http.StatusRequestEntityTooLarge, "RequestTooLargeException", message)
}

// errInvalidRuntime is the answer to an invocation of a function stratus
// cannot run. Lambda sends this error with status 502; stratus sends 400 so
// that an SDK does not retry what cannot succeed.
func errInvalidRuntime(message string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "InvalidRuntimeException", message)
}

func errService(message string) *awsapi.Error {
	return apiError(http.StatusInternalServerError, "ServiceException", message)
}

func errUnknownOperation(method, path string) *awsapi.Error {
	return apiError(http.StatusNotFound, "UnknownOperationException",
		"stratus does not implement the Lambda operation "+method+" "+path+".")
}

// writeError writes err in the REST-JSON form; an error that is not an
// *awsapi.Error is a ServiceException.
func writeError(w http.ResponseWriter, err error) {
	var e *awsapi.Error
	if !errors.As(err, &e) {
		e = errService(err.Error())
	}
	kind := "User"
	if e.Status >= http.StatusInternalServerError {
		kind = "Service"
	}
	w.Header().Set("X-Amzn-ErrorType", e.Code)
	body, _ := json.Marshal(map[string]string{"Type": kind, "message": e.Message}) // plain maps always marshal
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(e.Status)
	_, _ = w.Write(body)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	if v == nil {
		w.WriteHeader(status)
		return
	}
	awsapi.WriteJSON(w, "application/json", status, v)
}
