package lambda

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// rieInvocationsPath is where the Runtime Interface Emulator takes
// invocations; the function name in it is always "function".
const rieInvocationsPath = "/2015-03-31/functions/function/invocations"

// callEndpoint invokes a function backed by an HTTP endpoint that speaks the
// Runtime Interface Emulator protocol, and maps its answer: a function
// error, a timeout and an endpoint that cannot be reached all come back as
// a function error.
func (s *Service) callEndpoint(ctx context.Context, t target, id string, payload []byte, clientContext string) runOutput {
	timeout := time.Duration(t.settings.Timeout) * time.Second
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.endpoint+rieInvocationsPath, bytes.NewReader(payload))
	if err != nil {
		return functionError("Stratus.EndpointUnreachable", "the endpoint "+t.endpoint+" of the function "+t.name+" is not a valid URL: "+err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Amz-Request-Id", id)
	if clientContext != "" {
		req.Header.Set("X-Amz-Client-Context", clientContext)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return timedOut(id, t)
		}
		return functionError("Stratus.EndpointUnreachable", fmt.Sprintf(
			"stratus could not reach the endpoint %s of the function %s: %v", t.endpoint, t.name, err))
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPayload+1))
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return timedOut(id, t)
		}
		return functionError("Stratus.EndpointUnreachable", fmt.Sprintf(
			"reading the answer of the endpoint %s of the function %s failed: %v", t.endpoint, t.name, err))
	}
	if len(body) > maxPayload {
		return functionError("Function.ResponseSizeTooLarge", "Response payload size exceeded maximum allowed payload size (6291556 bytes).")
	}
	if resp.StatusCode != http.StatusOK {
		return functionError("Stratus.EndpointError", fmt.Sprintf(
			"the endpoint %s of the function %s answered with status %d: %s", t.endpoint, t.name, resp.StatusCode, truncate(string(body), 512)))
	}
	if resp.Header.Get("X-Amz-Function-Error") != "" {
		return runOutput{payload: body, failed: true}
	}
	if strings.HasPrefix(string(body), "Task timed out after") {
		return timedOut(id, t)
	}
	return runOutput{payload: body, failed: isErrorDocument(body)}
}

// isErrorDocument tells whether a payload is the error document a runtime
// sends for a function error: a JSON object with errorType and
// errorMessage, and nothing but the fields such a document has. The Runtime
// Interface Emulator answers a function error with this document and status
// 200, without the X-Amz-Function-Error header Lambda sends.
func isErrorDocument(body []byte) bool {
	var doc map[string]json.RawMessage
	if json.Unmarshal(body, &doc) != nil {
		return false
	}
	if _, ok := doc["errorMessage"]; !ok {
		return false
	}
	if _, ok := doc["errorType"]; !ok {
		return false
	}
	for k := range doc {
		switch k {
		case "errorMessage", "errorType", "stackTrace", "requestId", "cause":
		default:
			return false
		}
	}
	return true
}

func timedOut(id string, t target) runOutput {
	return functionError("Sandbox.Timedout", fmt.Sprintf("RequestId: %s Error: Task timed out after %d.00 seconds", id, t.settings.Timeout))
}
