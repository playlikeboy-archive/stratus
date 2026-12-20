package lambda

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// target is what an invocation runs, taken under the lock and used without
// it.
type target struct {
	name       string
	invokedARN string // the ARN it was invoked by, qualified when it was
	qualifier  string // as invoked: "", $LATEST, a version or an alias
	version    string // the version that runs
	settings   settings
	code       code
	revision   string
	endpoint   string
	reserved   *int

	retries   int
	maxAge    time.Duration
	onSuccess string
	onFailure string
	dlq       string
}

// resolveTarget finds what an invocation of ref runs. An alias with a
// routing configuration picks one of its two versions by their weights.
func (s *Service) resolveTarget(ref, qualifierParam string) (target, error) {
	name, qualifier, err := s.resolveRef(ref, qualifierParam)
	if err != nil {
		return target{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.functionLocked(name)
	if err != nil {
		return target{}, err
	}
	v, a, err := f.versionLocked(qualifier)
	if err != nil {
		return target{}, err
	}
	if a != nil {
		for n, w := range a.Weights {
			if rand.Float64() < w { //nolint:gosec // routing weights need no secure randomness
				if wv, _, err := f.versionLocked(n); err == nil {
					v = wv
				}
			}
		}
	}
	t := target{
		name: f.name, invokedARN: f.arn, qualifier: qualifier, version: v.Number,
		settings: v.Settings, code: v.Code, revision: v.RevisionID, endpoint: f.endpoint(), reserved: f.reserved,
	}
	if qualifier != "" {
		t.invokedARN += ":" + qualifier
	}
	t.retries, t.maxAge, t.onSuccess, t.onFailure, t.dlq = f.asyncSettingsLocked(qualifier, v)
	return t, nil
}

// Result is the outcome of a synchronous invocation.
type Result struct {
	// StatusCode is 200 for a synchronous invocation, 202 for an
	// asynchronous one and 204 for a dry run.
	StatusCode int
	// Payload is what the function returned, or its error document when
	// FunctionError is set.
	Payload []byte
	// FunctionError is "Unhandled" when the function failed: it returned
	// an error, crashed or timed out.
	FunctionError string
	// ExecutedVersion is the version that ran.
	ExecutedVersion string
	// LogResult is the base64-encoded tail of the function's output, when
	// it was asked for.
	LogResult string
	// RequestID is the invocation's request id.
	RequestID string
}

// runOutput is what running a function once produced.
type runOutput struct {
	payload []byte
	failed  bool
	logs    []byte
}

func functionError(errType, message string) runOutput {
	body, _ := json.Marshal(map[string]string{"errorType": errType, "errorMessage": message}) // plain maps always marshal
	return runOutput{payload: body, failed: true}
}

// invokeTarget runs the target once, synchronously.
func (s *Service) invokeTarget(ctx context.Context, t target, payload []byte, clientContext string, wantLog bool) (Result, error) {
	release, err := s.acquire(t)
	if err != nil {
		return Result{}, err
	}
	defer release()
	if len(bytes.TrimSpace(payload)) == 0 {
		payload = []byte("{}")
	}
	id := awsapi.NewID()
	started := time.Now()
	var out runOutput
	switch {
	case t.endpoint != "":
		out = s.callEndpoint(ctx, t, id, payload, clientContext)
	case isNative(t):
		out = s.callNative(ctx, t, id, payload, clientContext, wantLog)
	default:
		return Result{}, errInvalidRuntime(unsupportedMessage(t))
	}
	res := Result{StatusCode: 200, Payload: out.payload, ExecutedVersion: t.version, RequestID: id}
	if out.failed {
		res.FunctionError = "Unhandled"
	}
	if wantLog {
		res.LogResult = logTail(id, t, out.logs, time.Since(started))
	}
	return res, nil
}

func isNative(t target) bool {
	return t.settings.PackageType != "Image" && strings.HasPrefix(t.settings.Runtime, "provided")
}

func unsupportedMessage(t target) string {
	what := "runtime " + t.settings.Runtime
	if t.settings.PackageType == "Image" {
		what = "a container image"
	}
	return "stratus cannot run the function " + t.name + " (" + what + "): it ships no language runtimes. " +
		"Back the function with an HTTP endpoint that speaks the Lambda Runtime Interface Emulator protocol, " +
		"as every AWS base image does on port 8080 (the manifest's endpoint key, or the tag " + EndpointTag +
		"=http://host:8080), or deploy it with the runtime provided.al2 or provided.al2023 and a zip " +
		"holding an executable bootstrap, which stratus runs itself."
}

// acquire takes a place among the function's running invocations, which
// its reserved concurrency limits.
func (s *Service) acquire(t target) (func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.reserved != nil && s.inflight[t.name] >= *t.reserved {
		return nil, errTooManyRequests("ReservedFunctionConcurrentInvocationLimitExceeded")
	}
	s.inflight[t.name]++
	inflight := s.inflight
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		inflight[t.name]--
		if inflight[t.name] <= 0 {
			delete(inflight, t.name)
		}
	}, nil
}

// logTail is the X-Amz-Log-Result of an invocation: its last 4 KB of output
// between the lines Lambda writes, base64-encoded.
func logTail(id string, t target, output []byte, took time.Duration) string {
	var b bytes.Buffer
	fmt.Fprintf(&b, "START RequestId: %s Version: %s\n", id, t.version)
	b.Write(output)
	if len(output) > 0 && output[len(output)-1] != '\n' {
		b.WriteByte('\n')
	}
	ms := float64(took.Microseconds()) / 1000
	fmt.Fprintf(&b, "END RequestId: %s\nREPORT RequestId: %s\tDuration: %.2f ms\tBilled Duration: %d ms\tMemory Size: %d MB\tMax Memory Used: %d MB\t\n",
		id, id, ms, int64(ms)+1, t.settings.MemorySize, t.settings.MemorySize)
	data := b.Bytes()
	if len(data) > 4096 {
		data = data[len(data)-4096:]
	}
	return base64.StdEncoding.EncodeToString(data)
}

// InvokeOptions are the optional settings of an invocation through the Go
// API.
type InvokeOptions struct {
	Qualifier     string
	ClientContext string // base64-encoded, as X-Amz-Client-Context
	LogTail       bool
}

// Invoke invokes a function by its name or ARN, qualified or not. A
// synchronous invocation returns what the function returned, or its error
// with FunctionError set; an asynchronous one is queued and returns at once
// with status 202, and is retried and sent to its destinations as Lambda
// does.
func (s *Service) Invoke(function string, payload []byte, async bool) (Result, error) {
	return s.InvokeContext(context.Background(), function, payload, async, InvokeOptions{})
}

// maxClientContext is the size Invoke documents for ClientContext: "up to
// 3,583 bytes of base64-encoded data".
const maxClientContext = 3583

// decodeClientContext decodes Invoke's ClientContext, which is base64, into
// what the Runtime API hands to a runtime in Lambda-Runtime-Client-Context.
// Invoke documents no more than the encoding and the size, so what the data
// holds is left to the function: a JSON document is put on one line, as a
// header needs, and anything else is passed as it is.
func decodeClientContext(encoded string) (string, error) {
	if len(encoded) > maxClientContext {
		return "", errInvalidRequestContent("The X-Amz-Client-Context header is invalid: it is longer than " +
			strconv.Itoa(maxClientContext) + " bytes.")
	}
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		raw, err = base64.RawStdEncoding.DecodeString(encoded)
	}
	if err != nil {
		return "", errInvalidRequestContent("The X-Amz-Client-Context header is invalid: it is not base64-encoded.")
	}
	var compact bytes.Buffer
	if json.Compact(&compact, raw) == nil {
		return compact.String(), nil
	}
	return strings.Join(strings.Fields(string(raw)), " "), nil
}

// InvokeContext is Invoke with a context, which ends a synchronous
// invocation's wait, and options.
func (s *Service) InvokeContext(ctx context.Context, function string, payload []byte, async bool, opts InvokeOptions) (Result, error) {
	if async {
		if len(payload) > maxAsyncPayload {
			return Result{}, errRequestTooLarge("Request must be smaller than 1048576 bytes for the InvokeAsync operation")
		}
		id, err := s.invokeAsync(function, opts.Qualifier, payload)
		if err != nil {
			return Result{}, err
		}
		return Result{StatusCode: 202, RequestID: id}, nil
	}
	if len(payload) > maxPayload {
		return Result{}, errRequestTooLarge("Request must be smaller than 6291456 bytes for the Invoke operation")
	}
	if opts.ClientContext != "" {
		if _, err := decodeClientContext(opts.ClientContext); err != nil {
			return Result{}, err
		}
	}
	t, err := s.resolveTarget(function, opts.Qualifier)
	if err != nil {
		return Result{}, err
	}
	return s.invokeTarget(ctx, t, payload, opts.ClientContext, opts.LogTail)
}

// FunctionExists reports whether a function, or the version or alias a
// qualified name or ARN names, exists.
func (s *Service) FunctionExists(function string) bool {
	name, qualifier, err := s.parseFunctionRef(function)
	if err != nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, ok := s.functions[name]
	if !ok {
		return false
	}
	_, _, err = f.versionLocked(qualifier)
	return err == nil
}

// FunctionARN is the unqualified ARN of the function of this name.
func (s *Service) FunctionARN(name string) string { return s.functionARN(name) }

// invokeAsync queues an asynchronous invocation and returns its request id.
func (s *Service) invokeAsync(ref, qualifierParam string, payload []byte) (string, error) {
	t, err := s.resolveTarget(ref, qualifierParam)
	if err != nil {
		return "", err
	}
	if len(bytes.TrimSpace(payload)) == 0 {
		payload = []byte("{}")
	}
	id := awsapi.NewID()
	queued := s.now()
	payload = bytes.Clone(payload)
	s.goWork(func(ctx context.Context) { s.runAsync(ctx, t, payload, id, queued) })
	return id, nil
}

// runAsync runs an asynchronous invocation with its retries, then sends its
// outcome to its destinations.
func (s *Service) runAsync(ctx context.Context, t target, payload []byte, id string, queued time.Time) {
	attempts := 0
	for {
		current, err := s.resolveTarget(t.invokedARN, "")
		if err != nil {
			return // the function, version or alias is gone
		}
		res, err := s.invokeTarget(ctx, current, payload, "", false)
		var apiErr *awsapi.Error
		if errors.As(err, &apiErr) && apiErr.Code == "TooManyRequestsException" {
			if s.now().Sub(queued) > current.maxAge || !sleep(ctx, time.Second) {
				s.asyncFailed(current, payload, id, attempts, Result{StatusCode: 429}, "EventAgeExceeded", apiErr.Message)
				return
			}
			continue
		}
		attempts++
		if err == nil && res.FunctionError == "" {
			s.asyncSucceeded(current, payload, id, attempts, res)
			return
		}
		message := ""
		if err != nil {
			message = err.Error()
			res = Result{StatusCode: 200, FunctionError: "Unhandled", ExecutedVersion: current.version,
				Payload: functionError("Runtime.Unavailable", message).payload}
		} else {
			message = errorMessageOf(res.Payload)
		}
		if attempts > current.retries {
			s.asyncFailed(current, payload, id, attempts, res, "RetriesExhausted", message)
			return
		}
		if s.now().Sub(queued) > current.maxAge {
			s.asyncFailed(current, payload, id, attempts, res, "EventAgeExceeded", message)
			return
		}
		delay := s.retryDelays[min(attempts-1, len(s.retryDelays)-1)]
		if !sleep(ctx, delay) {
			return
		}
	}
}

func errorMessageOf(payload []byte) string {
	var doc struct {
		ErrorMessage string `json:"errorMessage"`
	}
	if json.Unmarshal(payload, &doc) == nil && doc.ErrorMessage != "" {
		return doc.ErrorMessage
	}
	return string(payload)
}

// sleep waits d, or less when ctx ends first; it reports whether it waited.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// invocationRecord is what a destination of an asynchronous invocation
// receives.
func (s *Service) invocationRecord(t target, payload []byte, id string, attempts int, res Result, condition string) []byte {
	responseContext := map[string]any{"statusCode": res.StatusCode, "executedVersion": res.ExecutedVersion}
	if res.FunctionError != "" {
		responseContext["functionError"] = res.FunctionError
	}
	record := map[string]any{
		"version":   "1.0",
		"timestamp": s.now().UTC().Format("2006-01-02T15:04:05.000Z"),
		"requestContext": map[string]any{
			"requestId": id, "functionArn": qualifiedARN(t), "condition": condition, "approximateInvokeCount": attempts,
		},
		"requestPayload":  rawJSON(payload),
		"responseContext": responseContext,
	}
	if res.Payload != nil {
		record["responsePayload"] = rawJSON(res.Payload)
	}
	out, _ := json.Marshal(record) // plain values always marshal
	return out
}

func qualifiedARN(t target) string {
	if t.qualifier != "" {
		return t.invokedARN
	}
	return t.invokedARN + ":" + latest
}

// rawJSON is the payload as JSON when it is, else as a JSON string.
func rawJSON(payload []byte) any {
	if json.Valid(payload) {
		return json.RawMessage(payload)
	}
	return string(payload)
}

func (s *Service) asyncSucceeded(t target, payload []byte, id string, attempts int, res Result) {
	if t.onSuccess != "" {
		s.send(t.onSuccess, s.invocationRecord(t, payload, id, attempts, res, "Success"), nil)
	}
}

func (s *Service) asyncFailed(t target, payload []byte, id string, attempts int, res Result, condition, message string) {
	if t.onFailure != "" {
		s.send(t.onFailure, s.invocationRecord(t, payload, id, attempts, res, condition), nil)
	}
	if t.dlq != "" {
		code := "200"
		if res.StatusCode != 0 {
			code = fmt.Sprint(res.StatusCode)
		}
		s.send(t.dlq, payload, map[string]attribute{
			"RequestID":    {DataType: "String", Value: id},
			"ErrorCode":    {DataType: "Number", Value: code},
			"ErrorMessage": {DataType: "String", Value: truncate(message, 1024)},
		})
	}
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
