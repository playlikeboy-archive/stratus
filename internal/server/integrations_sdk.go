package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/sfn"
)

// Step Functions integrations with the emulator's own services, through
// their HTTP handlers, so that an integration validates and behaves as the
// API does.
//
// An AWS SDK integration, "arn:aws:states:::aws-sdk:<service>:<action>",
// needs no code per action: jsonSDK turns any action into a request of a
// JSON-protocol service, and s3SDK into a REST request of S3. A service
// added to the emulator registers its integrations in registerIntegrations.

// sdkService describes a JSON-protocol service to the AWS SDK bridge.
type sdkService struct {
	// name is the service in "aws-sdk:<name>:<action>", such as "dynamodb".
	name string
	// errorPrefix names the service in the errors a state sees, such as
	// "DynamoDb" for "DynamoDb.ConditionalCheckFailedException".
	errorPrefix string
	// camelCaseWire marks a service whose API names its fields in camelCase,
	// such as Step Functions: an AWS SDK integration answers in PascalCase.
	camelCaseWire bool
	handler       gateway.Service
}

// registerSDKIntegrations makes the AWS SDK integrations of the JSON-protocol
// services run against them.
func registerSDKIntegrations(machines *sfn.Service, services ...sdkService) {
	for _, svc := range services {
		machines.RegisterSDKIntegration(svc.name, jsonSDK(svc))
	}
}

// dynamoDBActions are the optimized DynamoDB integrations,
// "arn:aws:states:::dynamodb:<action>".
var dynamoDBActions = []string{"getItem", "putItem", "updateItem", "deleteItem"}

// registerDynamoDBIntegrations registers the optimized DynamoDB
// integrations. They take and return what the API does; their errors are
// named "DynamoDB.<Exception>", as Step Functions names them.
func registerDynamoDBIntegrations(machines *sfn.Service, tables gateway.Service) {
	call := jsonSDK(sdkService{errorPrefix: "DynamoDB", handler: tables})
	for _, action := range dynamoDBActions {
		machines.RegisterIntegration("arn:aws:states:::dynamodb:"+action,
			func(ctx context.Context, parameters json.RawMessage) (json.RawMessage, error) {
				return call(ctx, action, parameters)
			})
	}
}

// jsonSDK runs an AWS SDK integration's action as a request of a
// JSON-protocol service: the action, capitalised, is the operation, and the
// parameters are the request body.
func jsonSDK(svc sdkService) sfn.SDKAction {
	return func(ctx context.Context, action string, parameters json.RawMessage) (json.RawMessage, error) {
		status, body := sdkCall(ctx, svc.handler, upperFirst(action), parameters)
		if status != http.StatusOK {
			code, message := jsonErrorOf(body)
			return nil, sdkError(svc.errorPrefix, code, message)
		}
		if svc.camelCaseWire {
			return pascalCaseKeys(body), nil
		}
		return body, nil
	}
}

// sdkCall makes one in-process request of a JSON-protocol service.
func sdkCall(ctx context.Context, svc gateway.Service, operation string, body []byte) (int, []byte) {
	if len(bytes.TrimSpace(body)) == 0 {
		body = []byte("{}")
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost/", bytes.NewReader(body))
	if err != nil {
		return http.StatusInternalServerError, nil
	}
	r.Header.Set("X-Amz-Target", svc.TargetPrefix()+operation)
	r.Header.Set("Content-Type", "application/x-amz-json-1.0")
	w := newSDKRecorder()
	svc.ServeHTTP(w, r)
	return w.status, w.body.Bytes()
}

// jsonErrorOf reads the error shape of a JSON-protocol error response:
// "__type" may carry a namespace ("com.amazonaws.sqs#QueueDoesNotExist").
func jsonErrorOf(body []byte) (code, message string) {
	var e struct {
		Type     string `json:"__type"`
		Message  string `json:"message"`
		MessageU string `json:"Message"`
	}
	_ = json.Unmarshal(body, &e)
	code = e.Type
	if i := strings.LastIndexByte(code, '#'); i >= 0 {
		code = code[i+1:]
	}
	code, _, _ = strings.Cut(code, ":")
	if e.Message == "" {
		e.Message = e.MessageU
	}
	return code, e.Message
}

// sdkError names an error as Step Functions names the errors of an AWS SDK
// integration: the service, then the exception's class name, which ends in
// "Exception" ("DynamoDb.ConditionalCheckFailedException",
// "Sqs.QueueDoesNotExistException"). An error without a code is the
// service's generic exception, such as "S3.S3Exception".
func sdkError(prefix, code, message string) error {
	if code == "" {
		code = prefix
	}
	if !strings.HasSuffix(code, "Exception") {
		code += "Exception"
	}
	return &sfn.IntegrationError{Name: prefix + "." + code, Cause: message}
}

func upperFirst(s string) string {
	r, n := utf8.DecodeRuneInString(s)
	return string(unicode.ToUpper(r)) + s[n:]
}

// pascalCaseKeys capitalises every object key of a JSON document.
func pascalCaseKeys(body []byte) json.RawMessage {
	var v any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return body
	}
	out, err := json.Marshal(capitalise(v))
	if err != nil {
		return body
	}
	return out
}

func capitalise(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[upperFirst(k)] = capitalise(e)
		}
		return out
	case []any:
		for i, e := range x {
			x[i] = capitalise(e)
		}
		return x
	}
	return v
}

// sdkRecorder is the response of an in-process request.
type sdkRecorder struct {
	status      int
	wroteHeader bool
	header      http.Header
	body        bytes.Buffer
}

func newSDKRecorder() *sdkRecorder { return &sdkRecorder{status: http.StatusOK, header: http.Header{}} }

func (r *sdkRecorder) Header() http.Header { return r.header }

func (r *sdkRecorder) Write(b []byte) (int, error) {
	r.wroteHeader = true
	return r.body.Write(b)
}

func (r *sdkRecorder) WriteHeader(status int) {
	if !r.wroteHeader {
		r.status, r.wroteHeader = status, true
	}
}

// registerServiceIntegrations registers the Step Functions integrations of
// the services the emulator has: the optimized DynamoDB ones and the AWS SDK
// integrations of SQS, DynamoDB, Kinesis, Step Functions and S3. self is
// machines as the integrations call it.
func registerServiceIntegrations(machines *sfn.Service, queues, streams, tables, buckets, self gateway.Service) {
	registerDynamoDBIntegrations(machines, tables)
	registerSDKIntegrations(machines,
		sdkService{name: "sqs", errorPrefix: "Sqs", handler: queues},
		sdkService{name: "dynamodb", errorPrefix: "DynamoDb", handler: tables},
		sdkService{name: "kinesis", errorPrefix: "Kinesis", handler: streams},
		sdkService{name: "sfn", errorPrefix: "Sfn", camelCaseWire: true, handler: self},
	)
	machines.RegisterSDKIntegration("s3", s3SDK(buckets))
}
