package lambda_test

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"

	"github.com/stratus-emulator/stratus/internal/sqs"
)

func TestSDKInvokeEndpointFunction(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	r := newRIE(t, func(payload []byte) (int, http.Header, string) {
		switch {
		case strings.Contains(string(payload), "fail"):
			return 200, nil, `{"errorMessage":"boom","errorType":"ValueError","stackTrace":[]}`
		case strings.Contains(string(payload), "flagged"):
			return 200, http.Header{"X-Amz-Function-Error": {"Unhandled"}}, `{"why":"flagged"}`
		case strings.Contains(string(payload), "slow"):
			time.Sleep(3 * time.Second)
			return 200, nil, `"late"`
		}
		return 200, nil, `{"echo":` + string(payload) + `}`
	})
	e.createEndpointFunction(t, "fn", r.URL)

	res, err := e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn"), Payload: []byte(`{"n":1}`), LogType: types.LogTypeTail})
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if res.StatusCode != 200 || res.FunctionError != nil || string(res.Payload) != `{"echo":{"n":1}}` || aws.ToString(res.ExecutedVersion) != "$LATEST" {
		t.Errorf("Invoke = %d %v %s %s", res.StatusCode, res.FunctionError, res.Payload, aws.ToString(res.ExecutedVersion))
	}
	logs, _ := base64.StdEncoding.DecodeString(aws.ToString(res.LogResult))
	if !strings.Contains(string(logs), "START RequestId:") || !strings.Contains(string(logs), "REPORT RequestId:") {
		t.Errorf("LogResult = %q, want the START and REPORT lines", logs)
	}

	res, err = e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn"), Payload: []byte(`{"fail":true}`)})
	if err != nil || aws.ToString(res.FunctionError) != "Unhandled" || !strings.Contains(string(res.Payload), "ValueError") {
		t.Errorf("Invoke of a failing function = %v %s, %v", res.FunctionError, res.Payload, err)
	}
	res, err = e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn"), Payload: []byte(`{"flagged":true}`)})
	if err != nil || aws.ToString(res.FunctionError) != "Unhandled" {
		t.Errorf("Invoke answered with X-Amz-Function-Error = %v %s, %v", res.FunctionError, res.Payload, err)
	}
	res, err = e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn"), Payload: []byte(`{"slow":true}`)})
	if err != nil || aws.ToString(res.FunctionError) != "Unhandled" || !strings.Contains(string(res.Payload), "Task timed out after 2.00 seconds") {
		t.Errorf("Invoke past the timeout = %v %s, %v", res.FunctionError, res.Payload, err)
	}

	dry, err := e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn"), InvocationType: types.InvocationTypeDryRun})
	if err != nil || dry.StatusCode != 204 {
		t.Errorf("DryRun = %d, %v", dry.StatusCode, err)
	}
	_, err = e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn"), Payload: []byte(`not json`)})
	var badContent *types.InvalidRequestContentException
	if !errors.As(err, &badContent) {
		t.Errorf("Invoke with a payload that is not JSON: %v, want InvalidRequestContentException", err)
	}
	_, err = e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("missing")})
	var notFound *types.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		t.Errorf("Invoke of a missing function: %v, want ResourceNotFoundException", err)
	}

	// An endpoint that cannot be reached is a function error that says so.
	if _, err := e.lambda.TagResource(ctx, &awslambda.TagResourceInput{
		Resource: aws.String("arn:aws:lambda:eu-central-1:000000000000:function:fn"),
		Tags:     map[string]string{"stratus:endpoint": "http://127.0.0.1:1"},
	}); err != nil {
		t.Fatal(err)
	}
	res, err = e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn")})
	if err != nil || aws.ToString(res.FunctionError) != "Unhandled" || !strings.Contains(string(res.Payload), "could not reach the endpoint") {
		t.Errorf("Invoke of an unreachable endpoint = %v %s, %v", res.FunctionError, res.Payload, err)
	}
}

func TestSDKInvokeOfARuntimeStratusDoesNotRun(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	_, err := e.lambda.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("node"), Runtime: types.RuntimeNodejs20x, Handler: aws.String("index.handler"), Role: aws.String(role),
		Code: &types.FunctionCode{ZipFile: zipOf(t, map[string][]byte{"index.js": []byte("x")}, nil)},
	})
	if err != nil {
		t.Fatalf("CreateFunction: %v", err)
	}
	_, err = e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("node")})
	var invalid *types.InvalidRuntimeException
	if !errors.As(err, &invalid) || !strings.Contains(err.Error(), "stratus:endpoint") || !strings.Contains(err.Error(), "provided.al2023") {
		t.Errorf("Invoke of a nodejs function: %v, want InvalidRuntimeException naming both ways to run it", err)
	}
}

func TestSDKAsyncInvokeRetriesAndDestinations(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	for _, q := range []string{"ok", "failed", "dlq"} {
		if err := e.queues.CreateQueue(q, nil); err != nil {
			t.Fatal(err)
		}
	}
	var calls atomic.Int32
	r := newRIE(t, func(payload []byte) (int, http.Header, string) {
		calls.Add(1)
		if strings.Contains(string(payload), "fail") {
			return 200, nil, `{"errorMessage":"no","errorType":"Nope"}`
		}
		return 200, nil, `{"done":true}`
	})
	e.createEndpointFunction(t, "fn", r.URL)
	if _, err := e.lambda.PutFunctionEventInvokeConfig(ctx, &awslambda.PutFunctionEventInvokeConfigInput{
		FunctionName: aws.String("fn"), MaximumRetryAttempts: aws.Int32(1),
		DestinationConfig: &types.DestinationConfig{
			OnSuccess: &types.OnSuccess{Destination: aws.String("arn:aws:sqs:eu-central-1:000000000000:ok")},
			OnFailure: &types.OnFailure{Destination: aws.String("arn:aws:sqs:eu-central-1:000000000000:failed")},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.lambda.UpdateFunctionConfiguration(ctx, &awslambda.UpdateFunctionConfigurationInput{
		FunctionName: aws.String("fn"), DeadLetterConfig: &types.DeadLetterConfig{TargetArn: aws.String("arn:aws:sqs:eu-central-1:000000000000:dlq")},
	}); err != nil {
		t.Fatal(err)
	}

	res, err := e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn"), InvocationType: types.InvocationTypeEvent, Payload: []byte(`{"n":1}`)})
	if err != nil || res.StatusCode != 202 {
		t.Fatalf("Invoke Event = %d, %v", res.StatusCode, err)
	}
	success := receiveOne(t, e, "ok")
	var record struct {
		RequestContext struct {
			Condition              string `json:"condition"`
			ApproximateInvokeCount int    `json:"approximateInvokeCount"`
		} `json:"requestContext"`
		RequestPayload  map[string]any `json:"requestPayload"`
		ResponsePayload map[string]any `json:"responsePayload"`
	}
	if err := json.Unmarshal([]byte(success), &record); err != nil || record.RequestContext.Condition != "Success" ||
		record.ResponsePayload["done"] != true || record.RequestPayload["n"] != float64(1) {
		t.Errorf("OnSuccess record = %s, %v", success, err)
	}

	before := calls.Load()
	if _, err := e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn"), InvocationType: types.InvocationTypeEvent, Payload: []byte(`{"fail":1}`)}); err != nil {
		t.Fatal(err)
	}
	failure := receiveOne(t, e, "failed")
	if err := json.Unmarshal([]byte(failure), &record); err != nil || record.RequestContext.Condition != "RetriesExhausted" ||
		record.RequestContext.ApproximateInvokeCount != 2 {
		t.Errorf("OnFailure record = %s, %v", failure, err)
	}
	if got := calls.Load() - before; got != 2 {
		t.Errorf("the failing event was tried %d times, want 1 + 1 retry", got)
	}
	dead := receiveMessage(t, e, "dlq")
	if dead.body != `{"fail":1}` || dead.attrs["ErrorMessage"] != "no" || dead.attrs["RequestID"] == "" {
		t.Errorf("dead-letter message = %+v", dead)
	}
}

type message struct {
	body  string
	attrs map[string]string
}

func receiveMessage(t *testing.T, e *env, queue string) message {
	t.Helper()
	var got []sqs.Received
	eventually(t, "a message on "+queue, func() bool {
		wait := time.Duration(0)
		msgs, err := e.queues.Receive(t.Context(), queue, sqs.ReceiveInput{Max: 1, Wait: &wait})
		got = msgs
		return err == nil && len(msgs) > 0
	})
	m := message{body: got[0].Body, attrs: map[string]string{}}
	for k, a := range got[0].Attributes {
		m.attrs[k] = aws.ToString(a.StringValue)
	}
	return m
}

func receiveOne(t *testing.T, e *env, queue string) string {
	t.Helper()
	return receiveMessage(t, e, queue).body
}
