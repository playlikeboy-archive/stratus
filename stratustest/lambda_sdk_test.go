package stratustest_test

import (
	"archive/zip"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/stratus-emulator/stratus/stratustest"
)

// fakeRuntime plays the Runtime Interface Emulator a function image runs:
// it records every event and answers with what answer returns.
type fakeRuntime struct {
	*httptest.Server
	mu     sync.Mutex
	events []map[string]any
	answer func(event map[string]any) string
}

func newFakeRuntime(t *testing.T, answer func(map[string]any) string) *fakeRuntime {
	t.Helper()
	f := &fakeRuntime{answer: answer}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/2015-03-31/functions/function/invocations" {
			http.NotFound(w, r)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var event map[string]any
		_ = json.Unmarshal(body, &event)
		f.mu.Lock()
		f.events = append(f.events, event)
		f.mu.Unlock()
		out := `{"ok":true}`
		if f.answer != nil {
			out = f.answer(event)
		}
		_, _ = io.WriteString(w, out)
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fakeRuntime) received() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]map[string]any(nil), f.events...)
}

// records are the Records of every event received, in order.
func (f *fakeRuntime) records() []map[string]any {
	var out []map[string]any
	for _, e := range f.received() {
		if rs, ok := e["Records"].([]any); ok {
			for _, r := range rs {
				out = append(out, r.(map[string]any))
			}
		}
	}
	return out
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func newLambdaClient(srv *stratustest.Server) *lambda.Client {
	return lambda.New(lambda.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
}

const eventSourceManifest = `
sqs:
  queues:
    - name: jobs
kinesis:
  streams:
    - name: clicks
      shards: 1
dynamodb:
  tables:
    - name: orders
      partitionKey: {name: id}
      stream: NEW_IMAGE
lambda:
  functions:
    - name: worker
      endpoint: %s
      environment:
        STAGE: test
      eventSources:
        - queue: jobs
          batchSize: 5
        - stream: clicks
          startingPosition: TRIM_HORIZON
        - table: orders
          startingPosition: TRIM_HORIZON
`

// A function declared in the manifest gets the records of its queue, stream
// and table, and a reset brings it and its mappings back.
func TestLambdaManifestEventSources(t *testing.T) {
	fn := newFakeRuntime(t, nil)
	srv := stratustest.Start(t, stratustest.WithManifest(fmt.Sprintf(eventSourceManifest, fn.URL)))
	ctx := t.Context()
	lc := newLambdaClient(srv)

	conf, err := lc.GetFunctionConfiguration(ctx, &lambda.GetFunctionConfigurationInput{FunctionName: aws.String("worker")})
	if err != nil || conf.State != lambdatypes.StateActive || conf.Environment.Variables["STAGE"] != "test" {
		t.Fatalf("GetFunctionConfiguration = %+v, %v", conf, err)
	}
	mappings, err := lc.ListEventSourceMappings(ctx, &lambda.ListEventSourceMappingsInput{FunctionName: aws.String("worker")})
	if err != nil || len(mappings.EventSourceMappings) != 3 {
		t.Fatalf("ListEventSourceMappings = %+v, %v", mappings, err)
	}

	queues := newClient(srv)
	if _, err := queues.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: aws.String(srv.URL + "/000000000000/jobs"), MessageBody: aws.String("job-1")}); err != nil {
		t.Fatal(err)
	}
	streams := kinesis.New(kinesis.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	if _, err := streams.PutRecord(ctx, &kinesis.PutRecordInput{StreamName: aws.String("clicks"), PartitionKey: aws.String("p"), Data: []byte("click-1")}); err != nil {
		t.Fatal(err)
	}
	tables := dynamodb.New(dynamodb.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	if _, err := tables.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"),
		Item: map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: "order-1"}}}); err != nil {
		t.Fatal(err)
	}

	seen := func() map[string]string {
		got := map[string]string{}
		for _, r := range fn.records() {
			source, _ := r["eventSource"].(string)
			if source == "" {
				source, _ = r["EventSource"].(string)
			}
			switch source {
			case "aws:sqs":
				got[source] = r["body"].(string)
			case "aws:kinesis":
				data, _ := base64.StdEncoding.DecodeString(r["kinesis"].(map[string]any)["data"].(string))
				got[source] = string(data)
			case "aws:dynamodb":
				got[source] = r["dynamodb"].(map[string]any)["Keys"].(map[string]any)["id"].(map[string]any)["S"].(string)
			}
		}
		return got
	}
	waitFor(t, "a record of each source", func() bool { return len(seen()) == 3 })
	if got := seen(); got["aws:sqs"] != "job-1" || got["aws:kinesis"] != "click-1" || got["aws:dynamodb"] != "order-1" {
		t.Errorf("records = %v", got)
	}

	if _, err := lc.DeleteFunction(ctx, &lambda.DeleteFunctionInput{FunctionName: aws.String("worker")}); err != nil {
		t.Fatal(err)
	}
	srv.Reset()
	mappings, err = lc.ListEventSourceMappings(ctx, &lambda.ListEventSourceMappingsInput{FunctionName: aws.String("worker")})
	if err != nil || len(mappings.EventSourceMappings) != 3 {
		t.Errorf("mappings after a reset = %+v, %v", mappings, err)
	}
}

const triggerManifest = `
sqs:
  queues:
    - name: unused
sns:
  topics:
    - name: alerts
lambda:
  functions:
    - name: handler
      endpoint: %s
s3:
  buckets:
    - name: uploads
      notifications:
        - function: handler
          events: ["s3:ObjectCreated:*"]
          prefix: in/
`

// SNS subscriptions and S3 notifications invoke their function.
func TestLambdaTriggers(t *testing.T) {
	fn := newFakeRuntime(t, nil)
	srv := stratustest.Start(t, stratustest.WithManifest(fmt.Sprintf(triggerManifest, fn.URL)))
	ctx := t.Context()

	topics := newSNSClient(srv)
	topic := aws.String("arn:aws:sns:eu-central-1:000000000000:alerts")
	if _, err := topics.Subscribe(ctx, &sns.SubscribeInput{TopicArn: topic, Protocol: aws.String("lambda"),
		Endpoint: aws.String("arn:aws:lambda:eu-central-1:000000000000:function:handler")}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if _, err := topics.Publish(ctx, &sns.PublishInput{TopicArn: topic, Message: aws.String("disk full"), Subject: aws.String("alert")}); err != nil {
		t.Fatal(err)
	}
	var snsRecord map[string]any
	waitFor(t, "the SNS event", func() bool {
		for _, r := range fn.records() {
			if r["EventSource"] == "aws:sns" {
				snsRecord = r
				return true
			}
		}
		return false
	})
	if msg := snsRecord["Sns"].(map[string]any); msg["Message"] != "disk full" || msg["Subject"] != "alert" || msg["TopicArn"] != *topic {
		t.Errorf("SNS record = %v", snsRecord)
	}

	buckets := s3.New(s3.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials(), UsePathStyle: true})
	put := func(bucket, key string) {
		t.Helper()
		if _, err := buckets.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader("x")}); err != nil {
			t.Fatal(err)
		}
	}
	put("uploads", "other/skip.txt")
	put("uploads", "in/a.txt")
	s3Keys := func() []string {
		var keys []string
		for _, r := range fn.records() {
			if r["eventSource"] == "aws:s3" {
				keys = append(keys, r["s3"].(map[string]any)["object"].(map[string]any)["key"].(string))
			}
		}
		return keys
	}
	waitFor(t, "the S3 event", func() bool { return len(s3Keys()) > 0 })

	// A notification configured through the API.
	if _, err := buckets.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("reports")}); err != nil {
		t.Fatal(err)
	}
	if _, err := buckets.PutBucketNotificationConfiguration(ctx, &s3.PutBucketNotificationConfigurationInput{
		Bucket: aws.String("reports"),
		NotificationConfiguration: &s3types.NotificationConfiguration{LambdaFunctionConfigurations: []s3types.LambdaFunctionConfiguration{{
			LambdaFunctionArn: aws.String("arn:aws:lambda:eu-central-1:000000000000:function:handler"),
			Events:            []s3types.Event{"s3:ObjectCreated:Put"},
		}}},
	}); err != nil {
		t.Fatalf("PutBucketNotificationConfiguration: %v", err)
	}
	put("reports", "r.csv")
	waitFor(t, "the event of the reports bucket", func() bool { return len(s3Keys()) >= 2 })
	if keys := s3Keys(); strings.Join(keys, ",") != "in/a.txt,r.csv" {
		t.Errorf("S3 events for keys %v, want in/a.txt and r.csv", keys)
	}
}

const machineManifest = `
lambda:
  functions:
    - name: double
      endpoint: %[1]s
    - name: approve
      endpoint: %[2]s
stepFunctions:
  stateMachines:
    - name: calls
      definition: |
        {
          "StartAt": "Invoke",
          "States": {
            "Invoke": {
              "Type": "Task",
              "Resource": "arn:aws:states:::lambda:invoke",
              "Parameters": {"FunctionName": "double", "Payload.$": "$"},
              "ResultSelector": {"n.$": "$.Payload.n", "status.$": "$.StatusCode"},
              "Next": "Plain"
            },
            "Plain": {
              "Type": "Task",
              "Resource": "arn:aws:lambda:eu-central-1:000000000000:function:double",
              "Next": "Approve"
            },
            "Approve": {
              "Type": "Task",
              "Resource": "arn:aws:states:::lambda:invoke.waitForTaskToken",
              "Parameters": {"FunctionName": "approve", "Payload": {"token.$": "$$.Task.Token", "n.$": "$.n"}},
              "End": true
            }
          }
        }
    - name: failing
      definition: |
        {
          "StartAt": "Invoke",
          "States": {
            "Invoke": {
              "Type": "Task",
              "Resource": "arn:aws:states:::lambda:invoke",
              "Parameters": {"FunctionName": "double", "Payload": {"fail": true}},
              "End": true
            }
          }
        }
`

// Step Functions calls functions through lambda:invoke, its
// .waitForTaskToken form and a plain function ARN.
func TestLambdaStepFunctions(t *testing.T) {
	double := newFakeRuntime(t, func(event map[string]any) string {
		if event["fail"] == true {
			return `{"errorType":"Bad","errorMessage":"refused"}`
		}
		n, _ := event["n"].(float64)
		return fmt.Sprintf(`{"n":%v}`, 2*n)
	})
	var srvURL string
	approve := newFakeRuntime(t, func(event map[string]any) string {
		token, _ := event["token"].(string)
		n, _ := event["n"].(float64)
		go func() {
			machines := sfn.New(sfn.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srvURL), Credentials: credentials()})
			_, _ = machines.SendTaskSuccess(t.Context(), &sfn.SendTaskSuccessInput{TaskToken: aws.String(token), Output: aws.String(fmt.Sprintf(`{"approved":%v}`, n))})
		}()
		return `{}`
	})
	srv := stratustest.Start(t, stratustest.WithManifest(fmt.Sprintf(machineManifest, double.URL, approve.URL)))
	srvURL = srv.URL
	ctx := t.Context()
	machines := sfn.New(sfn.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})

	run := func(machine, input string) *sfn.DescribeExecutionOutput {
		t.Helper()
		started, err := machines.StartExecution(ctx, &sfn.StartExecutionInput{
			StateMachineArn: aws.String("arn:aws:states:eu-central-1:000000000000:stateMachine:" + machine), Input: aws.String(input)})
		if err != nil {
			t.Fatalf("StartExecution(%s): %v", machine, err)
		}
		var out *sfn.DescribeExecutionOutput
		waitFor(t, "the execution of "+machine, func() bool {
			out, err = machines.DescribeExecution(ctx, &sfn.DescribeExecutionInput{ExecutionArn: started.ExecutionArn})
			return err == nil && out.Status != sfntypes.ExecutionStatusRunning
		})
		return out
	}
	out := run("calls", `{"n":3}`)
	if out.Status != sfntypes.ExecutionStatusSucceeded || aws.ToString(out.Output) != `{"approved":12}` {
		t.Errorf("calls ended %s with %s (%s: %s)", out.Status, aws.ToString(out.Output), aws.ToString(out.Error), aws.ToString(out.Cause))
	}
	out = run("failing", `{}`)
	if out.Status != sfntypes.ExecutionStatusFailed || aws.ToString(out.Error) != "Bad" || !strings.Contains(aws.ToString(out.Cause), "refused") {
		t.Errorf("failing ended %s with %s: %s", out.Status, aws.ToString(out.Error), aws.ToString(out.Cause))
	}
}

// A provided.al2023 function from the manifest runs its bootstrap.
func TestLambdaNativeFunctionFromManifest(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "bootstrap")
	build := exec.Command("go", "build", "-o", bin, "../internal/lambda/testdata/bootstrap")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if msg, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building the bootstrap: %v\n%s", err, msg)
	}
	zipPath := filepath.Join(dir, "function.zip")
	writeZip(t, zipPath, bin)
	manifestPath := filepath.Join(dir, "stratus.yaml")
	if err := os.WriteFile(manifestPath, []byte(`
lambda:
  functions:
    - name: native
      runtime: provided.al2023
      handler: greet
      zipFile: function.zip
      environment:
        GREETING: hello
`), 0o644); err != nil {
		t.Fatal(err)
	}
	srv := stratustest.Start(t, stratustest.WithManifestFile(manifestPath))
	lc := newLambdaClient(srv)
	out, err := lc.Invoke(t.Context(), &lambda.InvokeInput{FunctionName: aws.String("native"), Payload: []byte(`{"name":"x"}`)})
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(out.Payload, &got); err != nil || got["greeting"] != "hello" || got["handler"] != "greet" || out.FunctionError != nil {
		t.Errorf("Invoke = %s (%v), function error %v", out.Payload, err, aws.ToString(out.FunctionError))
	}
}

func writeZip(t *testing.T, path, bootstrap string) {
	t.Helper()
	data, err := os.ReadFile(bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	zw := zip.NewWriter(f)
	h := &zip.FileHeader{Name: "bootstrap", Method: zip.Deflate}
	h.SetMode(0o755)
	w, err := zw.CreateHeader(h)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
}

// A state machine may name a Lambda function that does not exist yet:
// CreateStateMachine, UpdateStateMachine and ValidateStateMachineDefinition
// check the definition only, and the Task fails when it runs, with the
// error of Lambda's Invoke.
func TestStepFunctionsTaskOfAMissingFunction(t *testing.T) {
	srv := stratustest.Start(t)
	ctx := t.Context()
	machines := sfn.New(sfn.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	definition := func(catch string) *string {
		return aws.String(`{"StartAt":"Call","States":{
		  "Call":{"Type":"Task","Resource":"arn:aws:lambda:eu-central-1:000000000000:function:not-yet"` + catch + `,"End":true},
		  "Caught":{"Type":"Pass","End":true}}}`)
	}
	uncaught := strings.Replace(*definition(""), `,
		  "Caught":{"Type":"Pass","End":true}`, "", 1)

	valid, err := machines.ValidateStateMachineDefinition(ctx, &sfn.ValidateStateMachineDefinitionInput{Definition: aws.String(uncaught)})
	if err != nil || valid.Result != sfntypes.ValidateStateMachineDefinitionResultCodeOk {
		t.Fatalf("ValidateStateMachineDefinition = %+v, %v", valid, err)
	}
	created, err := machines.CreateStateMachine(ctx, &sfn.CreateStateMachineInput{
		Name: aws.String("early"), Definition: aws.String(uncaught), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"),
	})
	if err != nil {
		t.Fatalf("CreateStateMachine with a function that does not exist yet: %v", err)
	}
	run := func() *sfn.DescribeExecutionOutput {
		t.Helper()
		started, err := machines.StartExecution(ctx, &sfn.StartExecutionInput{StateMachineArn: created.StateMachineArn})
		if err != nil {
			t.Fatalf("StartExecution: %v", err)
		}
		var out *sfn.DescribeExecutionOutput
		waitFor(t, "the execution", func() bool {
			out, err = machines.DescribeExecution(ctx, &sfn.DescribeExecutionInput{ExecutionArn: started.ExecutionArn})
			return err == nil && out.Status != sfntypes.ExecutionStatusRunning
		})
		return out
	}
	if out := run(); out.Status != sfntypes.ExecutionStatusFailed || aws.ToString(out.Error) != "Lambda.ResourceNotFoundException" {
		t.Errorf("execution ended %s with %s: %s", out.Status, aws.ToString(out.Error), aws.ToString(out.Cause))
	}

	if _, err := machines.UpdateStateMachine(ctx, &sfn.UpdateStateMachineInput{
		StateMachineArn: created.StateMachineArn,
		Definition:      definition(`,"Catch":[{"ErrorEquals":["Lambda.ResourceNotFoundException"],"Next":"Caught"}]`),
	}); err != nil {
		t.Fatalf("UpdateStateMachine: %v", err)
	}
	if out := run(); out.Status != sfntypes.ExecutionStatusSucceeded || !strings.Contains(aws.ToString(out.Output), `"Error":"Lambda.ResourceNotFoundException"`) {
		t.Errorf("caught execution ended %s with %s", out.Status, aws.ToString(out.Output))
	}
}
