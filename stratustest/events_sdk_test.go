package stratustest_test

import (
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	kinesistypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/stratus-emulator/stratus/stratustest"
)

const eventsManifest = `
sqs:
  queues:
    - name: billing
    - name: transformed
    - name: from-topic
    - name: s3-events
    - name: states-events
    - name: ticks
    - name: emitted
sns:
  topics:
    - name: notifications
      subscriptions:
        - {queue: from-topic, rawMessageDelivery: true}
kinesis:
  streams:
    - name: events
s3:
  buckets:
    - name: uploads
      eventBridge: true
stepFunctions:
  stateMachines:
    - name: fulfil
      definition: '{"StartAt":"Done","States":{"Done":{"Type":"Pass","End":true}}}'
    - name: emit
      definition: |
        {
          "StartAt": "Put",
          "States": {
            "Put": {
              "Type": "Task",
              "Resource": "arn:aws:states:::events:putEvents",
              "Parameters": {
                "Entries": [{"Source": "emitter", "DetailType": "Emitted", "Detail": {"order.$": "$.order"}}]
              },
              "End": true
            }
          }
        }
eventBridge:
  buses:
    - name: orders
      rules:
        - name: order-placed
          eventPattern: {source: [orders], detail-type: [OrderPlaced]}
          targets:
            - {queue: billing}
            - {topic: notifications, inputPath: $.detail}
            - {stateMachine: fulfil}
            - {stream: events, partitionKeyPath: $.detail.id}
            - id: summary
              queue: transformed
              inputTransformer:
                inputPathsMap: {id: $.detail.id, total: $.detail.total}
                inputTemplate: '{"order": <id>, "text": "order <id> costs <total>"}'
    - name: default
      rules:
        - name: s3
          eventPattern: '{"source": ["aws.s3"], "detail-type": ["Object Created"]}'
          targets: [{queue: s3-events}]
        - name: executions
          eventPattern: {source: [aws.states], detail: {status: [SUCCEEDED], stateMachineArn: [{suffix: ":fulfil"}]}}
          targets: [{queue: states-events}]
        - name: emitted
          eventPattern: {source: [emitter]}
          targets: [{queue: emitted, inputPath: $.detail}]
        - name: tick
          schedule: rate(1 hour)
          targets: [{queue: ticks}]
`

func newEventsClient(srv *stratustest.Server) *eventbridge.Client {
	return eventbridge.New(eventbridge.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
}

// eventually polls until check passes, with a generous deadline: the
// machine running the tests may be busy.
func eventually(t *testing.T, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type deliveredEvent struct {
	Version    string          `json:"version"`
	ID         string          `json:"id"`
	DetailType string          `json:"detail-type"`
	Source     string          `json:"source"`
	Account    string          `json:"account"`
	Region     string          `json:"region"`
	Resources  []string        `json:"resources"`
	Detail     json.RawMessage `json:"detail"`
}

func decodeEvent(t *testing.T, body string) deliveredEvent {
	t.Helper()
	var ev deliveredEvent
	if err := json.Unmarshal([]byte(body), &ev); err != nil {
		t.Fatalf("not an event: %s", body)
	}
	return ev
}

func TestSDKEventBridgeDeliversToEveryTargetType(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(eventsManifest))
	ctx := t.Context()
	events := newEventsClient(srv)
	queues := newClient(srv)

	out, err := events.PutEvents(ctx, &eventbridge.PutEventsInput{Entries: []ebtypes.PutEventsRequestEntry{{
		EventBusName: aws.String("arn:aws:events:eu-central-1:000000000000:event-bus/orders"),
		Source:       aws.String("orders"), DetailType: aws.String("OrderPlaced"),
		Detail: aws.String(`{"id":"o-1","total":42}`),
	}}})
	if err != nil || out.FailedEntryCount != 0 {
		t.Fatalf("PutEvents = %+v, %v", out, err)
	}
	id := aws.ToString(out.Entries[0].EventId)

	// The in-process targets have the event when PutEvents returns.
	billing := receiveAll(t, queues, "billing")
	if len(billing) != 1 {
		t.Fatalf("billing has %d messages", len(billing))
	}
	ev := decodeEvent(t, billing[0])
	if ev.ID != id || ev.Version != "0" || ev.Source != "orders" || ev.DetailType != "OrderPlaced" ||
		ev.Account != stratustest.Account || ev.Region != stratustest.Region || string(ev.Detail) != `{"id":"o-1","total":42}` {
		t.Fatalf("billing got %s", billing[0])
	}
	if got := receiveAll(t, queues, "from-topic"); len(got) != 1 || got[0] != `{"id":"o-1","total":42}` {
		t.Fatalf("from-topic got %v", got)
	}
	if got := receiveAll(t, queues, "transformed"); len(got) != 1 || got[0] != `{"order": "o-1", "text": "order o-1 costs 42"}` {
		t.Fatalf("transformed got %v", got)
	}

	streams := kinesis.New(kinesis.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	it, err := streams.GetShardIterator(ctx, &kinesis.GetShardIteratorInput{
		StreamName: aws.String("events"), ShardId: aws.String("shardId-000000000000"), ShardIteratorType: kinesistypes.ShardIteratorTypeTrimHorizon,
	})
	if err != nil {
		t.Fatalf("GetShardIterator: %v", err)
	}
	records, err := streams.GetRecords(ctx, &kinesis.GetRecordsInput{ShardIterator: it.ShardIterator})
	if err != nil {
		t.Fatalf("GetRecords: %v", err)
	}
	if len(records.Records) != 1 || aws.ToString(records.Records[0].PartitionKey) != "o-1" || decodeEvent(t, string(records.Records[0].Data)).ID != id {
		t.Fatalf("stream records = %+v", records.Records)
	}

	machines := sfn.New(sfn.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	fulfil := "arn:aws:states:eu-central-1:000000000000:stateMachine:fulfil"
	var execution sfntypes.ExecutionListItem
	eventually(t, "the execution of fulfil to succeed", func() bool {
		list, err := machines.ListExecutions(ctx, &sfn.ListExecutionsInput{StateMachineArn: aws.String(fulfil)})
		if err != nil || len(list.Executions) != 1 {
			return false
		}
		execution = list.Executions[0]
		return execution.Status == sfntypes.ExecutionStatusSucceeded
	})
	described, err := machines.DescribeExecution(ctx, &sfn.DescribeExecutionInput{ExecutionArn: execution.ExecutionArn})
	if err != nil || decodeEvent(t, aws.ToString(described.Input)).ID != id {
		t.Fatalf("the execution's input = %s, %v", aws.ToString(described.Input), err)
	}

	// Step Functions puts the execution's status changes on the default bus.
	var statusEvents []string
	eventually(t, "the SUCCEEDED status change event", func() bool {
		statusEvents = append(statusEvents, receiveAll(t, queues, "states-events")...)
		return len(statusEvents) > 0
	})
	status := decodeEvent(t, statusEvents[0])
	var detail struct {
		ExecutionArn string `json:"executionArn"`
		Status       string `json:"status"`
		Output       string `json:"output"`
	}
	if err := json.Unmarshal(status.Detail, &detail); err != nil || status.Source != "aws.states" ||
		status.DetailType != "Step Functions Execution Status Change" || detail.Status != "SUCCEEDED" ||
		detail.ExecutionArn != aws.ToString(execution.ExecutionArn) || !slices.Equal(status.Resources, []string{detail.ExecutionArn}) {
		t.Fatalf("status change event = %s", statusEvents[0])
	}
}

func TestSDKS3EventsReachEventBridge(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(eventsManifest))
	ctx := t.Context()
	buckets := s3.New(s3.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials(), UsePathStyle: true})
	if _, err := buckets.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("uploads"), Key: aws.String("a/report.pdf"), Body: strings.NewReader("hello")}); err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	if _, err := buckets.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String("uploads"), Key: aws.String("a/report.pdf")}); err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}
	got := receiveAll(t, newClient(srv), "s3-events")
	if len(got) != 1 {
		t.Fatalf("s3-events has %d messages, want 1 (the delete does not match the rule)", len(got))
	}
	ev := decodeEvent(t, got[0])
	var detail struct {
		Bucket struct{ Name string } `json:"bucket"`
		Object struct {
			Key  string `json:"key"`
			Size int    `json:"size"`
			ETag string `json:"etag"`
		} `json:"object"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(ev.Detail, &detail); err != nil || ev.Source != "aws.s3" || ev.DetailType != "Object Created" ||
		!slices.Equal(ev.Resources, []string{"arn:aws:s3:::uploads"}) || detail.Bucket.Name != "uploads" ||
		detail.Object.Key != "a/report.pdf" || detail.Object.Size != 5 || detail.Object.ETag == "" || detail.Reason != "PutObject" {
		t.Fatalf("S3 event = %s", got[0])
	}
	cfg, err := buckets.GetBucketNotificationConfiguration(ctx, &s3.GetBucketNotificationConfigurationInput{Bucket: aws.String("uploads")})
	if err != nil || cfg.EventBridgeConfiguration == nil {
		t.Fatalf("GetBucketNotificationConfiguration = %+v, %v", cfg, err)
	}
}

func TestSDKStepFunctionsPutEventsIntegration(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(eventsManifest))
	ctx := t.Context()
	machines := sfn.New(sfn.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	started, err := machines.StartExecution(ctx, &sfn.StartExecutionInput{
		StateMachineArn: aws.String("arn:aws:states:eu-central-1:000000000000:stateMachine:emit"), Input: aws.String(`{"order":"o-7"}`),
	})
	if err != nil {
		t.Fatalf("StartExecution: %v", err)
	}
	var output string
	eventually(t, "the emit execution to succeed", func() bool {
		d, err := machines.DescribeExecution(ctx, &sfn.DescribeExecutionInput{ExecutionArn: started.ExecutionArn})
		if err != nil || d.Status == sfntypes.ExecutionStatusRunning {
			return false
		}
		if d.Status != sfntypes.ExecutionStatusSucceeded {
			t.Fatalf("emit ended %s: %s %s", d.Status, aws.ToString(d.Error), aws.ToString(d.Cause))
		}
		output = aws.ToString(d.Output)
		return true
	})
	var result struct {
		FailedEntryCount int
		Entries          []struct{ EventId string } //nolint:revive // the wire name
	}
	if err := json.Unmarshal([]byte(output), &result); err != nil || result.FailedEntryCount != 0 || len(result.Entries) != 1 || result.Entries[0].EventId == "" {
		t.Fatalf("emit output = %s", output)
	}
	if got := receiveAll(t, newClient(srv), "emitted"); len(got) != 1 || got[0] != `{"order":"o-7"}` {
		t.Fatalf("emitted got %v", got)
	}
}

func TestSDKScheduledRulesFireOnDemand(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(eventsManifest))
	queues := newClient(srv)
	if n := srv.FireSchedules(); n != 1 {
		t.Fatalf("FireSchedules = %d, want 1", n)
	}
	got := receiveAll(t, queues, "ticks")
	if len(got) != 1 {
		t.Fatalf("ticks has %d messages", len(got))
	}
	ev := decodeEvent(t, got[0])
	if ev.Source != "aws.events" || ev.DetailType != "Scheduled Event" ||
		!slices.Equal(ev.Resources, []string{"arn:aws:events:eu-central-1:000000000000:rule/tick"}) || string(ev.Detail) != "{}" {
		t.Fatalf("scheduled event = %s", got[0])
	}

	resp, err := srv.Client().Post(srv.URL+"/_stratus/fire-schedules?rule=tick", "application/json", nil)
	if err != nil {
		t.Fatalf("POST fire-schedules: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != `{"fired":1}` {
		t.Fatalf("fire-schedules = %d %s", resp.StatusCode, body)
	}
	if got := receiveAll(t, queues, "ticks"); len(got) != 1 {
		t.Fatalf("ticks has %d messages after the endpoint", len(got))
	}
}

func TestSDKEventBridgeReset(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(eventsManifest))
	ctx := t.Context()
	events := newEventsClient(srv)
	if _, err := events.PutRule(ctx, &eventbridge.PutRuleInput{Name: aws.String("extra"), EventPattern: aws.String(`{"source":["x"]}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := events.CreateEventBus(ctx, &eventbridge.CreateEventBusInput{Name: aws.String("scratch")}); err != nil {
		t.Fatal(err)
	}
	srv.Reset()
	rules, err := events.ListRules(ctx, &eventbridge.ListRulesInput{})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, r := range rules.Rules {
		names = append(names, aws.ToString(r.Name))
	}
	if strings.Join(names, ",") != "emitted,executions,s3,tick" {
		t.Fatalf("rules after reset = %v", names)
	}
	buses, err := events.ListEventBuses(ctx, &eventbridge.ListEventBusesInput{})
	if err != nil || len(buses.EventBuses) != 2 {
		t.Fatalf("buses after reset = %+v, %v", buses, err)
	}
	targets, err := events.ListTargetsByRule(ctx, &eventbridge.ListTargetsByRuleInput{Rule: aws.String("order-placed"), EventBusName: aws.String("orders")})
	if err != nil || len(targets.Targets) != 5 {
		t.Fatalf("targets after reset = %+v, %v", targets, err)
	}
	wantIDs := []string{"billing", "notifications", "fulfil", "events", "summary"}
	for i, target := range targets.Targets {
		if aws.ToString(target.Id) != wantIDs[i] {
			t.Fatalf("target %d id = %s, want %s", i, aws.ToString(target.Id), wantIDs[i])
		}
	}
}
