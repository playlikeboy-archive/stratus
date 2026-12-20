package sfn_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

func TestSDKParallelAndMap(t *testing.T) {
	e := newEnv(t)
	arn := e.create(t, "fan", `{
	  "StartAt": "Split",
	  "States": {
	    "Split": {"Type": "Parallel", "Next": "Each", "ResultPath": "$.parallel", "Branches": [
	      {"StartAt": "A", "States": {"A": {"Type": "Pass", "Result": "a", "End": true}}},
	      {"StartAt": "B", "States": {"B": {"Type": "Pass", "Result": "b", "End": true}}}]},
	    "Each": {"Type": "Map", "ItemsPath": "$.items", "ResultPath": "$.mapped",
	      "ItemSelector": {"value.$": "$$.Map.Item.Value", "at.$": "$$.Map.Item.Index"},
	      "ItemProcessor": {"StartAt": "Send", "States": {"Send": {"Type": "Task",
	        "Resource": "arn:aws:states:::sqs:sendMessage", "Parameters": {"Body.$": "$.value"},
	        "ResultSelector": {"id.$": "$.MessageId"}, "ResultPath": "$.sent", "End": true}}},
	      "End": true}
	  }
	}`)
	started, err := e.client.StartExecution(t.Context(), &awssfn.StartExecutionInput{
		StateMachineArn: aws.String(arn), Input: aws.String(`{"items":["x","y"]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	out := e.wait(t, aws.ToString(started.ExecutionArn), types.ExecutionStatusSucceeded)
	want := `{"items":["x","y"],"mapped":[{"at":0,"sent":{"id":"m-1"},"value":"x"},{"at":1,"sent":{"id":"m-1"},"value":"y"}],"parallel":["a","b"]}`
	if got := aws.ToString(out.Output); got != want {
		t.Errorf("output = %s, want %s", got, want)
	}
	var mapStarted *types.MapStateStartedEventDetails
	iterations := 0
	seen := map[types.HistoryEventType]bool{}
	for _, ev := range e.history(t, aws.ToString(started.ExecutionArn)) {
		seen[ev.Type] = true
		if ev.MapStateStartedEventDetails != nil {
			mapStarted = ev.MapStateStartedEventDetails
		}
		if d := ev.MapIterationStartedEventDetails; d != nil {
			if aws.ToString(d.Name) != "Each" {
				t.Errorf("iteration name = %s", aws.ToString(d.Name))
			}
			iterations++
		}
	}
	if mapStarted == nil || mapStarted.Length != 2 || iterations != 2 {
		t.Errorf("map started = %+v, %d iterations", mapStarted, iterations)
	}
	for _, typ := range []types.HistoryEventType{
		types.HistoryEventTypeParallelStateEntered, types.HistoryEventTypeParallelStateStarted,
		types.HistoryEventTypeParallelStateSucceeded, types.HistoryEventTypeParallelStateExited,
		types.HistoryEventTypeMapStateEntered, types.HistoryEventTypeMapStateStarted,
		types.HistoryEventTypeMapIterationSucceeded, types.HistoryEventTypeMapStateSucceeded,
		types.HistoryEventTypeMapStateExited,
	} {
		if !seen[typ] {
			t.Errorf("no %s event", typ)
		}
	}
}

func TestSDKJSONataAndVariables(t *testing.T) {
	e := newEnv(t)
	arn := e.create(t, "jsonata", `{
	  "QueryLanguage": "JSONata",
	  "StartAt": "Count",
	  "States": {
	    "Count": {"Type": "Pass", "Assign": {"n": "{% $count($states.input.items) %}"}, "Next": "Send"},
	    "Send": {"Type": "Task", "Resource": "arn:aws:states:::sqs:sendMessage",
	      "Arguments": {"Body": "{% $join($states.input.items, ',') %}"},
	      "Output": {"id": "{% $states.result.MessageId %}", "n": "{% $n %}"}, "End": true}
	  }
	}`)
	started, err := e.client.StartExecution(t.Context(), &awssfn.StartExecutionInput{
		StateMachineArn: aws.String(arn), Input: aws.String(`{"items":["a","b"]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	out := e.wait(t, aws.ToString(started.ExecutionArn), types.ExecutionStatusSucceeded)
	if got := aws.ToString(out.Output); got != `{"id":"m-1","n":2}` {
		t.Errorf("output = %s", got)
	}
	if calls := e.calledWith(); len(calls) != 1 || calls[0] != `{"Body":"a,b"}` {
		t.Errorf("calls = %v", calls)
	}
	found := false
	for _, ev := range e.history(t, aws.ToString(started.ExecutionArn)) {
		if d := ev.StateExitedEventDetails; d != nil && aws.ToString(d.Name) == "Count" {
			found = d.AssignedVariables["n"] == "2" && d.AssignedVariablesDetails != nil
		}
	}
	if !found {
		t.Error("the history does not report the assigned variable")
	}
}

func TestSDKActivities(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	created, err := e.client.CreateActivity(ctx, &awssfn.CreateActivityInput{
		Name: aws.String("approve"), Tags: []types.Tag{{Key: aws.String("team"), Value: aws.String("ops")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	activityARN := aws.ToString(created.ActivityArn)
	if activityARN != "arn:aws:states:eu-central-1:000000000000:activity:approve" || !created.CreationDate.Equal(start) {
		t.Errorf("created = %+v", created)
	}
	desc, err := e.client.DescribeActivity(ctx, &awssfn.DescribeActivityInput{ActivityArn: created.ActivityArn})
	if err != nil || aws.ToString(desc.Name) != "approve" {
		t.Errorf("describe = %+v, %v", desc, err)
	}
	list, err := e.client.ListActivities(ctx, &awssfn.ListActivitiesInput{})
	if err != nil || len(list.Activities) != 1 {
		t.Errorf("list = %+v, %v", list, err)
	}
	tags, err := e.client.ListTagsForResource(ctx, &awssfn.ListTagsForResourceInput{ResourceArn: created.ActivityArn})
	if err != nil || len(tags.Tags) != 1 || aws.ToString(tags.Tags[0].Value) != "ops" {
		t.Errorf("tags = %+v, %v", tags, err)
	}

	arn := e.create(t, "approval", `{"StartAt":"Ask","States":{"Ask":{"Type":"Task","Resource":"`+activityARN+`",
	  "Parameters":{"order.$":"$.order"},"HeartbeatSeconds":60,"ResultPath":"$.answer","End":true}}}`)
	started, err := e.client.StartExecution(ctx, &awssfn.StartExecutionInput{StateMachineArn: aws.String(arn), Input: aws.String(`{"order":7}`)})
	if err != nil {
		t.Fatal(err)
	}
	task, err := e.client.GetActivityTask(ctx, &awssfn.GetActivityTaskInput{ActivityArn: created.ActivityArn, WorkerName: aws.String("w1")})
	if err != nil || aws.ToString(task.Input) != `{"order":7}` || task.TaskToken == nil {
		t.Fatalf("task = %+v, %v", task, err)
	}
	if _, err := e.client.SendTaskHeartbeat(ctx, &awssfn.SendTaskHeartbeatInput{TaskToken: task.TaskToken}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.SendTaskSuccess(ctx, &awssfn.SendTaskSuccessInput{TaskToken: task.TaskToken, Output: aws.String(`"yes"`)}); err != nil {
		t.Fatal(err)
	}
	out := e.wait(t, aws.ToString(started.ExecutionArn), types.ExecutionStatusSucceeded)
	if aws.ToString(out.Output) != `{"answer":"yes","order":7}` {
		t.Errorf("output = %s", aws.ToString(out.Output))
	}
	var seen []types.HistoryEventType
	for _, ev := range e.history(t, aws.ToString(started.ExecutionArn)) {
		switch ev.Type {
		case types.HistoryEventTypeActivityScheduled, types.HistoryEventTypeActivityStarted, types.HistoryEventTypeActivitySucceeded:
			seen = append(seen, ev.Type)
		}
		if d := ev.ActivityStartedEventDetails; d != nil && aws.ToString(d.WorkerName) != "w1" {
			t.Errorf("worker = %s", aws.ToString(d.WorkerName))
		}
	}
	if len(seen) != 3 {
		t.Errorf("activity events = %v", seen)
	}

	if _, err := e.client.DeleteActivity(ctx, &awssfn.DeleteActivityInput{ActivityArn: created.ActivityArn}); err != nil {
		t.Fatal(err)
	}
	_, err = e.client.DescribeActivity(ctx, &awssfn.DescribeActivityInput{ActivityArn: created.ActivityArn})
	var missing *types.ActivityDoesNotExist
	if !errors.As(err, &missing) {
		t.Errorf("describe after delete: %v", err)
	}
	failed, err := e.client.StartExecution(ctx, &awssfn.StartExecutionInput{StateMachineArn: aws.String(arn), Input: aws.String(`{"order":8}`)})
	if err != nil {
		t.Fatal(err)
	}
	if out := e.wait(t, aws.ToString(failed.ExecutionArn), types.ExecutionStatusFailed); aws.ToString(out.Error) != "States.ActivityDoesNotExist" {
		t.Errorf("error = %s", aws.ToString(out.Error))
	}
}

func TestSDKGetActivityTaskWaits(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	created, err := e.client.CreateActivity(ctx, &awssfn.CreateActivityInput{Name: aws.String("work")})
	if err != nil {
		t.Fatal(err)
	}
	arn := e.create(t, "worker", `{"StartAt":"Do","States":{"Do":{"Type":"Task","Resource":"`+aws.ToString(created.ActivityArn)+`","End":true}}}`)
	got := make(chan *awssfn.GetActivityTaskOutput, 1)
	go func() {
		out, err := e.client.GetActivityTask(ctx, &awssfn.GetActivityTaskInput{ActivityArn: created.ActivityArn})
		if err != nil {
			t.Error(err)
		}
		got <- out
	}()
	time.Sleep(50 * time.Millisecond)
	if _, err := e.client.StartExecution(ctx, &awssfn.StartExecutionInput{StateMachineArn: aws.String(arn)}); err != nil {
		t.Fatal(err)
	}
	select {
	case out := <-got:
		if out.TaskToken == nil || aws.ToString(out.Input) != `{}` {
			t.Errorf("task = %+v", out)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the long poll did not return the task")
	}
}

func TestSDKTags(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	out, err := e.client.CreateStateMachine(ctx, &awssfn.CreateStateMachineInput{
		Name: aws.String("tagged"), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"),
		Definition: aws.String(`{"StartAt":"S","States":{"S":{"Type":"Succeed"}}}`),
		Tags:       []types.Tag{{Key: aws.String("a"), Value: aws.String("1")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.TagResource(ctx, &awssfn.TagResourceInput{ResourceArn: out.StateMachineArn,
		Tags: []types.Tag{{Key: aws.String("b"), Value: aws.String("2")}, {Key: aws.String("a"), Value: aws.String("3")}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.UntagResource(ctx, &awssfn.UntagResourceInput{ResourceArn: out.StateMachineArn, TagKeys: []string{"b"}}); err != nil {
		t.Fatal(err)
	}
	tags, err := e.client.ListTagsForResource(ctx, &awssfn.ListTagsForResourceInput{ResourceArn: out.StateMachineArn})
	if err != nil || len(tags.Tags) != 1 || aws.ToString(tags.Tags[0].Key) != "a" || aws.ToString(tags.Tags[0].Value) != "3" {
		t.Errorf("tags = %+v, %v", tags, err)
	}
	many := make([]types.Tag, 51)
	for i := range many {
		many[i] = types.Tag{Key: aws.String(strings.Repeat("k", i+1)), Value: aws.String("v")}
	}
	_, err = e.client.TagResource(ctx, &awssfn.TagResourceInput{ResourceArn: out.StateMachineArn, Tags: many})
	var tooMany *types.TooManyTags
	if !errors.As(err, &tooMany) {
		t.Errorf("51 tags: %v", err)
	}
	_, err = e.client.ListTagsForResource(ctx, &awssfn.ListTagsForResourceInput{
		ResourceArn: aws.String("arn:aws:states:eu-central-1:000000000000:stateMachine:ghost")})
	var notFound *types.ResourceNotFound
	if !errors.As(err, &notFound) {
		t.Errorf("tags of a missing machine: %v", err)
	}
}

func TestSDKStartSyncExecution(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	express, err := e.client.CreateStateMachine(ctx, &awssfn.CreateStateMachineInput{
		Name: aws.String("fast"), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"), Type: types.StateMachineTypeExpress,
		Definition: aws.String(`{"StartAt":"C","States":{"C":{"Type":"Choice","Choices":[{"Variable":"$.ok","BooleanEquals":true,"Next":"P"}],"Default":"F"},
		  "P":{"Type":"Pass","Parameters":{"sum.$":"States.MathAdd($.a, 1)"},"End":true},"F":{"Type":"Fail","Error":"No","Cause":"not ok"}}}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err := e.client.StartSyncExecution(ctx, &awssfn.StartSyncExecutionInput{
		StateMachineArn: express.StateMachineArn, Input: aws.String(`{"ok":true,"a":1}`),
	}, noHostPrefix)
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != types.SyncExecutionStatusSucceeded || aws.ToString(out.Output) != `{"sum":2}` ||
		!strings.Contains(aws.ToString(out.ExecutionArn), ":express:fast:") || out.BillingDetails == nil {
		t.Errorf("sync = %+v", out)
	}
	failed, err := e.client.StartSyncExecution(ctx, &awssfn.StartSyncExecutionInput{
		StateMachineArn: express.StateMachineArn, Input: aws.String(`{"ok":false}`),
	}, noHostPrefix)
	if err != nil || failed.Status != types.SyncExecutionStatusFailed || aws.ToString(failed.Error) != "No" {
		t.Errorf("failed sync = %+v, %v", failed, err)
	}
	var notListed *types.StateMachineTypeNotSupported
	if _, err := e.client.ListExecutions(ctx, &awssfn.ListExecutionsInput{StateMachineArn: express.StateMachineArn}); !errors.As(err, &notListed) {
		t.Errorf("ListExecutions of an EXPRESS machine = %v, want StateMachineTypeNotSupported", err)
	}
	standard := e.create(t, "slow", `{"StartAt":"S","States":{"S":{"Type":"Succeed"}}}`)
	_, err = e.client.StartSyncExecution(ctx, &awssfn.StartSyncExecutionInput{StateMachineArn: aws.String(standard)}, noHostPrefix)
	var unsupported *types.StateMachineTypeNotSupported
	if !errors.As(err, &unsupported) {
		t.Errorf("sync execution of a STANDARD machine: %v", err)
	}
}

func TestSDKValidateStateMachineDefinition(t *testing.T) {
	e := newEnv(t)
	ok, err := e.client.ValidateStateMachineDefinition(t.Context(), &awssfn.ValidateStateMachineDefinitionInput{
		Definition: aws.String(`{"StartAt":"S","States":{"S":{"Type":"Succeed"}}}`),
	})
	if err != nil || ok.Result != types.ValidateStateMachineDefinitionResultCodeOk || len(ok.Diagnostics) != 0 {
		t.Errorf("valid = %+v, %v", ok, err)
	}
	bad, err := e.client.ValidateStateMachineDefinition(t.Context(), &awssfn.ValidateStateMachineDefinitionInput{
		Definition: aws.String(`{"StartAt":"M","States":{"M":{"Type":"Map","End":true}}}`),
	})
	if err != nil || bad.Result != types.ValidateStateMachineDefinitionResultCodeFail || len(bad.Diagnostics) != 1 ||
		bad.Diagnostics[0].Severity != types.ValidateStateMachineDefinitionSeverityError ||
		!strings.Contains(aws.ToString(bad.Diagnostics[0].Message), "ItemProcessor") {
		t.Errorf("invalid = %+v, %v", bad, err)
	}
}

// noHostPrefix stops the SDK from sending StartSyncExecution to the host
// "sync-<endpoint>", a name a local endpoint does not have.
func noHostPrefix(o *awssfn.Options) {
	o.APIOptions = append(o.APIOptions, func(st *middleware.Stack) error {
		return st.Initialize.Add(middleware.InitializeMiddlewareFunc("NoHostPrefix",
			func(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (middleware.InitializeOutput, middleware.Metadata, error) {
				return next.HandleInitialize(smithyhttp.DisableEndpointHostPrefix(ctx, true), in)
			}), middleware.After)
	})
}
