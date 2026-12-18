package sfn_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sfn/types"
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
