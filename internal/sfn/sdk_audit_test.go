package sfn_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sfn/types"
)

// run starts an execution of the machine and waits for it to succeed.
func (e *env) succeed(t *testing.T, machineARN, input string) (string, *awssfn.DescribeExecutionOutput) {
	t.Helper()
	out, err := e.client.StartExecution(t.Context(), &awssfn.StartExecutionInput{
		StateMachineArn: aws.String(machineARN), Input: aws.String(input),
	})
	if err != nil {
		t.Fatal(err)
	}
	arn := aws.ToString(out.ExecutionArn)
	return arn, e.wait(t, arn, types.ExecutionStatusSucceeded)
}

// exited returns the StateExited details of the state called name.
func (e *env) exited(t *testing.T, execARN, name string) *types.StateExitedEventDetails {
	t.Helper()
	for _, ev := range e.history(t, execARN) {
		if d := ev.StateExitedEventDetails; d != nil && aws.ToString(d.Name) == name {
			return d
		}
	}
	t.Fatalf("the state %s never exited", name)
	return nil
}

// In a Retry or a Catch, States.TaskFailed is a wildcard for every error
// but States.Timeout, the errors Step Functions names States.* included.
func TestSDKTaskFailedIsAWildcard(t *testing.T) {
	e := newEnv(t)
	arn := e.create(t, "wildcard", `{"StartAt":"Each","States":{
	  "Each":{"Type":"Map","ToleratedFailureCount":0,
	    "ItemProcessor":{"StartAt":"F","States":{"F":{"Type":"Fail","Error":"Boom"}}},
	    "Catch":[{"ErrorEquals":["States.TaskFailed"],"Next":"Caught"}],"End":true},
	  "Caught":{"Type":"Pass","End":true}}}`)
	_, done := e.succeed(t, arn, `[1]`)
	if got, want := aws.ToString(done.Output), `{"Cause":"The specified tolerated failure threshold was exceeded","Error":"States.ExceedToleratedFailureThreshold"}`; got != want {
		t.Errorf("output = %s, want %s", got, want)
	}
}

// States.TaskFailed does not cover States.Timeout.
func TestSDKTaskFailedDoesNotCatchATimeout(t *testing.T) {
	e := newEnv(t)
	arn := e.create(t, "no-timeout", `{"StartAt":"T","States":{
	  "T":{"Type":"Task","Resource":"`+sendResource+`.waitForTaskToken","TimeoutSeconds":5,
	    "Catch":[{"ErrorEquals":["States.TaskFailed"],"Next":"Caught"}],"End":true},
	  "Caught":{"Type":"Pass","End":true}}}`)
	out, err := e.client.StartExecution(t.Context(), &awssfn.StartExecutionInput{StateMachineArn: aws.String(arn)})
	if err != nil {
		t.Fatal(err)
	}
	execARN := aws.ToString(out.ExecutionArn)
	waitForEvent(t, e, execARN, types.HistoryEventTypeTaskScheduled)
	e.advance(6e9)
	done := e.wait(t, execARN, types.ExecutionStatusFailed)
	if aws.ToString(done.Error) != "States.Timeout" {
		t.Errorf("error = %s, want States.Timeout", aws.ToString(done.Error))
	}
}

// A JSONata Choice state assigns the variables of the rule that matched, or
// none when that rule has no Assign; the state's own Assign is evaluated
// only when no rule matches and the Default is taken.
func TestSDKJSONataChoiceAssign(t *testing.T) {
	e := newEnv(t)
	arn := e.create(t, "choice-assign", `{"QueryLanguage":"JSONata","StartAt":"C","States":{
	  "C":{"Type":"Choice","Assign":{"path":"default"},
	    "Choices":[
	      {"Condition":"{% $states.input.n > 90 %}","Assign":{"path":"high"},"Next":"Done"},
	      {"Condition":"{% $states.input.n > 50 %}","Next":"Done"}],
	    "Default":"Done"},
	  "Done":{"Type":"Succeed"}}}`)
	for input, want := range map[string]string{`{"n":95}`: `"high"`, `{"n":60}`: ``, `{"n":1}`: `"default"`} {
		execARN, _ := e.succeed(t, arn, input)
		d := e.exited(t, execARN, "C")
		got, assigned := d.AssignedVariables["path"]
		if got != want || assigned != (want != "") {
			t.Errorf("input %s: assigned path = %q (%v), want %q", input, got, assigned, want)
		}
	}
}

// In a JSONPath Task, $ in Assign is the result of the task, not what
// ResultSelector made of it.
func TestSDKAssignReadsTheRawResult(t *testing.T) {
	e := newEnv(t)
	arn := e.create(t, "assign-raw", `{"StartAt":"T","States":{
	  "T":{"Type":"Task","Resource":"`+sendResource+`","Parameters":{"QueueUrl":"q","MessageBody":"b"},
	    "ResultSelector":{"picked.$":"$.MessageId"},
	    "Assign":{"id.$":"$.MessageId"},"End":true}}}`)
	execARN, done := e.succeed(t, arn, `{}`)
	if got, want := aws.ToString(done.Output), `{"picked":"m-1"}`; got != want {
		t.Errorf("output = %s, want %s", got, want)
	}
	if got := e.exited(t, execARN, "T").AssignedVariables["id"]; got != `"m-1"` {
		t.Errorf("assigned id = %s, want \"m-1\"", got)
	}
}

// A Map state iterates over a JSON object too: once per key-value pair,
// with the key in $$.Map.Item.Key and the value in $$.Map.Item.Value.
func TestSDKMapOverAnObject(t *testing.T) {
	e := newEnv(t)
	input := `{"servers":{"web":{"b":{"port":8080},"a":{"port":80}}}}`
	pass := `"ItemProcessor":{"StartAt":"P","States":{"P":{"Type":"Pass","End":true}}},"End":true`

	selected := e.create(t, "map-object", `{"StartAt":"M","States":{"M":{"Type":"Map","ItemsPath":"$.servers.web",
	  "ItemSelector":{"name.$":"$$.Map.Item.Key","port.$":"$$.Map.Item.Value.port","index.$":"$$.Map.Item.Index"},`+pass+`}}}`)
	if _, done := e.succeed(t, selected, input); aws.ToString(done.Output) != `[{"index":0,"name":"a","port":80},{"index":1,"name":"b","port":8080}]` {
		t.Errorf("ItemSelector output = %s", aws.ToString(done.Output))
	}

	plain := e.create(t, "map-object-pairs", `{"StartAt":"M","States":{"M":{"Type":"Map","InputPath":"$.servers.web",`+pass+`}}}`)
	if _, done := e.succeed(t, plain, input); aws.ToString(done.Output) != `[{"Key":"a","Value":{"port":80}},{"Key":"b","Value":{"port":8080}}]` {
		t.Errorf("pairs output = %s", aws.ToString(done.Output))
	}

	jsonata := e.create(t, "map-object-jsonata", `{"QueryLanguage":"JSONata","StartAt":"M","States":{"M":{"Type":"Map",
	  "Items":"{% $states.input.servers.web %}",
	  "ItemSelector":{"name":"{% $states.context.Map.Item.Key %}","port":"{% $states.context.Map.Item.Value.port %}"},`+pass+`}}}`)
	if _, done := e.succeed(t, jsonata, input); aws.ToString(done.Output) != `[{"name":"a","port":80},{"name":"b","port":8080}]` {
		t.Errorf("JSONata output = %s", aws.ToString(done.Output))
	}

	literal := e.create(t, "map-object-literal", `{"QueryLanguage":"JSONata","StartAt":"M","States":{"M":{"Type":"Map",
	  "Items":{"x":1,"y":2},"ItemSelector":"{% $states.context.Map.Item.Key & '=' & $string($states.context.Map.Item.Value) %}",`+pass+`}}}`)
	if _, done := e.succeed(t, literal, `{}`); aws.ToString(done.Output) != `["x=1","y=2"]` {
		t.Errorf("literal Items output = %s", aws.ToString(done.Output))
	}
}
