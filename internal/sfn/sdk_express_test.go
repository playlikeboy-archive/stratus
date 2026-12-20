package sfn_test

import (
	"errors"
	"regexp"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sfn/types"
)

func (e *env) createExpress(t *testing.T, name, def string) *string {
	t.Helper()
	out, err := e.client.CreateStateMachine(t.Context(), &awssfn.CreateStateMachineInput{
		Name: aws.String(name), Definition: aws.String(def), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"),
		Type: types.StateMachineTypeExpress,
	})
	if err != nil {
		t.Fatalf("CreateStateMachine: %v", err)
	}
	return out.StateMachineArn
}

// StartExecution of an EXPRESS machine is not idempotent, lets a name be
// used again at once, and gives an "express" ARN, which DescribeExecution,
// GetExecutionHistory and StopExecution do not take; ListExecutions does not
// support such a machine.
func TestSDKExpressStartExecution(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	machine := e.createExpress(t, "fast", `{"StartAt":"T","States":{
	  "T":{"Type":"Task","Resource":"`+sendResource+`","Parameters":{"Body.$":"$.b"},"Next":"W"},
	  "W":{"Type":"Wait","Seconds":100,"End":true}}}`)
	arnForm := regexp.MustCompile(`^arn:aws:states:[a-z0-9-]+:\d{12}:express:fast:same:[0-9a-f-]{36}$`)
	seen := map[string]bool{}
	for i, input := range []string{`{"b":1}`, `{"b":1}`, `{"b":2}`} {
		out, err := e.client.StartExecution(ctx, &awssfn.StartExecutionInput{
			StateMachineArn: machine, Name: aws.String("same"), Input: aws.String(input),
		})
		if err != nil {
			t.Fatalf("start %d with a name in use: %v", i, err)
		}
		arn := aws.ToString(out.ExecutionArn)
		if !arnForm.MatchString(arn) || seen[arn] || out.StartDate == nil {
			t.Errorf("start %d: executionArn = %s", i, arn)
		}
		seen[arn] = true
	}
	// Every call started an execution of its own.
	if calls := e.waitCalls(t, 3); len(calls) != 3 {
		t.Errorf("task calls = %v", calls)
	}

	var arn *string
	for a := range seen {
		arn = aws.String(a)
	}
	var invalid *types.InvalidArn
	if _, err := e.client.DescribeExecution(ctx, &awssfn.DescribeExecutionInput{ExecutionArn: arn}); !errors.As(err, &invalid) {
		t.Errorf("DescribeExecution = %v, want InvalidArn", err)
	}
	if _, err := e.client.GetExecutionHistory(ctx, &awssfn.GetExecutionHistoryInput{ExecutionArn: arn}); !errors.As(err, &invalid) {
		t.Errorf("GetExecutionHistory = %v, want InvalidArn", err)
	}
	if _, err := e.client.StopExecution(ctx, &awssfn.StopExecutionInput{ExecutionArn: arn}); !errors.As(err, &invalid) {
		t.Errorf("StopExecution = %v, want InvalidArn", err)
	}
	var unsupported *types.StateMachineTypeNotSupported
	if _, err := e.client.ListExecutions(ctx, &awssfn.ListExecutionsInput{StateMachineArn: machine}); !errors.As(err, &unsupported) {
		t.Errorf("ListExecutions = %v, want StateMachineTypeNotSupported", err)
	}
}

// A STANDARD machine can still run an EXPRESS one as a job and get its output.
func TestSDKExpressChildOfASyncTask(t *testing.T) {
	e := newEnv(t)
	child := e.createExpress(t, "kid", `{"StartAt":"P","States":{"P":{"Type":"Pass","Result":{"done":true},"End":true}}}`)
	parent := e.create(t, "mum", `{"StartAt":"Run","States":{"Run":{"Type":"Task","Resource":"arn:aws:states:::states:startExecution.sync:2",
	  "Parameters":{"StateMachineArn":"`+aws.ToString(child)+`","Name":"again"},"OutputPath":"$.Output","End":true}}}`)
	for range 2 {
		if _, done := e.succeed(t, parent, `{}`); aws.ToString(done.Output) != `{"done":true}` {
			t.Errorf("output = %s", aws.ToString(done.Output))
		}
	}
}
