package stratustest_test

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/stratus-emulator/stratus/stratustest"
)

const greetManifest = `
stepFunctions:
  stateMachines:
    - name: greet
      definition: |
        {"StartAt": "Hello", "States": {"Hello": {"Type": "Pass", "Result": "hello", "End": true}}}
`

func TestAnAliasRunsTheVersionItPointsTo(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(greetManifest))
	ctx := t.Context()
	client := sfn.New(sfn.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	list, err := client.ListStateMachines(ctx, &sfn.ListStateMachinesInput{})
	if err != nil || len(list.StateMachines) != 1 {
		t.Fatalf("ListStateMachines: %+v, %v", list, err)
	}
	machine := list.StateMachines[0].StateMachineArn

	v1, err := client.PublishStateMachineVersion(ctx, &sfn.PublishStateMachineVersionInput{
		StateMachineArn: machine, Description: aws.String("says hello"),
	})
	if err != nil {
		t.Fatalf("PublishStateMachineVersion: %v", err)
	}
	if _, err := client.UpdateStateMachine(ctx, &sfn.UpdateStateMachineInput{
		StateMachineArn: machine,
		Definition:      aws.String(`{"StartAt": "Bye", "States": {"Bye": {"Type": "Pass", "Result": "bye", "End": true}}}`),
	}); err != nil {
		t.Fatalf("UpdateStateMachine: %v", err)
	}
	alias, err := client.CreateStateMachineAlias(ctx, &sfn.CreateStateMachineAliasInput{
		Name: aws.String("prod"),
		RoutingConfiguration: []types.RoutingConfigurationListItem{
			{StateMachineVersionArn: v1.StateMachineVersionArn, Weight: 100},
		},
	})
	if err != nil {
		t.Fatalf("CreateStateMachineAlias: %v", err)
	}

	started, err := client.StartExecution(ctx, &sfn.StartExecutionInput{StateMachineArn: alias.StateMachineAliasArn})
	if err != nil {
		t.Fatalf("StartExecution: %v", err)
	}
	var out *sfn.DescribeExecutionOutput
	deadline := time.Now().Add(30 * time.Second)
	for {
		out, err = client.DescribeExecution(ctx, &sfn.DescribeExecutionInput{ExecutionArn: started.ExecutionArn})
		if err != nil {
			t.Fatalf("DescribeExecution: %v", err)
		}
		if out.Status != types.ExecutionStatusRunning || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if out.Status != types.ExecutionStatusSucceeded || aws.ToString(out.Output) != `"hello"` ||
		aws.ToString(out.StateMachineVersionArn) != aws.ToString(v1.StateMachineVersionArn) ||
		aws.ToString(out.StateMachineAliasArn) != aws.ToString(alias.StateMachineAliasArn) {
		t.Fatalf("execution of the alias = %s %s, version %s, alias %s", out.Status, aws.ToString(out.Output),
			aws.ToString(out.StateMachineVersionArn), aws.ToString(out.StateMachineAliasArn))
	}

	// A reset brings back the manifest's machine without its versions and aliases.
	if resp := do(t, http.MethodPost, srv.URL+"/_stratus/reset", "", nil); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("reset: HTTP %d", resp.StatusCode)
	}
	versions, err := client.ListStateMachineVersions(ctx, &sfn.ListStateMachineVersionsInput{StateMachineArn: machine})
	if err != nil || len(versions.StateMachineVersions) != 0 {
		t.Errorf("versions after the reset = %+v, %v", versions, err)
	}
	_, err = client.DescribeStateMachineAlias(ctx, &sfn.DescribeStateMachineAliasInput{StateMachineAliasArn: alias.StateMachineAliasArn})
	var notFound *types.ResourceNotFound
	if !errors.As(err, &notFound) {
		t.Errorf("the alias after the reset: %v, want ResourceNotFound", err)
	}
}
