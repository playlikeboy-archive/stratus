package stratustest_test

import (
	"sort"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/stratus-emulator/stratus/stratustest"
)

func sfnClient(srv *stratustest.Server) *sfn.Client {
	return sfn.New(sfn.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
}

// waitExecution polls until the execution has left RUNNING.
func waitExecution(t *testing.T, client *sfn.Client, arn *string) *sfn.DescribeExecutionOutput {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		out, err := client.DescribeExecution(t.Context(), &sfn.DescribeExecutionInput{ExecutionArn: arn})
		if err != nil {
			t.Fatal(err)
		}
		if out.Status != types.ExecutionStatusRunning {
			return out
		}
		if time.Now().After(deadline) {
			t.Fatal("the execution is still running")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestMapFansOutToTheQueue(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(`
sqs:
  queues:
    - name: fanout
`))
	ctx := t.Context()
	machines := sfnClient(srv)
	queues := newClient(srv)
	url := queueURL(t, queues, "fanout")
	created, err := machines.CreateStateMachine(ctx, &sfn.CreateStateMachineInput{
		Name: aws.String("fan"), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"),
		Definition: aws.String(`{
		  "StartAt": "Both",
		  "States": {
		    "Both": {"Type": "Parallel", "End": true, "Branches": [
		      {"StartAt": "Each", "States": {"Each": {"Type": "Map", "ItemsPath": "$.items", "MaxConcurrency": 2,
		        "ItemSelector": {"queue.$": "$.queue", "body.$": "$$.Map.Item.Value"},
		        "ItemProcessor": {"StartAt": "Send", "States": {"Send": {"Type": "Task",
		          "Resource": "arn:aws:states:::sqs:sendMessage",
		          "Parameters": {"QueueUrl.$": "$.queue", "MessageBody.$": "$.body"}, "End": true}}},
		        "End": true}}},
		      {"StartAt": "Count", "States": {"Count": {"Type": "Pass", "Parameters": {"n.$": "$.items[2]"}, "End": true}}}
		    ]}
		  }
		}`),
	})
	if err != nil {
		t.Fatalf("CreateStateMachine: %v", err)
	}
	started, err := machines.StartExecution(ctx, &sfn.StartExecutionInput{
		StateMachineArn: created.StateMachineArn,
		Input:           aws.String(`{"queue":"` + aws.ToString(url) + `","items":["a","b","c"]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	done := waitExecution(t, machines, started.ExecutionArn)
	if done.Status != types.ExecutionStatusSucceeded {
		t.Fatalf("status = %s (%s: %s)", done.Status, aws.ToString(done.Error), aws.ToString(done.Cause))
	}
	got, err := queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: url, MaxNumberOfMessages: 10})
	if err != nil || len(got.Messages) != 3 {
		t.Fatalf("received %d messages, error %v; want 3", len(got.Messages), err)
	}
	var bodies []string
	for _, m := range got.Messages {
		bodies = append(bodies, aws.ToString(m.Body))
	}
	sort.Strings(bodies)
	if bodies[0] != "a" || bodies[2] != "c" {
		t.Errorf("bodies = %v", bodies)
	}
}
