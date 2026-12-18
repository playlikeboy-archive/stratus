package stratustest_test

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/stratus-emulator/stratus/stratustest"
)

// TestAnActivityWorkerCompletesTheTask runs a worker the way an application
// does: it long-polls the activity and reports back with the task token.
func TestAnActivityWorkerCompletesTheTask(t *testing.T) {
	srv := stratustest.Start(t)
	ctx := t.Context()
	client := sfnClient(srv)
	activity, err := client.CreateActivity(ctx, &sfn.CreateActivityInput{Name: aws.String("review")})
	if err != nil {
		t.Fatal(err)
	}
	worker := make(chan error, 1)
	go func() {
		task, err := client.GetActivityTask(ctx, &sfn.GetActivityTaskInput{ActivityArn: activity.ActivityArn, WorkerName: aws.String("w")})
		if err == nil {
			_, err = client.SendTaskSuccess(ctx, &sfn.SendTaskSuccessInput{TaskToken: task.TaskToken,
				Output: aws.String(`{"approved":true,"by":` + aws.ToString(task.Input) + `}`)})
		}
		worker <- err
	}()
	out := runMachine(t, client, "review", `{"StartAt":"Ask","States":{"Ask":{"Type":"Task",
	  "Resource":"`+aws.ToString(activity.ActivityArn)+`","TimeoutSeconds":30,"End":true}}}`, `"alice"`)
	if err := <-worker; err != nil {
		t.Fatal(err)
	}
	if out.Status != types.ExecutionStatusSucceeded || aws.ToString(out.Output) != `{"approved":true,"by":"alice"}` {
		t.Errorf("execution = %s %s", out.Status, aws.ToString(out.Output))
	}

	if _, err := client.TagResource(ctx, &sfn.TagResourceInput{ResourceArn: activity.ActivityArn,
		Tags: []types.Tag{{Key: aws.String("team"), Value: aws.String("ops")}}}); err != nil {
		t.Fatal(err)
	}
	tags, err := client.ListTagsForResource(ctx, &sfn.ListTagsForResourceInput{ResourceArn: activity.ActivityArn})
	if err != nil || len(tags.Tags) != 1 {
		t.Errorf("tags = %+v, %v", tags, err)
	}
	if _, err := client.DeleteActivity(ctx, &sfn.DeleteActivityInput{ActivityArn: activity.ActivityArn}); err != nil {
		t.Fatal(err)
	}
	_, err = client.GetActivityTask(ctx, &sfn.GetActivityTaskInput{ActivityArn: activity.ActivityArn})
	var missing *types.ActivityDoesNotExist
	if !errors.As(err, &missing) {
		t.Errorf("polling a deleted activity: %v", err)
	}
}

func TestAnExpressMachineAnswersSynchronously(t *testing.T) {
	srv := stratustest.Start(t)
	ctx := t.Context()
	client := sfnClient(srv)
	created, err := client.CreateStateMachine(ctx, &sfn.CreateStateMachineInput{
		Name: aws.String("quote"), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"), Type: types.StateMachineTypeExpress,
		Definition: aws.String(`{"QueryLanguage":"JSONata","StartAt":"Price","States":{"Price":{"Type":"Pass",
		  "Output":{"total":"{% $sum($states.input.items.price) %}"},"End":true}}}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err := client.StartSyncExecution(ctx, &sfn.StartSyncExecutionInput{StateMachineArn: created.StateMachineArn,
		Input: aws.String(`{"items":[{"price":2},{"price":3}]}`)}, withoutHostPrefix)
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != types.SyncExecutionStatusSucceeded || aws.ToString(out.Output) != `{"total":5}` {
		t.Errorf("sync execution = %s %s", out.Status, aws.ToString(out.Output))
	}
}

// withoutHostPrefix stops the SDK from sending StartSyncExecution to the host
// "sync-<endpoint>", which a local endpoint does not have.
func withoutHostPrefix(o *sfn.Options) {
	o.APIOptions = append(o.APIOptions, func(st *middleware.Stack) error {
		return st.Initialize.Add(middleware.InitializeMiddlewareFunc("WithoutHostPrefix",
			func(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (middleware.InitializeOutput, middleware.Metadata, error) {
				return next.HandleInitialize(smithyhttp.DisableEndpointHostPrefix(ctx, true), in)
			}), middleware.After)
	})
}
