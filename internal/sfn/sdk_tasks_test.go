package sfn_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/stratus-emulator/stratus/internal/sfn"
)

func (e *env) startExec(t *testing.T, machineARN, input string) string {
	t.Helper()
	out, err := e.client.StartExecution(t.Context(), &awssfn.StartExecutionInput{
		StateMachineArn: aws.String(machineARN), Input: aws.String(input),
	})
	if err != nil {
		t.Fatal(err)
	}
	return aws.ToString(out.ExecutionArn)
}

// taskEvents lists the Task events of an execution, in order.
func (e *env) taskEvents(t *testing.T, execARN string) (names []string, events []types.HistoryEvent) {
	t.Helper()
	for _, ev := range e.history(t, execARN) {
		if name := string(ev.Type); strings.HasPrefix(name, "Task") && !strings.HasPrefix(name, "TaskState") {
			names = append(names, name)
			events = append(events, ev)
		}
	}
	return names, events
}

func (e *env) waitCalls(t *testing.T, n int) []string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(e.calledWith()) < n {
		if time.Now().After(deadline) {
			t.Fatalf("the integration was called %d times, want %d", len(e.calledWith()), n)
		}
		time.Sleep(2 * time.Millisecond)
	}
	return e.calledWith()
}

// A request-response task records TaskScheduled, TaskStarted and
// TaskSucceeded, each with the service and the action of its resource.
func TestSDKRequestResponseTaskEvents(t *testing.T) {
	e := newEnv(t)
	arn := e.create(t, "rr", `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"`+sendResource+`",
	  "TimeoutSeconds":30,"HeartbeatSeconds":10,"End":true}}}`)
	execARN, _ := e.succeed(t, arn, `{}`)
	names, events := e.taskEvents(t, execARN)
	if got, want := strings.Join(names, ","), "TaskScheduled,TaskStarted,TaskSucceeded"; got != want {
		t.Fatalf("task events = %s, want %s", got, want)
	}
	sched := events[0].TaskScheduledEventDetails
	if sched == nil || aws.ToString(sched.Resource) != "sendMessage" || aws.ToString(sched.ResourceType) != "sqs" ||
		aws.ToInt64(sched.TimeoutInSeconds) != 30 || aws.ToInt64(sched.HeartbeatInSeconds) != 10 || aws.ToString(sched.Region) == "" {
		t.Errorf("TaskScheduled = %+v", sched)
	}
	if d := events[1].TaskStartedEventDetails; d == nil || aws.ToString(d.Resource) != "sendMessage" || aws.ToString(d.ResourceType) != "sqs" {
		t.Errorf("TaskStarted = %+v", d)
	}
	if d := events[2].TaskSucceededEventDetails; d == nil || aws.ToString(d.Resource) != "sendMessage" || aws.ToString(d.Output) != `{"MessageId":"m-1"}` {
		t.Errorf("TaskSucceeded = %+v", d)
	}
}

// A .waitForTaskToken task records TaskSubmitted once its call is made, and
// TaskTimedOut, not TaskFailed, when its TimeoutSeconds runs out.
func TestSDKCallbackTaskEvents(t *testing.T) {
	e := newEnv(t)
	arn := e.create(t, "cb", `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"`+sendResource+`.waitForTaskToken",
	  "Parameters":{"Token.$":"$$.Task.Token"},"TimeoutSeconds":30,"End":true}}}`)
	execARN := e.startExec(t, arn, `{}`)
	waitForEvent(t, e, execARN, types.HistoryEventTypeTaskSubmitted)
	e.advance(31 * time.Second)
	done := e.wait(t, execARN, types.ExecutionStatusFailed)
	if aws.ToString(done.Error) != "States.Timeout" {
		t.Errorf("error = %s", aws.ToString(done.Error))
	}
	names, events := e.taskEvents(t, execARN)
	if got, want := strings.Join(names, ","), "TaskScheduled,TaskStarted,TaskSubmitted,TaskTimedOut"; got != want {
		t.Fatalf("task events = %s, want %s", got, want)
	}
	if d := events[2].TaskSubmittedEventDetails; d == nil || aws.ToString(d.Resource) != "sendMessage.waitForTaskToken" ||
		aws.ToString(d.ResourceType) != "sqs" || aws.ToString(d.Output) != `{"MessageId":"m-1"}` {
		t.Errorf("TaskSubmitted = %+v", d)
	}
	if d := events[3].TaskTimedOutEventDetails; d == nil || aws.ToString(d.Error) != "States.Timeout" ||
		aws.ToString(d.Resource) != "sendMessage.waitForTaskToken" || aws.ToString(d.ResourceType) != "sqs" {
		t.Errorf("TaskTimedOut = %+v", d)
	}
}

// A .waitForTaskToken task whose call fails records TaskSubmitFailed.
func TestSDKCallbackTaskSubmitFailed(t *testing.T) {
	e := newEnv(t)
	e.svc.RegisterIntegration("arn:aws:states:::sns:publish", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		return nil, &sfn.IntegrationError{Name: "SNS.NotFoundException", Cause: "no topic"}
	})
	arn := e.create(t, "cb-fail", `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::sns:publish.waitForTaskToken","End":true}}}`)
	execARN := e.startExec(t, arn, `{}`)
	e.wait(t, execARN, types.ExecutionStatusFailed)
	names, events := e.taskEvents(t, execARN)
	if got, want := strings.Join(names, ","), "TaskScheduled,TaskStarted,TaskSubmitFailed"; got != want {
		t.Fatalf("task events = %s, want %s", got, want)
	}
	if d := events[2].TaskSubmitFailedEventDetails; d == nil || aws.ToString(d.Error) != "SNS.NotFoundException" || aws.ToString(d.Resource) != "publish.waitForTaskToken" {
		t.Errorf("TaskSubmitFailed = %+v", d)
	}
}

// syncParent runs child with .sync:2 and hands it the task's token; child
// sends that token to the fake queue and then waits 45 seconds.
func syncMachines(t *testing.T, e *env, heartbeat string) (parentARN string) {
	t.Helper()
	child := e.create(t, "child", `{"StartAt":"Tell","States":{
	  "Tell":{"Type":"Task","Resource":"`+sendResource+`","Parameters":{"Token.$":"$.token"},"ResultPath":null,"Next":"Work"},
	  "Work":{"Type":"Wait","Seconds":45,"End":true}}}`)
	return e.create(t, "parent", `{"StartAt":"Run","States":{"Run":{"Type":"Task","Resource":"arn:aws:states:::states:startExecution.sync:2",
	  "Parameters":{"StateMachineArn":"`+child+`","Input":{"token.$":"$$.Task.Token"}}`+heartbeat+`,"OutputPath":"$.Output","End":true}}}`)
}

func tokenIn(t *testing.T, params string) *string {
	t.Helper()
	var p struct{ Token string }
	if err := json.Unmarshal([]byte(params), &p); err != nil || p.Token == "" {
		t.Fatalf("no token in %s", params)
	}
	return &p.Token
}

// A .sync task takes HeartbeatSeconds: SendTaskHeartbeat with its token
// keeps it alive, and its history has TaskSubmitted before TaskSucceeded.
func TestSDKJobRunTaskHeartbeats(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	parent := syncMachines(t, e, `,"HeartbeatSeconds":30`)
	execARN := e.startExec(t, parent, `{}`)
	token := tokenIn(t, e.waitCalls(t, 1)[0])
	waitForEvent(t, e, execARN, types.HistoryEventTypeTaskSubmitted)

	e.advance(20 * time.Second)
	if _, err := e.client.SendTaskHeartbeat(ctx, &awssfn.SendTaskHeartbeatInput{TaskToken: token}); err != nil {
		t.Fatalf("SendTaskHeartbeat: %v", err)
	}
	e.advance(20 * time.Second) // 40 s after the start, 20 s after the heartbeat
	time.Sleep(60 * time.Millisecond)
	if out := e.wait(t, execARN, types.ExecutionStatusRunning); out.StopDate != nil {
		t.Fatalf("the task did not survive on its heartbeat: %+v", out)
	}
	// The token of a job-run task only takes heartbeats.
	var gone *types.TaskDoesNotExist
	if _, err := e.client.SendTaskSuccess(ctx, &awssfn.SendTaskSuccessInput{TaskToken: token, Output: aws.String(`{}`)}); !errors.As(err, &gone) {
		t.Errorf("SendTaskSuccess = %v, want TaskDoesNotExist", err)
	}
	e.advance(5 * time.Second) // the child's Wait ends
	done := e.wait(t, execARN, types.ExecutionStatusSucceeded)
	if !strings.Contains(aws.ToString(done.Output), `"token"`) {
		t.Errorf("output = %s", aws.ToString(done.Output))
	}
	names, events := e.taskEvents(t, execARN)
	if got, want := strings.Join(names, ","), "TaskScheduled,TaskStarted,TaskSubmitted,TaskSucceeded"; got != want {
		t.Fatalf("task events = %s, want %s", got, want)
	}
	if d := events[0].TaskScheduledEventDetails; aws.ToString(d.Resource) != "startExecution.sync:2" || aws.ToString(d.ResourceType) != "states" ||
		aws.ToInt64(d.HeartbeatInSeconds) != 30 {
		t.Errorf("TaskScheduled = %+v", d)
	}
	if d := events[2].TaskSubmittedEventDetails; d == nil || !strings.Contains(aws.ToString(d.Output), `"ExecutionArn"`) {
		t.Errorf("TaskSubmitted = %+v", d)
	}
	var missing *types.TaskDoesNotExist
	if _, err := e.client.SendTaskHeartbeat(ctx, &awssfn.SendTaskHeartbeatInput{TaskToken: token}); !errors.As(err, &missing) {
		t.Errorf("heartbeat after the end = %v, want TaskDoesNotExist", err)
	}
}

// Without a heartbeat within HeartbeatSeconds, a .sync task fails with
// States.Timeout and a TaskTimedOut event.
func TestSDKJobRunTaskMissesItsHeartbeat(t *testing.T) {
	e := newEnv(t)
	parent := syncMachines(t, e, `,"HeartbeatSecondsPath":"$.beat"`)
	execARN := e.startExec(t, parent, `{"beat":30}`)
	token := tokenIn(t, e.waitCalls(t, 1)[0])
	waitForEvent(t, e, execARN, types.HistoryEventTypeTaskSubmitted)
	e.advance(31 * time.Second)
	done := e.wait(t, execARN, types.ExecutionStatusFailed)
	if aws.ToString(done.Error) != "States.Timeout" {
		t.Errorf("error = %s, want States.Timeout", aws.ToString(done.Error))
	}
	names, _ := e.taskEvents(t, execARN)
	if got, want := strings.Join(names, ","), "TaskScheduled,TaskStarted,TaskSubmitted,TaskTimedOut"; got != want {
		t.Errorf("task events = %s, want %s", got, want)
	}
	var timedOut *types.TaskTimedOut
	if _, err := e.client.SendTaskHeartbeat(t.Context(), &awssfn.SendTaskHeartbeatInput{TaskToken: token}); !errors.As(err, &timedOut) {
		t.Errorf("late heartbeat = %v, want TaskTimedOut", err)
	}
}

// The TimeoutSeconds and HeartbeatSeconds of an activity task count from
// ActivityStarted, when a worker takes the task, not from its scheduling.
func TestSDKActivityClocksStartWhenAWorkerTakesTheTask(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	act, err := e.client.CreateActivity(ctx, &awssfn.CreateActivityInput{Name: aws.String("slow")})
	if err != nil {
		t.Fatal(err)
	}
	arn := e.create(t, "act", `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"`+aws.ToString(act.ActivityArn)+`",
	  "TimeoutSeconds":20,"HeartbeatSeconds":5,"End":true}}}`)
	execARN := e.startExec(t, arn, `{}`)
	waitForEvent(t, e, execARN, types.HistoryEventTypeActivityScheduled)

	e.advance(time.Hour) // nobody has taken the task: no clock runs
	time.Sleep(60 * time.Millisecond)
	if out := e.wait(t, execARN, types.ExecutionStatusRunning); out.StopDate != nil {
		t.Fatalf("the task timed out before it started: %+v", out)
	}
	task, err := e.client.GetActivityTask(ctx, &awssfn.GetActivityTaskInput{ActivityArn: act.ActivityArn})
	if err != nil || task.TaskToken == nil {
		t.Fatalf("GetActivityTask = %+v, %v", task, err)
	}
	e.advance(4 * time.Second)
	if _, err := e.client.SendTaskHeartbeat(ctx, &awssfn.SendTaskHeartbeatInput{TaskToken: task.TaskToken}); err != nil {
		t.Fatalf("heartbeat 4 s after the start: %v", err)
	}
	e.advance(6 * time.Second) // 6 s without a heartbeat
	done := e.wait(t, execARN, types.ExecutionStatusFailed)
	if aws.ToString(done.Error) != "States.Timeout" {
		t.Errorf("error = %s", aws.ToString(done.Error))
	}
	var timedOut bool
	for _, ev := range e.history(t, execARN) {
		timedOut = timedOut || ev.Type == types.HistoryEventTypeActivityTimedOut
	}
	if !timedOut {
		t.Error("no ActivityTimedOut event")
	}
}
