package sfn

import (
	"context"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

func activityMachine(arn, extra string) string {
	return `{"StartAt": "Work", "States": {"Work": {"Type": "Task", "Resource": "` + arn + `"` + extra + `, "End": true}}}`
}

// poll takes the activity's next task without the long wait.
func poll(t *testing.T, s *Service, arn string) (string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	token, input, err := s.getActivityTask(ctx, arn, "worker")
	if err != nil {
		t.Fatalf("getActivityTask: %v", err)
	}
	return token, input
}

func TestAnActivityTaskTimesOutWithoutAHeartbeat(t *testing.T) {
	f := newFixture(t)
	a, err := f.svc.createActivity("slow", nil)
	if err != nil {
		t.Fatal(err)
	}
	arn := f.start(t, activityMachine(a.arn, `, "HeartbeatSeconds": 5, "Retry": [{"ErrorEquals": ["States.Timeout"], "MaxAttempts": 0}]`), `{}`)
	if token, _ := poll(t, f.svc, a.arn); token == "" {
		t.Fatal("no task")
	}
	f.advance(6 * time.Second)
	v := f.waitStatus(t, arn, statusFailed)
	if v.errName != errTimeout || !hasEvent(v, "ActivityTimedOut") || !hasEvent(v, "ActivityStarted") {
		t.Errorf("error = %s, events = %v", v.errName, v.history)
	}
}

func TestAWorkerFailureFailsTheActivityTask(t *testing.T) {
	f := newFixture(t)
	a, _ := f.svc.createActivity("flaky", nil)
	arn := f.start(t, activityMachine(a.arn, ``), `{"x":1}`)
	token, input := poll(t, f.svc, a.arn)
	if input != `{"x":1}` {
		t.Errorf("input = %s", input)
	}
	if err := f.svc.sendTaskFailure(token, "Worker.Broke", "it broke"); err != nil {
		t.Fatal(err)
	}
	v := f.waitStatus(t, arn, statusFailed)
	if v.errName != "Worker.Broke" || !hasEvent(v, "ActivityFailed") {
		t.Errorf("error = %s", v.errName)
	}
}

func TestAnAbortedExecutionsActivityTaskIsNotHandedOut(t *testing.T) {
	f := newFixture(t)
	a, _ := f.svc.createActivity("gone", nil)
	arn := f.start(t, activityMachine(a.arn, ``), `{}`)
	f.waitEvent(t, arn, "ActivityScheduled")
	if _, err := f.svc.stopExecution(arn, "", ""); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if token, _, err := f.svc.getActivityTask(ctx, a.arn, ""); token != "" || err != nil {
		t.Errorf("token %q, err %v: the stopped execution's task was handed out", token, err)
	}
}

func TestDeletingAnActivityEndsItsPolls(t *testing.T) {
	f := newFixture(t)
	a, _ := f.svc.createActivity("bye", nil)
	got := make(chan error, 1)
	go func() {
		_, _, err := f.svc.getActivityTask(t.Context(), a.arn, "")
		got <- err
	}()
	time.Sleep(20 * time.Millisecond)
	if err := f.svc.deleteActivity(a.arn); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-got:
		if !hasCode(err, "ActivityDoesNotExist") {
			t.Errorf("poll of a deleted activity: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the poll did not end")
	}
}

func TestActivitiesAndTagsSurviveARestore(t *testing.T) {
	f := newFixture(t)
	a, err := f.svc.createActivity("kept", []tag{{Key: "k", Value: "v"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.svc.CreateStateMachine("m", activityMachine(a.arn, ``)); err != nil {
		t.Fatal(err)
	}
	if err := f.svc.tagResource(f.svc.StateMachineARN("m"), []tag{{Key: "team", Value: "ops"}}); err != nil {
		t.Fatal(err)
	}
	data, err := f.svc.Snapshot(nil)
	if err != nil {
		t.Fatal(err)
	}
	next := New(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}, f.clk)
	t.Cleanup(next.Reset)
	if err := next.Restore(data, nil); err != nil {
		t.Fatal(err)
	}
	if got, err := next.describeActivity(a.arn); err != nil || !got.created.Equal(a.created) {
		t.Errorf("activity after Restore: %+v, %v", got, err)
	}
	if tags, err := next.listTags(a.arn); err != nil || len(tags) != 1 || tags[0] != (tag{Key: "k", Value: "v"}) {
		t.Errorf("activity tags after Restore: %v, %v", tags, err)
	}
	if tags, err := next.listTags(next.StateMachineARN("m")); err != nil || len(tags) != 1 || tags[0].Value != "ops" {
		t.Errorf("machine tags after Restore: %v, %v", tags, err)
	}
}
