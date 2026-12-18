package server

import (
	"testing"

	"github.com/stratus-emulator/stratus/internal/scheduler"
)

func TestSchedulerKeepsItsSchedulesAcrossARestart(t *testing.T) {
	dir := t.TempDir()
	first := newStateServer(t, dir, eventsStateManifest)
	if _, err := first.schedules.CreateScheduleGroup("jobs", nil); err != nil {
		t.Fatal(err)
	}
	spec := scheduler.Spec{
		ScheduleExpression: "rate(1 hour)", FlexibleTimeWindow: scheduler.FlexibleTimeWindow{Mode: "OFF"},
		Target: scheduler.Target{Arn: first.identity.ARN("sqs", "audit"), RoleArn: "arn:aws:iam::000000000000:role/r", Input: "tick"},
	}
	if _, err := first.schedules.CreateSchedule("hourly", "jobs", spec); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	second := newStateServer(t, dir, eventsStateManifest)
	defer func() { _ = second.Close() }()
	if _, err := second.schedules.GetSchedule("hourly", "jobs"); err != nil {
		t.Fatalf("the schedule is gone after a restart: %v", err)
	}
	if n := second.FireSchedules(); n != 1 {
		t.Fatalf("FireSchedules = %d, want 1", n)
	}
	if got := receiveBodies(t, second, "audit"); len(got) != 1 || got[0] != "tick" {
		t.Errorf("audit got %v, want the schedule's input", got)
	}
	if err := second.Reset(); err != nil {
		t.Fatal(err)
	}
	if _, err := second.schedules.GetSchedule("hourly", "jobs"); err == nil {
		t.Errorf("the schedule survived a reset")
	}
}
