package sfn

import (
	"strings"
	"testing"
	"time"
)

const parallelMachine = `{
  "StartAt": "Both",
  "States": {
    "Both": {
      "Type": "Parallel",
      "InputPath": "$.in",
      "Parameters": {"n.$": "$.n"},
      "Branches": [
        {"StartAt": "Slow", "States": {
          "Slow": {"Type": "Wait", "Seconds": 10, "Next": "Double"},
          "Double": {"Type": "Pass", "Parameters": {"branch": "slow", "n.$": "$.n"}, "End": true}}},
        {"StartAt": "Fast", "States": {
          "Fast": {"Type": "Pass", "Result": "fast", "End": true}}}
      ],
      "ResultSelector": {"first.$": "$[0]", "second.$": "$[1]"},
      "ResultPath": "$.out",
      "Next": "Done"
    },
    "Done": {"Type": "Succeed"}
  }
}`

func TestParallelOutputIsInBranchOrder(t *testing.T) {
	f := newFixture(t)
	arn := f.start(t, parallelMachine, `{"in":{"n":7}}`)
	f.waitEvent(t, arn, "WaitStateEntered")
	settle()
	f.advance(10 * time.Second)
	v := f.waitStatus(t, arn, statusSucceeded)
	want := `{"in":{"n":7},"out":{"first":{"branch":"slow","n":7},"second":"fast"}}`
	if v.output != want {
		t.Errorf("output = %s, want %s", v.output, want)
	}
	var types []string
	for _, ev := range v.history {
		types = append(types, ev.typ)
	}
	got := strings.Join(types, " ")
	for _, want := range []string{"ParallelStateEntered ParallelStateStarted", "ParallelStateSucceeded ParallelStateExited"} {
		if !strings.Contains(got, want) {
			t.Errorf("history %s lacks %s", got, want)
		}
	}
}

func TestParallelFailingBranchStopsTheOthers(t *testing.T) {
	f := newFixture(t)
	def := `{
	  "StartAt": "Both",
	  "States": {
	    "Both": {
	      "Type": "Parallel",
	      "Branches": [
	        {"StartAt": "Hang", "States": {"Hang": {"Type": "Task", "Resource": "arn:aws:states:::sqs:sendMessage.waitForTaskToken",
	          "Parameters": {"Token.$": "$$.Task.Token"}, "End": true}}},
	        {"StartAt": "Later", "States": {"Later": {"Type": "Wait", "Seconds": 1, "Next": "Boom"},
	          "Boom": {"Type": "Fail", "Error": "Boom", "Cause": "kaput"}}}
	      ],
	      "Retry": [{"ErrorEquals": ["Boom"], "IntervalSeconds": 5, "MaxAttempts": 1}],
	      "Catch": [{"ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "Caught"}],
	      "End": true
	    },
	    "Caught": {"Type": "Pass", "End": true}
	  }
	}`
	f.rec.result = `{}`
	arn := f.start(t, def, `{"k":1}`)
	eventually(t, "the first call", func() bool { return f.rec.count() == 1 })
	settle()
	f.advance(time.Second)
	f.waitEvent(t, arn, "ParallelStateFailed")
	settle()
	f.advance(5 * time.Second)
	eventually(t, "the second call", func() bool { return f.rec.count() == 2 })
	settle()
	f.advance(time.Second)
	v := f.waitStatus(t, arn, statusSucceeded)
	if want := `{"error":{"Cause":"kaput","Error":"Boom"},"k":1}`; v.output != want {
		t.Errorf("output = %s, want %s", v.output, want)
	}
	if n := countEvents(v, "ParallelStateStarted"); n != 2 {
		t.Errorf("ParallelStateStarted %d times, want 2 (one retry)", n)
	}
	if n := countEvents(v, "ParallelStateFailed"); n != 2 {
		t.Errorf("ParallelStateFailed %d times, want 2", n)
	}
	if n := countEvents(v, "TaskSucceeded"); n != 0 {
		t.Errorf("the waiting branch went on: %d TaskSucceeded", n)
	}
	// The tokens of the stopped branch are dead.
	if err := f.svc.sendTaskSuccess(tokenOf(t, f.rec.call(0)), `{}`); err == nil {
		t.Error("the token of a stopped branch still works")
	}
}

func TestParallelUncaughtFailureFailsTheExecution(t *testing.T) {
	f := newFixture(t)
	def := `{"StartAt":"P","States":{"P":{"Type":"Parallel","End":true,"Branches":[
	  {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}},
	  {"StartAt":"B","States":{"B":{"Type":"Fail","Error":"Nope","Cause":"c"}}}]}}}`
	v := f.waitStatus(t, f.start(t, def, `{}`), statusFailed)
	if v.errName != "Nope" || v.cause != "c" {
		t.Errorf("error = %s / %s", v.errName, v.cause)
	}
}

func TestStopAbortsTheBranches(t *testing.T) {
	f := newFixture(t)
	def := `{"StartAt":"P","States":{"P":{"Type":"Parallel","End":true,"Branches":[
	  {"StartAt":"A","States":{"A":{"Type":"Wait","Seconds":100,"End":true}}},
	  {"StartAt":"B","States":{"B":{"Type":"Wait","Seconds":100,"End":true}}}]}}}`
	arn := f.start(t, def, `{}`)
	eventually(t, "both waits", func() bool { return countEvents(f.view(t, arn), "WaitStateEntered") == 2 })
	if _, err := f.svc.stopExecution(arn, "", ""); err != nil {
		t.Fatal(err)
	}
	v := f.waitStatus(t, arn, statusAborted)
	settle()
	if after := f.view(t, arn); len(after.history) != len(v.history) {
		t.Errorf("history grew after the stop")
	}
}

func TestNestedParallel(t *testing.T) {
	f := newFixture(t)
	def := `{"StartAt":"Outer","States":{"Outer":{"Type":"Parallel","End":true,"Branches":[
	  {"StartAt":"Inner","States":{"Inner":{"Type":"Parallel","End":true,"Branches":[
	    {"StartAt":"X","States":{"X":{"Type":"Pass","Result":1,"End":true}}},
	    {"StartAt":"Y","States":{"Y":{"Type":"Pass","Result":2,"End":true}}}]}}},
	  {"StartAt":"Z","States":{"Z":{"Type":"Pass","Result":3,"End":true}}}]}}}`
	v := f.waitStatus(t, f.start(t, def, `{}`), statusSucceeded)
	if v.output != `[[1,2],3]` {
		t.Errorf("output = %s", v.output)
	}
}
