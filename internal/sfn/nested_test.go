package sfn

import (
	"strings"
	"testing"
	"time"
)

func TestStoppingAParentStopsItsSyncChild(t *testing.T) {
	f := newFixture(t)
	if err := f.svc.CreateStateMachine("child", `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":100,"End":true}}}`); err != nil {
		t.Fatal(err)
	}
	parent := f.start(t, `{"StartAt":"S","States":{"S":{"Type":"Task","Resource":"arn:aws:states:::states:startExecution.sync",
	  "Parameters":{"StateMachineArn":"`+f.svc.StateMachineARN("child")+`","Name":"kid"},"End":true}}}`, `{}`)
	childARN := f.svc.executionARN("child", "kid")
	eventually(t, "the child", func() bool {
		v, err := f.svc.describeExecution(childARN)
		return err == nil && hasEvent(v, "WaitStateEntered")
	})
	if _, err := f.svc.stopExecution(parent, "", ""); err != nil {
		t.Fatal(err)
	}
	f.waitStatus(t, childARN, statusAborted)
}

func TestSyncChildTimesOutWithItsTask(t *testing.T) {
	f := newFixture(t)
	if err := f.svc.CreateStateMachine("child", `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":100,"End":true}}}`); err != nil {
		t.Fatal(err)
	}
	parent := f.start(t, `{"StartAt":"S","States":{"S":{"Type":"Task","Resource":"arn:aws:states:::states:startExecution.sync:2",
	  "TimeoutSeconds":10,"Parameters":{"StateMachineArn":"`+f.svc.StateMachineARN("child")+`","Name":"kid","Input":"{\"a\":1}"},"End":true}}}`, `{}`)
	childARN := f.svc.executionARN("child", "kid")
	eventually(t, "the child", func() bool {
		v, err := f.svc.describeExecution(childARN)
		return err == nil && hasEvent(v, "WaitStateEntered")
	})
	if v := f.view(t, childARN); v.input != `{"a":1}` {
		t.Errorf("a string Input is the input's text: %s", v.input)
	}
	settle()
	f.advance(10 * time.Second)
	if v := f.waitStatus(t, parent, statusFailed); v.errName != errTimeout {
		t.Errorf("parent error = %s", v.errName)
	}
	f.waitStatus(t, childARN, statusAborted)
}

func TestStartExecutionErrors(t *testing.T) {
	f := newFixture(t)
	v := f.waitStatus(t, f.start(t, `{"StartAt":"S","States":{"S":{"Type":"Task","Resource":"arn:aws:states:::states:startExecution",
	  "Parameters":{"StateMachineArn":"`+f.svc.StateMachineARN("nope")+`"},"End":true}}}`, `{}`), statusFailed)
	if v.errName != "StepFunctions.StateMachineDoesNotExistException" || !strings.Contains(v.cause, "nope") {
		t.Errorf("error = %s: %s", v.errName, v.cause)
	}
}
