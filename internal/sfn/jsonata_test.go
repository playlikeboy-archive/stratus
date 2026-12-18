package sfn

import (
	"strings"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

func TestJSONataMachine(t *testing.T) {
	f := newFixture(t)
	f.rec.result = `{"MessageId":"m-9"}`
	def := `{
	  "QueryLanguage": "JSONata",
	  "StartAt": "Prepare",
	  "States": {
	    "Prepare": {"Type": "Pass",
	      "Assign": {"total": "{% $sum($states.input.orders.amount) %}", "shop": "{% $states.input.shop %}"},
	      "Output": {"orders": "{% $states.input.orders[amount > 1] %}", "name": "{% $states.context.Execution.Name %}"},
	      "Next": "Big?"},
	    "Big?": {"Type": "Choice", "Choices": [
	        {"Condition": "{% $total > 10 %}", "Next": "Send", "Assign": {"size": "big"}}],
	      "Default": "Done", "Assign": {"size": "small"}},
	    "Send": {"Type": "Task", "Resource": "arn:aws:states:::sqs:sendMessage",
	      "Arguments": {"QueueUrl": "q", "MessageBody": "{% $shop & ':' & $string($total) %}"},
	      "Output": {"id": "{% $states.result.MessageId %}", "orders": "{% $count($states.input.orders) %}", "size": "{% $size %}"},
	      "Assign": {"sent": "{% $states.result.MessageId %}"},
	      "Next": "Each"},
	    "Each": {"Type": "Map", "Items": "{% $range(1, 3, 1) %}",
	      "ItemSelector": {"n": "{% $states.context.Map.Item.Value %}", "at": "{% $states.context.Map.Item.Index %}", "sent": "{% $sent %}"},
	      "ItemProcessor": {"StartAt": "Square", "States": {"Square": {"Type": "Pass", "Output": "{% $states.input.n * $states.input.n %}", "End": true}}},
	      "Output": "{% $states.result %}", "Next": "Both"},
	    "Both": {"Type": "Parallel", "Arguments": {"xs": "{% $states.input %}"},
	      "Branches": [
	        {"StartAt": "Sum", "States": {"Sum": {"Type": "Pass", "Output": "{% $sum($states.input.xs) %}", "End": true}}},
	        {"StartAt": "Parts", "States": {"Parts": {"Type": "Pass", "Output": "{% $partition($states.input.xs, 2) %}", "End": true}}}],
	      "Next": "Done"},
	    "Done": {"Type": "Succeed", "Output": {"result": "{% $states.input %}", "size": "{% $size %}",
	      "hash": "{% $hash('hello', 'SHA-256') %}", "parsed": "{% $parse('{\"a\":[1]}') %}", "seeded": "{% $random(7) = $random(7) %}"}}
	  }
	}`
	v := f.waitStatus(t, f.start(t, def, `{"shop":"s1","orders":[{"amount":1},{"amount":5},{"amount":7}]}`), statusSucceeded)
	want := `{"hash":"2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824","parsed":{"a":[1]},"result":[14,[[1,4],[9]]],"seeded":true,"size":"big"}`
	if v.output != want {
		t.Errorf("output = %s\nwant     %s", v.output, want)
	}
	if got := f.rec.call(0); got != `{"MessageBody":"s1:13","QueueUrl":"q"}` {
		t.Errorf("arguments = %s", got)
	}
	var exited string
	for _, ev := range v.history {
		if ev.typ == "PassStateExited" && ev.details["name"] == "Prepare" {
			exited = encodeJSON(ev.details)
		}
	}
	if !strings.Contains(exited, `"assignedVariables":{"shop":"\"s1\"","total":"13"}`) {
		t.Errorf("Prepare exited with %s", exited)
	}
}

func TestJSONataCatchAndErrors(t *testing.T) {
	tests := []struct {
		name, states, status, out, err string
	}{
		{"catch output", `"T": {"Type": "Task", "Resource": "arn:aws:states:::sqs:sendMessage",
		   "Catch": [{"ErrorEquals": ["Boom"], "Next": "C", "Output": {"why": "{% $states.errorOutput.Cause %}", "in": "{% $states.input.k %}"},
		     "Assign": {"failed": true}}], "End": true},
		 "C": {"Type": "Pass", "Output": {"got": "{% $states.input %}", "failed": "{% $failed %}"}, "End": true}`,
			statusSucceeded, `{"failed":true,"got":{"in":1,"why":"kaput"}}`, ""},
		{"catch default output", `"T": {"Type": "Task", "Resource": "arn:aws:states:::sqs:sendMessage",
		   "Catch": [{"ErrorEquals": ["States.ALL"], "Next": "C"}], "End": true},
		 "C": {"Type": "Succeed"}`, statusSucceeded, `{"Cause":"kaput","Error":"Boom"}`, ""},
		{"undefined output", `"P": {"Type": "Pass", "Output": "{% $states.input.nope %}", "End": true}`, statusFailed, "", errQueryEvaluation},
		{"runtime error", `"P": {"Type": "Pass", "Output": "{% $states.input.k + 'a' %}", "End": true}`, statusFailed, "", errQueryEvaluation},
		{"eval refused", `"P": {"Type": "Pass", "Output": "{% $eval('1') %}", "End": true}`, statusFailed, "", errQueryEvaluation},
		{"condition not boolean", `"C": {"Type": "Choice", "Choices": [{"Condition": "{% $states.input.k %}", "Next": "S"}]}, "S": {"Type": "Succeed"}`,
			statusFailed, "", errQueryEvaluation},
		{"fail from expressions", `"F": {"Type": "Fail", "Error": "{% 'E' & $string($states.input.k) %}", "Cause": "{% 'because' %}"}`,
			statusFailed, "", "E1"},
		{"catch query error", `"P": {"Type": "Pass", "Output": "{% $states.input.nope %}", "End": true}`, statusFailed, "", errQueryEvaluation},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			f.rec.failed = func(int) error { return &IntegrationError{Name: "Boom", Cause: "kaput"} }
			first := tt.states[1 : strings.Index(tt.states[1:], `"`)+1]
			def := `{"QueryLanguage":"JSONata","StartAt":"` + first + `","States":{` + tt.states + `}}`
			v := f.waitStatus(t, f.start(t, def, `{"k":1}`), tt.status)
			if v.output != tt.out || v.errName != tt.err {
				t.Errorf("output = %s, error = %s (%s)", v.output, v.errName, v.cause)
			}
		})
	}
}

func TestJSONataWaitAndTimers(t *testing.T) {
	f := newFixture(t)
	def := `{"QueryLanguage":"JSONata","StartAt":"W","States":{
	  "W":{"Type":"Wait","Seconds":"{% $states.input.delay * 2 %}","Next":"T"},
	  "T":{"Type":"Task","Resource":"arn:aws:states:::sqs:sendMessage.waitForTaskToken","TimeoutSeconds":"{% $states.input.delay %}",
	    "Arguments":{"Token":"{% $states.context.Task.Token %}"},"End":true}}}`
	arn := f.start(t, def, `{"delay":5}`)
	f.waitEvent(t, arn, "WaitStateEntered")
	settle()
	f.advance(9 * time.Second)
	settle()
	if f.rec.count() != 0 {
		t.Fatal("the wait ended early")
	}
	f.advance(time.Second)
	eventually(t, "the task", func() bool { return f.rec.count() == 1 })
	tokenOf(t, f.rec.call(0))
	settle()
	f.advance(5 * time.Second)
	if v := f.waitStatus(t, arn, statusFailed); v.errName != errTimeout {
		t.Errorf("error = %s", v.errName)
	}
}

func TestJSONataStateInAJSONPathMachine(t *testing.T) {
	f := newFixture(t)
	def := `{"StartAt":"A","States":{
	  "A":{"Type":"Pass","Parameters":{"x.$":"$.x"},"Assign":{"y.$":"$.x"},"Next":"B"},
	  "B":{"Type":"Pass","QueryLanguage":"JSONata","Output":{"sum":"{% $states.input.x + $y %}"},"End":true}}}`
	if v := f.waitStatus(t, f.start(t, def, `{"x":2}`), statusSucceeded); v.output != `{"sum":4}` {
		t.Errorf("output = %s", v.output)
	}
}

func TestJSONPathVariables(t *testing.T) {
	f := newFixture(t)
	def := `{
	  "StartAt": "Set",
	  "States": {
	    "Set": {"Type": "Pass", "Parameters": {"limit.$": "$.limit"}, "Assign": {"limit.$": "$.limit", "fixed": {"k": [1, 2]}},
	      "ResultPath": null, "Next": "Check"},
	    "Check": {"Type": "Choice", "Choices": [{"Variable": "$limit", "NumericGreaterThanPath": "$.value", "Next": "Under",
	      "Assign": {"verdict": "under"}}], "Default": "Over", "Assign": {"verdict": "over"}},
	    "Under": {"Type": "Pass", "Parameters": {"v.$": "$verdict", "second.$": "$fixed.k[1]", "len.$": "States.ArrayLength($fixed.k)"},
	      "Next": "Fan"},
	    "Over": {"Type": "Pass", "Parameters": {"v.$": "$verdict"}, "End": true},
	    "Fan": {"Type": "Parallel", "ResultSelector": {"inner.$": "$[0]", "outer.$": "$verdict"},
	      "Branches": [{"StartAt": "Inner", "States": {
	        "Inner": {"Type": "Pass", "Assign": {"verdict": "inner"}, "Next": "Read"},
	        "Read": {"Type": "Pass", "Parameters": {"seen.$": "$verdict", "limit.$": "$limit"}, "End": true}}}],
	      "Assign": {"fan.$": "$.inner.seen"}, "Next": "Last"},
	    "Last": {"Type": "Pass", "Parameters": {"all.$": "$", "verdict.$": "$verdict", "fan.$": "$fan"}, "End": true}
	  }
	}`
	v := f.waitStatus(t, f.start(t, def, `{"limit":10,"value":3}`), statusSucceeded)
	want := `{"all":{"inner":{"limit":10,"seen":"inner"},"outer":"under"},"fan":"inner","verdict":"under"}`
	if v.output != want {
		t.Errorf("output = %s\nwant     %s", v.output, want)
	}
}

func TestJSONPathCatchAssignAndUndefinedVariable(t *testing.T) {
	f := newFixture(t)
	f.rec.failed = func(int) error { return &IntegrationError{Name: "Boom", Cause: "kaput"} }
	def := `{"StartAt":"T","States":{
	  "T":{"Type":"Task","Resource":"arn:aws:states:::sqs:sendMessage","End":true,
	    "Catch":[{"ErrorEquals":["States.ALL"],"Assign":{"why.$":"$.Cause"},"ResultPath":"$.err","Next":"U"}]},
	  "U":{"Type":"Pass","Parameters":{"why.$":"$why","nope.$":"$missing"},"End":true}}}`
	v := f.waitStatus(t, f.start(t, def, `{}`), statusFailed)
	if v.errName != errRuntime || !strings.Contains(v.cause, "$missing is not defined") {
		t.Errorf("error = %s: %s", v.errName, v.cause)
	}
}

func TestVariablesSurviveARestore(t *testing.T) {
	f := newFixture(t)
	def := `{"StartAt":"Set","States":{
	  "Set":{"Type":"Pass","Assign":{"who.$":"$.who"},"Next":"Hold"},
	  "Hold":{"Type":"Wait","Seconds":10,"Next":"Use"},
	  "Use":{"Type":"Pass","Parameters":{"who.$":"$who"},"End":true}}}`
	arn := f.start(t, def, `{"who":"me"}`)
	f.waitEvent(t, arn, "WaitStateEntered")
	data, err := f.svc.Snapshot(nil)
	if err != nil {
		t.Fatal(err)
	}
	f.svc.Reset()
	next := New(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}, f.clk)
	t.Cleanup(next.Reset)
	if err := next.Restore(data, nil); err != nil {
		t.Fatal(err)
	}
	g := &fixture{svc: next, clk: f.clk, rec: f.rec}
	g.advance(10 * time.Second)
	if v := g.waitStatus(t, arn, statusSucceeded); v.output != `{"who":"me"}` {
		t.Errorf("output = %s", v.output)
	}
}
