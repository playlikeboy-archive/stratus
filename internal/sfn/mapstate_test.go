package sfn

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMapRunsEveryItem(t *testing.T) {
	f := newFixture(t)
	def := `{
	  "StartAt": "Each",
	  "States": {
	    "Each": {
	      "Type": "Map",
	      "ItemsPath": "$.orders",
	      "ItemSelector": {"order.$": "$$.Map.Item.Value", "index.$": "$$.Map.Item.Index", "shop.$": "$.shop"},
	      "MaxConcurrency": 2,
	      "ItemProcessor": {
	        "ProcessorConfig": {"Mode": "INLINE"},
	        "StartAt": "Send",
	        "States": {"Send": {"Type": "Task", "Resource": "arn:aws:states:::sqs:sendMessage",
	          "Parameters": {"MessageBody.$": "States.Format('{}-{}', $.shop, $.order.id)"},
	          "ResultSelector": {"id.$": "$.MessageId"}, "ResultPath": "$.sent", "End": true}}
	      },
	      "ResultSelector": {"count.$": "$[2].index", "all.$": "$"},
	      "ResultPath": "$.results",
	      "End": true
	    }
	  }
	}`
	v := f.waitStatus(t, f.start(t, def, `{"shop":"s1","orders":[{"id":"a"},{"id":"b"},{"id":"c"}]}`), statusSucceeded)
	want := `"results":{"all":[{"index":0,"order":{"id":"a"},"sent":{"id":"m-1"},"shop":"s1"},` +
		`{"index":1,"order":{"id":"b"},"sent":{"id":"m-1"},"shop":"s1"},` +
		`{"index":2,"order":{"id":"c"},"sent":{"id":"m-1"},"shop":"s1"}],"count":2}`
	if !strings.Contains(v.output, want) {
		t.Errorf("output = %s, want it to contain %s", v.output, want)
	}
	if f.rec.count() != 3 {
		t.Errorf("calls = %d", f.rec.count())
	}
	if n := countEvents(v, "MapIterationStarted"); n != 3 {
		t.Errorf("MapIterationStarted = %d", n)
	}
	if n := countEvents(v, "MapIterationSucceeded"); n != 3 {
		t.Errorf("MapIterationSucceeded = %d", n)
	}
	for _, ev := range v.history {
		if ev.typ == "MapStateStarted" && encodeJSON(ev.details) != `{"length":3}` {
			t.Errorf("MapStateStarted details = %s", encodeJSON(ev.details))
		}
	}
	for _, typ := range []string{"MapStateEntered", "MapStateSucceeded", "MapStateExited"} {
		if !hasEvent(v, typ) {
			t.Errorf("no %s", typ)
		}
	}
}

func TestMapLegacyIteratorAndParameters(t *testing.T) {
	f := newFixture(t)
	def := `{"StartAt":"M","States":{"M":{"Type":"Map","Parameters":{"v.$":"$$.Map.Item.Value","i.$":"$$.Map.Item.Index"},
	  "Iterator":{"StartAt":"P","States":{"P":{"Type":"Pass","End":true}}},"End":true}}}`
	v := f.waitStatus(t, f.start(t, def, `["x","y"]`), statusSucceeded)
	if v.output != `[{"i":0,"v":"x"},{"i":1,"v":"y"}]` {
		t.Errorf("output = %s", v.output)
	}
}

func TestMapOfNothing(t *testing.T) {
	f := newFixture(t)
	def := `{"StartAt":"M","States":{"M":{"Type":"Map","ItemsPath":"$.xs","ItemProcessor":{"StartAt":"P","States":{"P":{"Type":"Pass","End":true}}},"End":true}}}`
	if v := f.waitStatus(t, f.start(t, def, `{"xs":[]}`), statusSucceeded); v.output != `[]` {
		t.Errorf("output = %s", v.output)
	}
}

func TestMapItemsMustBeAnArrayOrAnObject(t *testing.T) {
	f := newFixture(t)
	def := `{"StartAt":"M","States":{"M":{"Type":"Map","ItemsPath":"$.xs","ItemProcessor":{"StartAt":"P","States":{"P":{"Type":"Pass","End":true}}},"End":true}}}`
	v := f.waitStatus(t, f.start(t, def, `{"xs":"a"}`), statusFailed)
	if v.errName != errRuntime || !strings.Contains(v.cause, "array") {
		t.Errorf("error = %s / %s", v.errName, v.cause)
	}
}

func TestMapMaxConcurrency(t *testing.T) {
	f := newFixture(t)
	var running, peak atomic.Int32
	release := make(chan struct{})
	f.svc.RegisterIntegration("arn:aws:states:::test:hold", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		n := running.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		<-release
		running.Add(-1)
		return json.RawMessage(`1`), nil
	})
	def := `{"StartAt":"M","States":{"M":{"Type":"Map","MaxConcurrency":2,
	  "ItemProcessor":{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::test:hold","End":true}}},"End":true}}}`
	arn := f.start(t, def, `[1,2,3,4,5]`)
	for range 5 {
		eventually(t, "a call", func() bool { return running.Load() > 0 })
		release <- struct{}{}
	}
	v := f.waitStatus(t, arn, statusSucceeded)
	if v.output != `[1,1,1,1,1]` || peak.Load() != 2 {
		t.Errorf("output = %s, peak concurrency = %d, want 2", v.output, peak.Load())
	}
}

func TestMapFailingIterationFailsTheMap(t *testing.T) {
	f := newFixture(t)
	f.rec.failed = func(n int) error {
		if n == 2 {
			return &IntegrationError{Name: "Bad", Cause: "item"}
		}
		return nil
	}
	def := `{"StartAt":"M","States":{"M":{"Type":"Map","MaxConcurrency":1,
	  "ItemProcessor":{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::sqs:sendMessage","End":true}}},
	  "Catch":[{"ErrorEquals":["Bad"],"Next":"Caught"}],"End":true},
	  "Caught":{"Type":"Pass","End":true}}}`
	v := f.waitStatus(t, f.start(t, def, `[1,2,3]`), statusSucceeded)
	if v.output != `{"Cause":"item","Error":"Bad"}` {
		t.Errorf("output = %s", v.output)
	}
	if f.rec.count() != 2 {
		t.Errorf("calls = %d, want 2: the third item never starts", f.rec.count())
	}
	if !hasEvent(v, "MapIterationFailed") || !hasEvent(v, "MapStateFailed") {
		t.Error("no MapIterationFailed / MapStateFailed")
	}
}

func TestMapToleratedFailures(t *testing.T) {
	def := func(tolerance string) string {
		return `{"StartAt":"M","States":{"M":{"Type":"Map",` + tolerance + `,
		  "ItemProcessor":{"StartAt":"C","States":{
		    "C":{"Type":"Choice","Choices":[{"Variable":"$","NumericGreaterThan":2,"Next":"Bad"}],"Default":"Ok"},
		    "Bad":{"Type":"Fail","Error":"Big","Cause":"too big"},
		    "Ok":{"Type":"Pass","End":true}}},"End":true}}}`
	}
	tests := []struct {
		tolerance, input, status, out, err string
	}{
		{`"ToleratedFailureCount":2`, `[1,3,4]`, statusSucceeded, `[1,{"Cause":"too big","Error":"Big"},{"Cause":"too big","Error":"Big"}]`, ""},
		{`"ToleratedFailureCount":1`, `[1,3,4]`, statusFailed, "", errToleratedFailures},
		{`"ToleratedFailurePercentage":50`, `[1,2,3,4]`, statusSucceeded, `[1,2,{"Cause":"too big","Error":"Big"},{"Cause":"too big","Error":"Big"}]`, ""},
		{`"ToleratedFailurePercentage":49`, `[1,2,3,4]`, statusFailed, "", errToleratedFailures},
		{`"ToleratedFailureCountPath":"$.n","ItemsPath":"$.xs"`, `{"n":0,"xs":[3]}`, statusFailed, "", errToleratedFailures},
	}
	for _, tt := range tests {
		t.Run(tt.tolerance, func(t *testing.T) {
			f := newFixture(t)
			v := f.waitStatus(t, f.start(t, def(tt.tolerance), tt.input), tt.status)
			if v.output != tt.out || v.errName != tt.err {
				t.Errorf("output = %s, error = %s", v.output, v.errName)
			}
		})
	}
}

func TestMapDistributedRunsInline(t *testing.T) {
	f := newFixture(t)
	def := `{"StartAt":"M","States":{"M":{"Type":"Map","Label":"big",
	  "ItemProcessor":{"ProcessorConfig":{"Mode":"DISTRIBUTED","ExecutionType":"EXPRESS"},"StartAt":"P","States":{"P":{"Type":"Pass","End":true}}},
	  "ItemBatcher":{"MaxItemsPerBatch":2,"BatchInput":{"k.$":"$.k"}},"ItemsPath":"$.xs","End":true}}}`
	v := f.waitStatus(t, f.start(t, def, `{"k":"v","xs":[1,2,3]}`), statusSucceeded)
	want := `[{"BatchInput":{"k":"v"},"Items":[1,2]},{"BatchInput":{"k":"v"},"Items":[3]}]`
	if v.output != want {
		t.Errorf("output = %s, want %s", v.output, want)
	}
}

func TestMapInsideParallelIsRaceFree(t *testing.T) {
	f := newFixture(t)
	def := `{"StartAt":"P","States":{"P":{"Type":"Parallel","End":true,"Branches":[
	  {"StartAt":"M1","States":{"M1":{"Type":"Map","ItemProcessor":{"StartAt":"T1","States":{"T1":{"Type":"Task","Resource":"arn:aws:states:::sqs:sendMessage","End":true}}},"End":true}}},
	  {"StartAt":"M2","States":{"M2":{"Type":"Map","ItemProcessor":{"StartAt":"T2","States":{"T2":{"Type":"Task","Resource":"arn:aws:states:::sqs:sendMessage","End":true}}},"End":true}}}]}}}`
	items := strings.Repeat(`1,`, 49) + `1`
	v := f.waitStatus(t, f.start(t, def, `[`+items+`]`), statusSucceeded)
	if f.rec.count() != 100 || countEvents(v, "MapIterationSucceeded") != 100 {
		t.Errorf("calls = %d, iterations = %d", f.rec.count(), countEvents(v, "MapIterationSucceeded"))
	}
	for i, ev := range v.history {
		if ev.id != int64(i)+1 {
			t.Fatalf("event %d has id %d", i, ev.id)
		}
	}
}

func TestMapRetriesAsAWhole(t *testing.T) {
	f := newFixture(t)
	var calls atomic.Int32
	f.rec.failed = func(int) error {
		if calls.Add(1) == 1 {
			return errors.New("first call fails")
		}
		return nil
	}
	def := `{"StartAt":"M","States":{"M":{"Type":"Map","MaxConcurrency":1,
	  "ItemProcessor":{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::sqs:sendMessage","End":true}}},
	  "Retry":[{"ErrorEquals":["States.TaskFailed"],"IntervalSeconds":1}],"End":true}}}`
	arn := f.start(t, def, `[1,2]`)
	f.waitEvent(t, arn, "MapStateFailed")
	settle()
	f.advance(time.Second)
	v := f.waitStatus(t, arn, statusSucceeded)
	if n := countEvents(v, "MapStateStarted"); n != 2 || f.rec.count() != 3 {
		t.Errorf("MapStateStarted = %d, calls = %d", n, f.rec.count())
	}
}
