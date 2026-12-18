package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/clock"

	"github.com/stratus-emulator/stratus/internal/events"
	"github.com/stratus-emulator/stratus/internal/manifest"
)

const eventsStateManifest = `
sqs:
  queues:
    - name: billing
    - name: audit
eventBridge:
  buses:
    - name: orders
      rules:
        - name: placed
          eventPattern: {source: [shop]}
          targets: [{queue: billing}]
    - name: scratch
      persistence: false
`

func TestEventBridgeKeepsItsBusesAcrossARestart(t *testing.T) {
	dir := t.TempDir()
	first := newStateServer(t, dir, eventsStateManifest)
	bus := first.targets.EventBridge
	// A rule and a target added through the API, and a bus that is not kept.
	if _, err := bus.PutRule(events.RuleSpec{Name: "audit", EventBusName: "orders", EventPattern: `{"source":["shop"]}`}); err != nil {
		t.Fatal(err)
	}
	if _, err := bus.PutTargets("orders", "audit", []events.Target{{ID: "a", Arn: first.identity.ARN("sqs", "audit")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := bus.PutRule(events.RuleSpec{Name: "temp", EventBusName: "scratch", EventPattern: `{"source":["x"]}`}); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	second := newStateServer(t, dir, eventsStateManifest)
	defer func() { _ = second.Close() }()
	if _, err := second.targets.EventBridge.DescribeRule("orders", "audit"); err != nil {
		t.Fatalf("the rule added through the API is gone after a restart: %v", err)
	}
	if _, err := second.targets.EventBridge.DescribeRule("scratch", "temp"); err == nil {
		t.Fatalf("the rule of a bus that is not kept survived a restart")
	}
	res, err := second.targets.EventBridge.PutEvents([]events.Entry{{EventBusName: "orders", Source: "shop", DetailType: "A", Detail: "{}"}})
	if err != nil || res.FailedEntryCount != 0 {
		t.Fatalf("PutEvents = %+v, %v", res, err)
	}
	for _, q := range []string{"billing", "audit"} {
		if got := receiveBodies(t, second, q); len(got) != 1 {
			t.Errorf("%s after a restart got %v, want the event", q, got)
		}
	}
}

func TestFireSchedulesEndpoint(t *testing.T) {
	m, err := manifest.Parse([]byte(`
sqs:
  queues: [{name: ticks}]
eventBridge:
  buses:
    - name: default
      rules:
        - {name: a, schedule: rate(1 day), targets: [{queue: ticks}]}
        - {name: b, schedule: "cron(0 12 * * ? *)", targets: [{queue: ticks}]}
        - {name: off, schedule: rate(1 day), state: DISABLED, targets: [{queue: ticks}]}
`))
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{Manifest: m, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/_stratus/fire-schedules", nil))
	var out struct{ Fired int }
	if err := json.Unmarshal(rec.Body.Bytes(), &out); rec.Code != http.StatusOK || err != nil || out.Fired != 2 {
		t.Fatalf("POST /_stratus/fire-schedules = %d %s", rec.Code, rec.Body)
	}
	if got := receiveBodies(t, s, "ticks"); len(got) != 2 || !strings.Contains(got[0], `"Scheduled Event"`) {
		t.Fatalf("ticks got %v", got)
	}
	rec = httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/_stratus/fire-schedules?rule=nope", nil))
	if strings.TrimSpace(rec.Body.String()) != `{"fired":0}` {
		t.Fatalf("fire-schedules?rule=nope = %s", rec.Body)
	}
}

func TestScheduleIntervalFiresDueRules(t *testing.T) {
	m, err := manifest.Parse([]byte(`
sqs:
  queues: [{name: ticks}]
eventBridge:
  buses:
    - name: default
      rules:
        - {name: every-five, schedule: rate(5 minutes), targets: [{queue: ticks}]}
`))
	if err != nil {
		t.Fatal(err)
	}
	c := clock.NewFake(time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC))
	s, err := New(Config{Manifest: m, DataDir: t.TempDir(), Clock: c, ScheduleInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	c.Advance(5 * time.Minute)
	deadline := time.Now().Add(30 * time.Second)
	var got []string
	for len(got) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the due rule did not fire")
		}
		time.Sleep(10 * time.Millisecond)
		got = receiveBodies(t, s, "ticks")
	}
	if len(got) != 1 || !strings.Contains(got[0], `"time":"2026-12-18T10:05:00Z"`) {
		t.Fatalf("ticks got %v", got)
	}
}
