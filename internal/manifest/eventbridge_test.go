package manifest

import (
	"strings"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/events"
	"github.com/stratus-emulator/stratus/internal/sqs"
)

const eventBridgeManifest = `
sqs:
  queues:
    - name: billing
    - name: dlq
    - name: orders.fifo
eventBridge:
  persistence: false
  buses:
    - name: orders
      description: order events
      persistence: true
      rules:
        - name: placed
          eventPattern: {source: [orders], detail-type: [OrderPlaced], detail: {total: [{numeric: [">", 100]}]}}
          targets:
            - {queue: billing, inputPath: $.detail, deadLetterQueue: dlq}
            - {id: ordered, queue: orders.fifo, messageGroupId: orders}
            - {id: lambda, arn: "arn:aws:lambda:eu-central-1:000000000000:function:f", input: {fixed: true}}
    - name: default
      rules:
        - {name: nightly, schedule: "cron(0 2 * * ? *)", state: DISABLED, targets: [{bus: orders}]}
`

func TestEventBridgeManifest(t *testing.T) {
	m, err := Parse([]byte(eventBridgeManifest))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	c := clock.NewFake(time.Unix(0, 0))
	bus := events.New(identity, c)
	queues := sqs.New(identity, c)
	if err := m.applyQueues(identity, queues); err != nil {
		t.Fatal(err)
	}
	for range 2 { // applying again, over what exists, changes nothing
		if err := m.EventBridge.apply(identity, bus); err != nil {
			t.Fatalf("apply: %v", err)
		}
	}
	info, err := bus.DescribeEventBus("orders")
	if err != nil || info.Description != "order events" {
		t.Fatalf("DescribeEventBus = %+v, %v", info, err)
	}
	rule, err := bus.DescribeRule("orders", "placed")
	if err != nil || rule.EventPattern != `{"detail":{"total":[{"numeric":[">",100]}]},"detail-type":["OrderPlaced"],"source":["orders"]}` {
		t.Fatalf("DescribeRule = %+v, %v", rule, err)
	}
	targets, err := bus.Targets("orders", "placed")
	if err != nil || len(targets) != 3 {
		t.Fatalf("Targets = %+v, %v", targets, err)
	}
	if targets[0].ID != "billing" || targets[0].Arn != identity.ARN("sqs", "billing") || targets[0].DeadLetterConfig.Arn != identity.ARN("sqs", "dlq") ||
		targets[1].SqsParameters.MessageGroupID != "orders" || targets[2].Input != `{"fixed":true}` {
		t.Fatalf("Targets = %+v", targets)
	}
	nightly, err := bus.DescribeRule("default", "nightly")
	if err != nil || nightly.State != "DISABLED" || nightly.ScheduleExpression != "cron(0 2 * * ? *)" {
		t.Fatalf("nightly = %+v, %v", nightly, err)
	}
	p := m.PersistenceFor(true)
	if !p.Keeps(ServiceEventBridge, "orders") || p.Keeps(ServiceEventBridge, "default") {
		t.Fatalf("persistence: orders %v, default %v", p.Keeps(ServiceEventBridge, "orders"), p.Keeps(ServiceEventBridge, "default"))
	}
}

func TestEventBridgeManifestRejects(t *testing.T) {
	base := "sqs:\n  queues: [{name: q}, {name: q.fifo}]\neventBridge:\n  buses:\n"
	cases := map[string]string{
		"an unknown key":                  "    - {name: b, colour: red}\n",
		"a bus declared twice":            "    - {name: b}\n    - {name: b}\n",
		"a rule without pattern":          "    - {name: b, rules: [{name: r}]}\n",
		"an invalid pattern":              "    - {name: b, rules: [{name: r, eventPattern: {source: aws}}]}\n",
		"an invalid pattern string":       "    - {name: b, rules: [{name: r, eventPattern: '{\"source\": [{\"wildcard\": \"a**\"}]}'}]}\n",
		"a schedule on a custom bus":      "    - {name: b, rules: [{name: r, schedule: rate(1 hour)}]}\n",
		"an invalid schedule":             "    - {name: default, rules: [{name: r, schedule: rate(1 hours)}]}\n",
		"an undeclared queue":             "    - {name: b, rules: [{name: r, eventPattern: {source: [x]}, targets: [{queue: nope}]}]}\n",
		"an undeclared topic":             "    - {name: b, rules: [{name: r, eventPattern: {source: [x]}, targets: [{topic: nope}]}]}\n",
		"an undeclared state machine":     "    - {name: b, rules: [{name: r, eventPattern: {source: [x]}, targets: [{stateMachine: nope}]}]}\n",
		"an undeclared stream":            "    - {name: b, rules: [{name: r, eventPattern: {source: [x]}, targets: [{stream: nope}]}]}\n",
		"an undeclared bus":               "    - {name: b, rules: [{name: r, eventPattern: {source: [x]}, targets: [{bus: nope}]}]}\n",
		"two kinds of target":             "    - {name: b, rules: [{name: r, eventPattern: {source: [x]}, targets: [{queue: q, bus: b}]}]}\n",
		"a FIFO queue without group":      "    - {name: b, rules: [{name: r, eventPattern: {source: [x]}, targets: [{queue: q.fifo}]}]}\n",
		"an arn without id":               "    - {name: b, rules: [{name: r, eventPattern: {source: [x]}, targets: [{arn: 'arn:aws:logs:eu-central-1:000000000000:log-group:g'}]}]}\n",
		"two inputs":                      "    - {name: b, rules: [{name: r, eventPattern: {source: [x]}, targets: [{queue: q, input: '{}', inputPath: $.detail}]}]}\n",
		"a duplicate target id":           "    - {name: b, rules: [{name: r, eventPattern: {source: [x]}, targets: [{queue: q}, {queue: q}]}]}\n",
		"an undeclared dead-letter queue": "    - {name: b, rules: [{name: r, eventPattern: {source: [x]}, targets: [{queue: q, deadLetterQueue: nope}]}]}\n",
		"an invalid state":                "    - {name: b, rules: [{name: r, state: ON, eventPattern: {source: [x]}}]}\n",
	}
	for name, buses := range cases {
		if _, err := Parse([]byte(base + buses)); err == nil {
			t.Errorf("%s: Parse succeeded", name)
		} else if !strings.Contains(err.Error(), "eventBridge") && !strings.Contains(err.Error(), "colour") {
			t.Errorf("%s: %v does not say where", name, err)
		}
	}
}
