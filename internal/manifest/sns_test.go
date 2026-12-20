package manifest

import (
	"strings"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/sns"
)

const snsManifest = `
sqs:
  queues:
    - name: billing
    - name: audit
    - name: ledger.fifo
    - name: uploads
sns:
  persistence: false
  topics:
    - name: orders
      displayName: Orders
      maximumMessageSize: 1048576
      persistence: true
      subscriptions:
        - {queue: billing, rawMessageDelivery: true, filterPolicy: {type: [order_placed]}}
        - queue: audit
          filterPolicyScope: MessageBody
          filterPolicy:
            order:
              total: [{numeric: [">", 100]}]
    - name: ledger.fifo
      contentBasedDeduplication: true
      subscriptions:
        - {queue: ledger.fifo}
s3:
  buckets:
    - name: docs
      notifications:
        - {topic: orders, suffix: .pdf}
`

func TestApplyCreatesTopicsAndSubscriptions(t *testing.T) {
	m := mustParse(t, snsManifest)
	targets := newTargets(t)
	targets.SNS = sns.New(identity, clock.NewFake(time.Unix(0, 0)))
	for range 2 { // applying again, as over a restored state, changes nothing
		if err := m.Apply(targets); err != nil {
			t.Fatalf("Apply: %v", err)
		}
	}
	orders := identity.ARN("sns", "orders")
	attrs, err := targets.SNS.TopicAttributes(orders)
	if err != nil || attrs["DisplayName"] != "Orders" || attrs["SubscriptionsConfirmed"] != "2" || attrs["MaximumMessageSize"] != "1048576" {
		t.Fatalf("orders: %v, %v", attrs, err)
	}
	fifo, err := targets.SNS.TopicAttributes(identity.ARN("sns", "ledger.fifo"))
	if err != nil || fifo["FifoTopic"] != "true" || fifo["ContentBasedDeduplication"] != "true" {
		t.Fatalf("ledger.fifo: %v, %v", fifo, err)
	}
	subs, _, err := targets.SNS.ListSubscriptions(orders, "")
	if err != nil || len(subs) != 2 {
		t.Fatalf("subscriptions: %v, %v", subs, err)
	}
	first, _ := targets.SNS.SubscriptionAttributes(subs[0].SubscriptionArn)
	if first["Endpoint"] != identity.ARN("sqs", "billing") || first["RawMessageDelivery"] != "true" || first["FilterPolicy"] != `{"type":["order_placed"]}` {
		t.Fatalf("billing subscription: %v", first)
	}
	second, _ := targets.SNS.SubscriptionAttributes(subs[1].SubscriptionArn)
	if second["FilterPolicyScope"] != "MessageBody" || second["FilterPolicy"] != `{"order":{"total":[{"numeric":[">",100]}]}}` {
		t.Fatalf("audit subscription: %v", second)
	}

	p := m.PersistenceFor(true)
	if !p.Keeps(ServiceSNS, "orders") || p.Keeps(ServiceSNS, "ledger.fifo") {
		t.Fatal("the topics' persistence is not resolved from the topic up")
	}
}

func TestParseRejectsBadTopics(t *testing.T) {
	queues := "sqs:\n  queues:\n    - name: q\n    - name: q.fifo\n"
	tests := []struct {
		name string
		yaml string
		want string
	}{
		{"an unknown key", "sns:\n  topics:\n    - name: t\n      fifo: true\n", "fifo"},
		{"an unknown subscription key", queues + "sns:\n  topics:\n    - name: t\n      subscriptions:\n        - {queue: q, raw: true}\n", "raw"},
		{"a topic without a name", "sns:\n  topics:\n    - displayName: x\n", "name is required"},
		{"a duplicate topic", "sns:\n  topics:\n    - name: t\n    - name: t\n", "declared twice"},
		{"content-based deduplication on a standard topic", "sns:\n  topics:\n    - name: t\n      contentBasedDeduplication: true\n", "not a FIFO topic"},
		{"an undeclared queue", "sns:\n  topics:\n    - name: t\n      subscriptions:\n        - {queue: nope}\n", "not declared"},
		{"a subscription without a queue", queues + "sns:\n  topics:\n    - name: t\n      subscriptions:\n        - {rawMessageDelivery: true}\n", "needs a queue"},
		{"a FIFO queue on a standard topic", queues + "sns:\n  topics:\n    - name: t\n      subscriptions:\n        - {queue: q.fifo}\n", "FIFO queue"},
		{"a bad scope", queues + "sns:\n  topics:\n    - name: t\n      subscriptions:\n        - {queue: q, filterPolicyScope: Body}\n", "filterPolicyScope"},
		{"a message size out of range", "sns:\n  topics:\n    - name: t\n      maximumMessageSize: 512\n", "maximumMessageSize"},
		{"an undeclared topic of a bucket", "s3:\n  buckets:\n    - name: b\n      notifications:\n        - {topic: nope}\n", "not declared"},
		{"a bucket notifying a FIFO topic", "sns:\n  topics:\n    - name: t.fifo\ns3:\n  buckets:\n    - name: b\n      notifications:\n        - {topic: t.fifo}\n", "FIFO topic"},
		{"a notification with a queue and a topic", queues + "sns:\n  topics:\n    - name: t\ns3:\n  buckets:\n    - name: b\n      notifications:\n        - {topic: t, queue: q}\n", "both"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.yaml))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want one mentioning %q", err, tt.want)
			}
		})
	}
}

func TestApplyStopsOnABrokenFilterPolicy(t *testing.T) {
	m := mustParse(t, "sqs:\n  queues:\n    - name: q\nsns:\n  topics:\n    - name: t\n      subscriptions:\n        - {queue: q, filterPolicy: {a: x}}\n")
	targets := newTargets(t)
	targets.SNS = sns.New(identity, clock.NewFake(time.Unix(0, 0)))
	if err := m.Apply(targets); err == nil || !strings.Contains(err.Error(), "FilterPolicy") {
		t.Fatalf("Apply: %v, want the filter policy refused", err)
	}
}
