package server

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stratus-emulator/stratus/internal/manifest"
	"github.com/stratus-emulator/stratus/internal/sns"
)

const snsStateManifest = `
sqs:
  queues:
    - name: billing
sns:
  topics:
    - name: orders
      subscriptions:
        - {queue: billing, rawMessageDelivery: true}
    - name: scratch
      persistence: false
`

func TestTopicsAndSubscriptionsAreKeptAcrossARestart(t *testing.T) {
	dir := t.TempDir()
	first := newStateServer(t, dir, snsStateManifest)
	orders := first.identity.ARN("sns", "orders")
	if _, err := first.targets.SNS.CreateTopic("made-by-a-test", nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := first.targets.SNS.TagResource(orders, map[string]string{"team": "billing"}); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	second := newStateServer(t, dir, snsStateManifest)
	defer func() { _ = second.Close() }()
	attrs, err := second.targets.SNS.TopicAttributes(orders)
	if err != nil || attrs["SubscriptionsConfirmed"] != "1" {
		t.Fatalf("orders after a restart: %v, %v", attrs, err)
	}
	if tags, _ := second.targets.SNS.Tags(orders); tags["team"] != "billing" {
		t.Errorf("the tags of orders after a restart: %v", tags)
	}
	if !second.targets.SNS.TopicExists(second.identity.ARN("sns", "made-by-a-test")) {
		t.Error("a topic created through the API was not kept")
	}
	if _, err := second.targets.SNS.Publish(orders, sns.PublishInput{Message: "after the restart"}); err != nil {
		t.Fatal(err)
	}
	if got := receiveBodies(t, second, "billing"); len(got) != 1 || got[0] != "after the restart" {
		t.Fatalf("billing after a restart: %v, want the raw message", got)
	}
}

func newSNSServer(t *testing.T) *Server {
	t.Helper()
	m, err := manifest.Parse([]byte(snsStateManifest))
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{Manifest: m, DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s
}

func TestResetRecreatesTheManifestsTopics(t *testing.T) {
	s := newSNSServer(t)
	defer func() { _ = s.Close() }()
	if _, err := s.targets.SNS.CreateTopic("extra", nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Reset(); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	if s.targets.SNS.TopicExists(s.identity.ARN("sns", "extra")) || !s.targets.SNS.TopicExists(s.identity.ARN("sns", "orders")) {
		t.Fatal("Reset did not return to the manifest's topics")
	}
	subs, _, _ := s.targets.SNS.ListSubscriptions("", "")
	if len(subs) != 1 {
		t.Fatalf("subscriptions after Reset: %v", subs)
	}
}

func TestStepFunctionsPublishesToATopic(t *testing.T) {
	s := newSNSServer(t)
	defer func() { _ = s.Close() }()
	publish := snsPublish(s.targets.SNS)
	params, _ := json.Marshal(map[string]any{
		"TopicArn": s.identity.ARN("sns", "orders"),
		"Message":  map[string]any{"id": 7},
	})
	out, err := publish(context.Background(), params)
	if err != nil {
		t.Fatalf("sns:publish: %v", err)
	}
	var result map[string]string
	if json.Unmarshal(out, &result) != nil || result["MessageId"] == "" {
		t.Fatalf("result = %s", out)
	}
	if got := receiveBodies(t, s, "billing"); len(got) != 1 || got[0] != `{"id":7}` {
		t.Fatalf("billing = %v, want the JSON message", got)
	}
	params, _ = json.Marshal(map[string]any{"TopicArn": s.identity.ARN("sns", "missing"), "Message": "x"})
	_, err = publish(context.Background(), params)
	if err == nil || err.Error() != "SNS.NotFoundException: Topic does not exist" {
		t.Fatalf("publishing to a missing topic: %v", err)
	}
}
