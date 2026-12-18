package sns_test

import (
	"testing"

	"github.com/stratus-emulator/stratus/internal/sns"
)

func TestTopicSubscriptionsNamePendingOnes(t *testing.T) {
	e := newEnv(t)
	topic := e.createTopic(t, "orders", nil)
	_, queueARN := e.createQueue(t, "billing")
	confirmed := e.subscribe(t, topic, "sqs", queueARN, map[string]string{"RawMessageDelivery": "true"})
	pending, err := e.svc.Subscribe(sns.SubscribeInput{TopicARN: topic, Protocol: "http", Endpoint: "http://127.0.0.1:1/hook", ReturnARN: true})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	subs, err := e.svc.TopicSubscriptions(topic)
	if err != nil || len(subs) != 2 {
		t.Fatalf("TopicSubscriptions = %+v, %v", subs, err)
	}
	if subs[0].ARN != confirmed || subs[0].Pending || subs[0].Attributes["RawMessageDelivery"] != "true" {
		t.Errorf("first subscription = %+v", subs[0])
	}
	if subs[1].ARN != pending || !subs[1].Pending || subs[1].Protocol != "http" {
		t.Errorf("second subscription = %+v", subs[1])
	}
	if _, err := e.svc.TopicSubscriptions(topic + "-missing"); err == nil {
		t.Error("a missing topic should be an error")
	}
}
