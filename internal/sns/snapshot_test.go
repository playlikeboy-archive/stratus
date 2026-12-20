package sns_test

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/sns"
)

func TestSnapshotRoundTrip(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	fifo := e.createTopic(t, "ledger.fifo", map[string]string{
		"FifoTopic": "true", "DisplayName": "Ledger", "MaximumMessageSize": "524288",
		"SQSFailureFeedbackRoleArn": "arn:aws:iam::000000000000:role/Feedback", "SQSSuccessFeedbackSampleRate": "10",
	})
	scratch := e.createTopic(t, "scratch", nil)
	_, queueARN := e.createQueue(t, "ledger.fifo")
	subARN := e.subscribe(t, fifo, "sqs", queueARN, map[string]string{
		"RawMessageDelivery": "true", "FilterPolicyScope": "MessageBody", "FilterPolicy": `{"a":{"b":["c"]}}`,
	})
	first, err := e.sns.Publish(ctx, &awssns.PublishInput{
		TopicArn: aws.String(fifo), Message: aws.String("m"), MessageGroupId: aws.String("g"), MessageDeduplicationId: aws.String("d"),
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	data, err := e.svc.Snapshot(func(name string) bool { return name != "scratch" })
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	other := newEnv(t)
	if err := other.svc.Restore(data, nil); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if other.svc.TopicExists(scratch) || !other.svc.TopicExists(fifo) {
		t.Fatal("Restore brought back the wrong topics")
	}
	attrs, err := other.svc.SubscriptionAttributes(subARN)
	if err != nil {
		t.Fatalf("SubscriptionAttributes after Restore: %v", err)
	}
	if attrs["RawMessageDelivery"] != "true" || attrs["FilterPolicyScope"] != "MessageBody" || attrs["FilterPolicy"] != `{"a":{"b":["c"]}}` {
		t.Fatalf("subscription attributes = %v", attrs)
	}
	topicAttrs, _ := other.svc.TopicAttributes(fifo)
	if topicAttrs["DisplayName"] != "Ledger" || topicAttrs["MaximumMessageSize"] != "524288" ||
		topicAttrs["SQSFailureFeedbackRoleArn"] != "arn:aws:iam::000000000000:role/Feedback" || topicAttrs["SQSSuccessFeedbackSampleRate"] != "10" {
		t.Fatalf("topic attributes = %v", topicAttrs)
	}
	// The deduplication window and the sequence go on.
	again, err := other.svc.Publish(fifo, sns.PublishInput{Message: "m", GroupID: "g", DeduplicationID: "d"})
	if err != nil || again.MessageID != aws.ToString(first.MessageId) {
		t.Fatalf("a duplicate after Restore: %+v, %v", again, err)
	}
	next, _ := other.svc.Publish(fifo, sns.PublishInput{Message: "n", GroupID: "g", DeduplicationID: "e"})
	if next.SequenceNumber <= aws.ToString(first.SequenceNumber) {
		t.Fatalf("sequence number after Restore %q, before %q", next.SequenceNumber, aws.ToString(first.SequenceNumber))
	}

	if err := other.svc.Restore([]byte(`{"format":99}`), nil); err == nil {
		t.Fatal("a state of another format was read")
	}
}

func TestEnsureTopicAndSubscription(t *testing.T) {
	e := newEnv(t)
	arn, err := e.svc.EnsureTopic("orders", map[string]string{"DisplayName": "Orders"})
	if err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}
	if again, err := e.svc.EnsureTopic("orders", map[string]string{"DisplayName": "Renamed"}); err != nil || again != arn {
		t.Fatalf("EnsureTopic again: %q, %v", again, err)
	}
	if attrs, _ := e.svc.TopicAttributes(arn); attrs["DisplayName"] != "Renamed" {
		t.Fatalf("DisplayName = %q, want it changed in place", attrs["DisplayName"])
	}
	queue := identity.ARN("sqs", "billing")
	sub, err := e.svc.EnsureSubscription(arn, "sqs", queue, map[string]string{"RawMessageDelivery": "true", "FilterPolicy": `{"a":["b"]}`})
	if err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
	again, err := e.svc.EnsureSubscription(arn, "sqs", queue, map[string]string{"RawMessageDelivery": "false", "FilterPolicy": ""})
	if err != nil || again != sub {
		t.Fatalf("EnsureSubscription again: %q, %v", again, err)
	}
	attrs, _ := e.svc.SubscriptionAttributes(sub)
	if attrs["RawMessageDelivery"] != "false" || attrs["FilterPolicy"] != "" {
		t.Fatalf("attributes = %v, want the new ones", attrs)
	}
	if _, err := e.svc.EnsureSubscription(arn, "sqs", queue, map[string]string{"FilterPolicy": "{"}); err == nil {
		t.Fatal("a broken filter policy was accepted")
	}

	_, err = e.svc.Publish(identity.ARN("sns", "missing"), sns.PublishInput{Message: "x"})
	var apiErr *awsapi.Error
	if !errors.As(err, &apiErr) || apiErr.Code != "NotFoundException" {
		t.Fatalf("Publish to a missing topic: %v, want NotFoundException", err)
	}
}
