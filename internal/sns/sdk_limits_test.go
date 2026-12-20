package sns_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sns/types"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
)

func setQueueSize(queueURL, size string) *awssqs.SetQueueAttributesInput {
	return &awssqs.SetQueueAttributesInput{QueueUrl: aws.String(queueURL), Attributes: map[string]string{"MaximumMessageSize": size}}
}

func TestSDKDeliveryStatusAttributes(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	role := "arn:aws:iam::000000000000:role/SNSFeedback"
	create := map[string]string{}
	for _, kind := range []string{"HTTP", "Firehose", "Lambda", "Application", "SQS"} {
		create[kind+"SuccessFeedbackRoleArn"] = role
		create[kind+"FailureFeedbackRoleArn"] = role
		create[kind+"SuccessFeedbackSampleRate"] = "100"
	}
	arn := e.createTopic(t, "logged", create)
	out, err := e.sns.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(arn)})
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range create {
		if out.Attributes[key] != want {
			t.Errorf("%s = %q, want %q", key, out.Attributes[key], want)
		}
	}
	// A FIFO topic takes them too, and SetTopicAttributes sets one at a time.
	fifo := e.createTopic(t, "logged.fifo", map[string]string{"FifoTopic": "true"})
	if _, err := e.sns.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
		TopicArn: aws.String(fifo), AttributeName: aws.String("SQSSuccessFeedbackSampleRate"), AttributeValue: aws.String("5"),
	}); err != nil {
		t.Fatalf("SetTopicAttributes: %v", err)
	}
	out, _ = e.sns.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(fifo)})
	if out.Attributes["SQSSuccessFeedbackSampleRate"] != "5" {
		t.Fatalf("SQSSuccessFeedbackSampleRate = %q", out.Attributes["SQSSuccessFeedbackSampleRate"])
	}

	var invalid *types.InvalidParameterException
	for name, value := range map[string]string{
		"SQSSuccessFeedbackSampleRate":    "101",
		"LambdaSuccessFeedbackSampleRate": "half",
		"HTTPFailureFeedbackRoleArn":      "not-an-arn",
		"SMSSuccessFeedbackRoleArn":       role, // not a topic attribute
	} {
		_, err := e.sns.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
			TopicArn: aws.String(arn), AttributeName: aws.String(name), AttributeValue: aws.String(value),
		})
		if !errors.As(err, &invalid) {
			t.Errorf("SetTopicAttributes(%s=%s): %v, want InvalidParameterException", name, value, err)
		}
	}
}

func TestSDKMaximumMessageSize(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	var invalid *types.InvalidParameterException

	plain := e.createTopic(t, "plain", nil)
	out, _ := e.sns.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(plain)})
	if _, ok := out.Attributes["MaximumMessageSize"]; ok {
		t.Fatal("MaximumMessageSize is returned without having been set")
	}
	for _, size := range []string{"1023", "1048577", "big"} {
		_, err := e.sns.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("bad"), Attributes: map[string]string{"MaximumMessageSize": size}})
		if !errors.As(err, &invalid) {
			t.Errorf("CreateTopic(MaximumMessageSize=%s): %v, want InvalidParameterException", size, err)
		}
	}

	large := e.createTopic(t, "large", map[string]string{"MaximumMessageSize": "1048576"})
	out, _ = e.sns.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(large)})
	if out.Attributes["MaximumMessageSize"] != "1048576" {
		t.Fatalf("MaximumMessageSize = %q", out.Attributes["MaximumMessageSize"])
	}
	queueURL, queueARN := e.createQueue(t, "big")
	// The queue's own MaximumMessageSize does not apply to messages from SNS.
	if _, err := e.sqs.SetQueueAttributes(ctx, setQueueSize(queueURL, "1024")); err != nil {
		t.Fatal(err)
	}
	e.subscribe(t, large, "sqs", queueARN, map[string]string{"RawMessageDelivery": "true"})
	// Only queues, Firehose and Lambda subscribe to it.
	hook := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(hook.Close)
	_, err := e.sns.Subscribe(ctx, &awssns.SubscribeInput{
		TopicArn: aws.String(large), Protocol: aws.String("http"), Endpoint: aws.String(hook.URL),
	})
	if !errors.As(err, &invalid) {
		t.Fatalf("Subscribe(http) to a large-message topic: %v, want InvalidParameterException", err)
	}

	body := strings.Repeat("x", 600*1024)
	if _, err := e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(large), Message: aws.String(body)}); err != nil {
		t.Fatalf("Publish 600 KiB to a 1 MiB topic: %v", err)
	}
	if msgs := e.receive(t, queueURL); len(msgs) != 1 || len(aws.ToString(msgs[0].Body)) != len(body) {
		t.Fatalf("the queue got %d messages, want the 600 KiB one", len(msgs))
	}
	_, err = e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(large), Message: aws.String(strings.Repeat("x", 1024*1024+1))})
	if !errors.As(err, &invalid) {
		t.Fatalf("Publish over 1 MiB: %v, want InvalidParameterException", err)
	}
	if _, err := e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(plain), Message: aws.String(body)}); !errors.As(err, &invalid) {
		t.Fatalf("Publish 600 KiB to a default topic: %v, want InvalidParameterException", err)
	}

	// A batch is limited by the topic's size in total.
	entries := func(n, size int) []types.PublishBatchRequestEntry {
		var out []types.PublishBatchRequestEntry
		for i := range n {
			out = append(out, types.PublishBatchRequestEntry{Id: aws.String("e" + strconv.Itoa(i)), Message: aws.String(strings.Repeat("y", size))})
		}
		return out
	}
	if _, err := e.sns.PublishBatch(ctx, &awssns.PublishBatchInput{TopicArn: aws.String(large), PublishBatchRequestEntries: entries(3, 300*1024)}); err != nil {
		t.Fatalf("PublishBatch of 900 KiB to a 1 MiB topic: %v", err)
	}
	var tooLong *types.BatchRequestTooLongException
	if _, err := e.sns.PublishBatch(ctx, &awssns.PublishBatchInput{TopicArn: aws.String(plain), PublishBatchRequestEntries: entries(2, 200*1024)}); !errors.As(err, &tooLong) {
		t.Fatalf("PublishBatch of 400 KiB to a default topic: %v, want BatchRequestTooLongException", err)
	}

	// Lowering the size applies to the next publish; a small one is fine for any subscription.
	small := e.createTopic(t, "small", map[string]string{"MaximumMessageSize": "1024"})
	e.subscribe(t, small, "http", hook.URL, nil)
	if _, err := e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(small), Message: aws.String(strings.Repeat("z", 1025))}); !errors.As(err, &invalid) {
		t.Fatalf("Publish 1025 bytes to a 1024-byte topic: %v, want InvalidParameterException", err)
	}
	// Raising it above 256 KiB is refused while the topic has an HTTP subscription.
	_, err = e.sns.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
		TopicArn: aws.String(small), AttributeName: aws.String("MaximumMessageSize"), AttributeValue: aws.String("262145"),
	})
	if !errors.As(err, &invalid) {
		t.Fatalf("SetTopicAttributes(MaximumMessageSize) with an http subscription: %v, want InvalidParameterException", err)
	}
	if _, err := e.sns.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
		TopicArn: aws.String(small), AttributeName: aws.String("MaximumMessageSize"), AttributeValue: aws.String("262144"),
	}); err != nil {
		t.Fatalf("SetTopicAttributes(MaximumMessageSize=262144): %v", err)
	}
}

func TestSDKLargeMessageTopicHoldsAtMost100Subscriptions(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	large := e.createTopic(t, "large", map[string]string{"MaximumMessageSize": "262145"})
	for i := range 100 {
		e.subscribe(t, large, "sqs", identity.ARN("sqs", "q"+strconv.Itoa(i)), nil)
	}
	_, err := e.sns.Subscribe(ctx, &awssns.SubscribeInput{
		TopicArn: aws.String(large), Protocol: aws.String("sqs"), Endpoint: aws.String(identity.ARN("sqs", "q100")),
	})
	var invalid *types.InvalidParameterException
	if !errors.As(err, &invalid) {
		t.Fatalf("the 101st subscription: %v, want InvalidParameterException", err)
	}
	// A topic at the default size takes more.
	plain := e.createTopic(t, "plain", nil)
	for i := range 101 {
		e.subscribe(t, plain, "sqs", identity.ARN("sqs", "q"+strconv.Itoa(i)), nil)
	}
	_, err = e.sns.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
		TopicArn: aws.String(plain), AttributeName: aws.String("MaximumMessageSize"), AttributeValue: aws.String("300000"),
	})
	if !errors.As(err, &invalid) {
		t.Fatalf("raising the size of a topic with 101 subscriptions: %v, want InvalidParameterException", err)
	}
}

func TestSDKSubjectRules(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	topicARN := e.createTopic(t, "orders", nil)
	queueURL, queueARN := e.createQueue(t, "q")
	e.subscribe(t, topicARN, "sqs", queueARN, nil)

	// UTF-8, counted in characters: 99 two-byte characters are fine, and
	// 100 are not, as a subject is less than 100 characters long.
	subject := strings.Repeat("ż", 99)
	if _, err := e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(topicARN), Message: aws.String("m"), Subject: aws.String(subject)}); err != nil {
		t.Fatalf("Publish with a UTF-8 subject: %v", err)
	}
	msgs := e.receive(t, queueURL)
	if len(msgs) != 1 || envelope(t, aws.ToString(msgs[0].Body))["Subject"] != subject {
		t.Fatalf("the subject did not come through: %v", msgs)
	}
	var invalid *types.InvalidParameterException
	for _, bad := range []string{strings.Repeat("ż", 100), strings.Repeat("s", 100), "line\nbreak", "carriage\rreturn", "tab\there", "bell\x07"} {
		_, err := e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(topicARN), Message: aws.String("m"), Subject: aws.String(bad)})
		if !errors.As(err, &invalid) {
			t.Errorf("Publish with subject %q: %v, want InvalidParameterException", bad, err)
		}
	}
	out, err := e.sns.PublishBatch(ctx, &awssns.PublishBatchInput{
		TopicArn: aws.String(topicARN),
		PublishBatchRequestEntries: []types.PublishBatchRequestEntry{
			{Id: aws.String("ok"), Message: aws.String("m"), Subject: aws.String("Zamówienie")},
			{Id: aws.String("bad"), Message: aws.String("m"), Subject: aws.String("two\nlines")},
		},
	})
	if err != nil || len(out.Successful) != 1 || len(out.Failed) != 1 || aws.ToString(out.Failed[0].Id) != "bad" {
		t.Fatalf("PublishBatch: %+v, %v", out, err)
	}
}

func TestSDKFilterPolicyWildcardAndExistsFalse(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	topicARN := e.createTopic(t, "sports", nil)
	balls, ballsARN := e.createQueue(t, "balls")
	others, othersARN := e.createQueue(t, "others")
	untagged, untaggedARN := e.createQueue(t, "untagged")
	body, bodyARN := e.createQueue(t, "body")
	e.subscribe(t, topicARN, "sqs", ballsARN, map[string]string{"FilterPolicy": `{"interest":[{"wildcard":"*ball"}]}`})
	e.subscribe(t, topicARN, "sqs", othersARN, map[string]string{"FilterPolicy": `{"interest":[{"anything-but":{"wildcard":"*ball"}}]}`})
	e.subscribe(t, topicARN, "sqs", untaggedARN, map[string]string{"FilterPolicy": `{"store":[{"exists":false}]}`})
	e.subscribe(t, topicARN, "sqs", bodyARN, map[string]string{
		"FilterPolicyScope": "MessageBody", "FilterPolicy": `{"interest":[{"wildcard":"bas*"}]}`,
	})

	publish := func(message string, attrs map[string]string) {
		t.Helper()
		in := &awssns.PublishInput{TopicArn: aws.String(topicARN), Message: aws.String(message), MessageAttributes: map[string]types.MessageAttributeValue{}}
		for k, v := range attrs {
			in.MessageAttributes[k] = types.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String(v)}
		}
		if _, err := e.sns.Publish(ctx, in); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	publish(`{"interest":"basketball"}`, map[string]string{"interest": "baseball"})
	publish(`{"interest":"hockey"}`, map[string]string{"interest": "hockey"})
	publish(`{}`, nil) // no attributes: "exists": false does not match it

	for _, c := range []struct {
		url  string
		want int
	}{{balls, 1}, {others, 1}, {untagged, 2}, {body, 1}} {
		if got := len(e.receive(t, c.url)); got != c.want {
			t.Errorf("%s got %d messages, want %d", c.url, got, c.want)
		}
	}

	var invalid *types.InvalidParameterException
	_, err := e.sns.Subscribe(ctx, &awssns.SubscribeInput{
		TopicArn: aws.String(topicARN), Protocol: aws.String("sqs"), Endpoint: aws.String(identity.ARN("sqs", "fresh")),
		Attributes: map[string]string{"FilterPolicy": `{"a":[{"wildcard":"*a*b*c*d"}]}`},
	})
	if !errors.As(err, &invalid) {
		t.Fatalf("a pattern with four wildcards: %v, want InvalidParameterException", err)
	}
}
