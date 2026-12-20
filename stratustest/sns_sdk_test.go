package stratustest_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/stratus-emulator/stratus/stratustest"
)

const topicManifest = `
sqs:
  queues:
    - name: billing
    - name: everything
    - name: uploads
sns:
  topics:
    - name: orders
      subscriptions:
        - {queue: billing, rawMessageDelivery: true, filterPolicy: {type: [order_placed]}}
        - {queue: everything}
    - name: files
      subscriptions:
        - {queue: uploads}
s3:
  buckets:
    - name: docs
      notifications:
        - {topic: files, suffix: .pdf}
stepFunctions:
  stateMachines:
    - name: announce
      definition: |
        {
          "StartAt": "Publish",
          "States": {
            "Publish": {
              "Type": "Task",
              "Resource": "arn:aws:states:::sns:publish",
              "Parameters": {
                "TopicArn": "arn:aws:sns:eu-central-1:000000000000:orders",
                "Message.$": "$.order",
                "MessageAttributes": {"type": {"DataType": "String", "StringValue": "order_placed"}}
              },
              "End": true
            }
          }
        }
`

func newSNSClient(srv *stratustest.Server) *sns.Client {
	return sns.New(sns.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
}

func receiveAll(t *testing.T, client *sqs.Client, name string) []string {
	t.Helper()
	out, err := client.ReceiveMessage(t.Context(), &sqs.ReceiveMessageInput{
		QueueUrl: queueURL(t, client, name), MaxNumberOfMessages: 10,
	})
	if err != nil {
		t.Fatalf("ReceiveMessage(%s): %v", name, err)
	}
	var bodies []string
	for _, m := range out.Messages {
		bodies = append(bodies, aws.ToString(m.Body))
	}
	return bodies
}

func TestSDKTopicFromTheManifestFansOutToQueues(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(topicManifest))
	ctx := t.Context()
	topics := newSNSClient(srv)
	queues := newClient(srv)
	orders := "arn:aws:sns:eu-central-1:000000000000:orders"

	for _, kind := range []string{"order_placed", "order_cancelled"} {
		if _, err := topics.Publish(ctx, &sns.PublishInput{
			TopicArn: aws.String(orders), Message: aws.String(kind),
			MessageAttributes: map[string]types.MessageAttributeValue{"type": {DataType: aws.String("String"), StringValue: aws.String(kind)}},
		}); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	if got := receiveAll(t, queues, "billing"); len(got) != 1 || got[0] != "order_placed" {
		t.Fatalf("billing = %v, want the raw order_placed only", got)
	}
	everything := receiveAll(t, queues, "everything")
	if len(everything) != 2 {
		t.Fatalf("everything has %d messages, want 2", len(everything))
	}
	var env map[string]any
	if err := json.Unmarshal([]byte(everything[0]), &env); err != nil || env["Type"] != "Notification" || env["TopicArn"] != orders {
		t.Fatalf("envelope = %s", everything[0])
	}

	// Reset returns to the manifest: the subscriptions are there again.
	if _, err := topics.CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String("extra")}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	srv.Reset()
	list, err := topics.ListTopics(ctx, &sns.ListTopicsInput{})
	if err != nil || len(list.Topics) != 2 {
		t.Fatalf("ListTopics after Reset: %v, %v", list, err)
	}
	subs, err := topics.ListSubscriptions(ctx, &sns.ListSubscriptionsInput{})
	if err != nil || len(subs.Subscriptions) != 3 {
		t.Fatalf("ListSubscriptions after Reset: %v, %v", subs, err)
	}
	_, err = topics.GetTopicAttributes(ctx, &sns.GetTopicAttributesInput{TopicArn: aws.String("arn:aws:sns:eu-central-1:000000000000:extra")})
	var notFound *types.NotFoundException
	if !errors.As(err, &notFound) {
		t.Fatalf("a topic made before Reset: %v, want NotFoundException", err)
	}
}

func TestSDKBucketNotifiesATopic(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(topicManifest))
	ctx := t.Context()
	objects := s3.New(s3.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), UsePathStyle: true, Credentials: credentials()})
	for _, key := range []string{"report.pdf", "notes.txt"} {
		if _, err := objects.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("docs"), Key: aws.String(key), Body: bytes.NewReader([]byte("x"))}); err != nil {
			t.Fatalf("PutObject: %v", err)
		}
	}
	got := receiveAll(t, newClient(srv), "uploads")
	if len(got) != 1 {
		t.Fatalf("uploads has %d messages, want 1", len(got))
	}
	var env struct{ Type, Subject, Message string }
	if err := json.Unmarshal([]byte(got[0]), &env); err != nil {
		t.Fatalf("envelope: %v", err)
	}
	if env.Subject != "Amazon S3 Notification" || !strings.Contains(env.Message, `"key":"report.pdf"`) {
		t.Fatalf("envelope = %+v", env)
	}

	// A configuration set through the API delivers to topics too.
	if _, err := objects.PutBucketNotificationConfiguration(ctx, &s3.PutBucketNotificationConfigurationInput{
		Bucket: aws.String("docs"),
		NotificationConfiguration: &s3types.NotificationConfiguration{TopicConfigurations: []s3types.TopicConfiguration{{
			TopicArn: aws.String("arn:aws:sns:eu-central-1:000000000000:files"),
			Events:   []s3types.Event{"s3:ObjectRemoved:*"},
		}}},
	}); err != nil {
		t.Fatalf("PutBucketNotificationConfiguration: %v", err)
	}
	if _, err := objects.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String("docs"), Key: aws.String("notes.txt")}); err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}
	// The topic got the s3:TestEvent of PutBucketNotificationConfiguration first.
	if got := receiveAll(t, newClient(srv), "uploads"); len(got) != 2 || !strings.Contains(got[0], `s3:TestEvent`) ||
		!strings.Contains(got[1], "ObjectRemoved:Delete") {
		t.Fatalf("uploads after a delete = %v", got)
	}
}

func TestSDKStepFunctionsPublishesToATopic(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(topicManifest))
	ctx := t.Context()
	machines := sfn.New(sfn.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	start, err := machines.StartExecution(ctx, &sfn.StartExecutionInput{
		StateMachineArn: aws.String("arn:aws:states:eu-central-1:000000000000:stateMachine:announce"),
		Input:           aws.String(`{"order":{"id":42}}`),
	})
	if err != nil {
		t.Fatalf("StartExecution: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		desc, err := machines.DescribeExecution(ctx, &sfn.DescribeExecutionInput{ExecutionArn: start.ExecutionArn})
		if err != nil {
			t.Fatalf("DescribeExecution: %v", err)
		}
		if desc.Status == sfntypes.ExecutionStatusSucceeded {
			if !strings.Contains(aws.ToString(desc.Output), `"MessageId"`) {
				t.Fatalf("output = %s", aws.ToString(desc.Output))
			}
			break
		}
		if desc.Status != sfntypes.ExecutionStatusRunning || time.Now().After(deadline) {
			t.Fatalf("execution %s: %s", desc.Status, aws.ToString(desc.Cause))
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := receiveAll(t, newClient(srv), "billing"); len(got) != 1 || got[0] != `{"id":42}` {
		t.Fatalf("billing = %v", got)
	}
}

func TestSDKHTTPEndpointConfirmsThroughTheSubscribeURL(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(topicManifest))
	ctx := t.Context()
	topics := newSNSClient(srv)
	received := make(chan map[string]any, 4)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg map[string]any
		_ = json.NewDecoder(r.Body).Decode(&msg)
		if msg["Type"] == "SubscriptionConfirmation" {
			// As an application does: visit the SubscribeURL right away.
			resp, err := http.Get(msg["SubscribeURL"].(string))
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}
		received <- msg
	}))
	t.Cleanup(endpoint.Close)

	orders := aws.String("arn:aws:sns:eu-central-1:000000000000:orders")
	if _, err := topics.Subscribe(ctx, &sns.SubscribeInput{TopicArn: orders, Protocol: aws.String("http"), Endpoint: aws.String(endpoint.URL)}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	next := func() map[string]any {
		select {
		case m := <-received:
			return m
		case <-time.After(5 * time.Second):
			t.Fatal("the endpoint got nothing")
			return nil
		}
	}
	if m := next(); m["Type"] != "SubscriptionConfirmation" {
		t.Fatalf("first message = %v", m)
	}
	if _, err := topics.Publish(ctx, &sns.PublishInput{TopicArn: orders, Message: aws.String("hello")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if m := next(); m["Type"] != "Notification" || m["Message"] != "hello" {
		t.Fatalf("notification = %v", m)
	}
}
