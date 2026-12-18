package sns_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sns/types"

	"github.com/stratus-emulator/stratus/internal/sns"
)

func TestSDKSubscriptionsOfQueues(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	topicARN := e.createTopic(t, "orders", nil)
	_, queueARN := e.createQueue(t, "billing")

	out, err := e.sns.Subscribe(ctx, &awssns.SubscribeInput{
		TopicArn: aws.String(topicARN), Protocol: aws.String("sqs"), Endpoint: aws.String(queueARN),
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	subARN := aws.ToString(out.SubscriptionArn)
	if !strings.HasPrefix(subARN, topicARN+":") {
		t.Fatalf("SubscriptionArn = %q, want one under the topic's", subARN)
	}
	if again := e.subscribe(t, topicARN, "sqs", queueARN, nil); again != subARN {
		t.Fatalf("subscribing again gave %q, want %q", again, subARN)
	}
	_, err = e.sns.Subscribe(ctx, &awssns.SubscribeInput{
		TopicArn: aws.String(topicARN), Protocol: aws.String("sqs"), Endpoint: aws.String(queueARN),
		Attributes: map[string]string{"RawMessageDelivery": "true"},
	})
	var invalid *types.InvalidParameterException
	if !errors.As(err, &invalid) {
		t.Fatalf("subscribing again with other attributes: %v, want InvalidParameterException", err)
	}

	attrs, err := e.sns.GetSubscriptionAttributes(ctx, &awssns.GetSubscriptionAttributesInput{SubscriptionArn: aws.String(subARN)})
	if err != nil {
		t.Fatalf("GetSubscriptionAttributes: %v", err)
	}
	for key, want := range map[string]string{
		"SubscriptionArn": subARN, "TopicArn": topicARN, "Protocol": "sqs", "Endpoint": queueARN,
		"Owner": "000000000000", "PendingConfirmation": "false", "ConfirmationWasAuthenticated": "true",
		"RawMessageDelivery": "false",
	} {
		if attrs.Attributes[key] != want {
			t.Errorf("%s = %q, want %q", key, attrs.Attributes[key], want)
		}
	}
	set := func(name, value string) error {
		_, err := e.sns.SetSubscriptionAttributes(ctx, &awssns.SetSubscriptionAttributesInput{
			SubscriptionArn: aws.String(subARN), AttributeName: aws.String(name), AttributeValue: aws.String(value),
		})
		return err
	}
	if err := set("FilterPolicy", `{"type":["a"]}`); err != nil {
		t.Fatalf("SetSubscriptionAttributes(FilterPolicy): %v", err)
	}
	if err := set("RawMessageDelivery", "yes"); !errors.As(err, &invalid) {
		t.Fatalf("RawMessageDelivery=yes: %v, want InvalidParameterException", err)
	}
	if err := set("Protocol", "http"); !errors.As(err, &invalid) {
		t.Fatalf("setting Protocol: %v, want InvalidParameterException", err)
	}
	attrs, _ = e.sns.GetSubscriptionAttributes(ctx, &awssns.GetSubscriptionAttributesInput{SubscriptionArn: aws.String(subARN)})
	if attrs.Attributes["FilterPolicy"] != `{"type":["a"]}` || attrs.Attributes["FilterPolicyScope"] != "MessageAttributes" {
		t.Fatalf("filter attributes = %q, %q", attrs.Attributes["FilterPolicy"], attrs.Attributes["FilterPolicyScope"])
	}

	other := e.createTopic(t, "other", nil)
	e.subscribe(t, other, "sqs", queueARN, nil)
	all, err := e.sns.ListSubscriptions(ctx, &awssns.ListSubscriptionsInput{})
	if err != nil || len(all.Subscriptions) != 2 {
		t.Fatalf("ListSubscriptions: %v, %v", all, err)
	}
	byTopic, err := e.sns.ListSubscriptionsByTopic(ctx, &awssns.ListSubscriptionsByTopicInput{TopicArn: aws.String(topicARN)})
	if err != nil || len(byTopic.Subscriptions) != 1 || aws.ToString(byTopic.Subscriptions[0].SubscriptionArn) != subARN {
		t.Fatalf("ListSubscriptionsByTopic: %+v, %v", byTopic, err)
	}

	if _, err := e.sns.Unsubscribe(ctx, &awssns.UnsubscribeInput{SubscriptionArn: aws.String(subARN)}); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	var notFound *types.NotFoundException
	if _, err := e.sns.Unsubscribe(ctx, &awssns.UnsubscribeInput{SubscriptionArn: aws.String(subARN)}); !errors.As(err, &notFound) {
		t.Fatalf("Unsubscribe again: %v, want NotFoundException", err)
	}
	topicAttrs, _ := e.sns.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(topicARN)})
	if topicAttrs.Attributes["SubscriptionsDeleted"] != "1" || topicAttrs.Attributes["SubscriptionsConfirmed"] != "0" {
		t.Fatalf("topic counts = %v", topicAttrs.Attributes)
	}

	// Deleting a topic deletes its subscriptions.
	if _, err := e.sns.DeleteTopic(ctx, &awssns.DeleteTopicInput{TopicArn: aws.String(other)}); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}
	if all, _ := e.sns.ListSubscriptions(ctx, &awssns.ListSubscriptionsInput{}); len(all.Subscriptions) != 0 {
		t.Fatalf("subscriptions left after DeleteTopic: %+v", all.Subscriptions)
	}

	for _, c := range []struct{ protocol, endpoint string }{
		{"email", "someone@example.com"},
		{"sqs", "not-an-arn"},
		{"http", "https://example.com/"},
		{"lambda", "arn:aws:lambda:eu-central-1:000000000000:function:f"}, // no Lambda registered
	} {
		_, err := e.sns.Subscribe(ctx, &awssns.SubscribeInput{TopicArn: aws.String(topicARN), Protocol: aws.String(c.protocol), Endpoint: aws.String(c.endpoint)})
		if !errors.As(err, &invalid) {
			t.Errorf("Subscribe(%s, %s): %v, want InvalidParameterException", c.protocol, c.endpoint, err)
		}
	}
}

// endpoint is an HTTP endpoint that records what SNS posts to it.
type endpoint struct {
	srv      *httptest.Server
	requests chan *http.Request
	bodies   chan string
}

func newEndpoint(t *testing.T) *endpoint {
	t.Helper()
	ep := &endpoint{requests: make(chan *http.Request, 10), bodies: make(chan string, 10)}
	ep.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		ep.requests <- r
		ep.bodies <- string(body)
	}))
	t.Cleanup(ep.srv.Close)
	return ep
}

func (ep *endpoint) next(t *testing.T) (*http.Request, string) {
	t.Helper()
	select {
	case r := <-ep.requests:
		return r, <-ep.bodies
	case <-time.After(5 * time.Second):
		t.Fatal("the endpoint got nothing")
		return nil, ""
	}
}

func TestSDKHTTPSubscriptionIsConfirmedThenNotified(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	topicARN := e.createTopic(t, "orders", nil)
	ep := newEndpoint(t)

	out, err := e.sns.Subscribe(ctx, &awssns.SubscribeInput{
		TopicArn: aws.String(topicARN), Protocol: aws.String("http"), Endpoint: aws.String(ep.srv.URL + "/hook"),
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if aws.ToString(out.SubscriptionArn) != "pending confirmation" {
		t.Fatalf("SubscriptionArn = %q, want pending confirmation", aws.ToString(out.SubscriptionArn))
	}
	r, body := ep.next(t)
	if r.Method != http.MethodPost || r.URL.Path != "/hook" ||
		r.Header.Get("x-amz-sns-message-type") != "SubscriptionConfirmation" ||
		r.Header.Get("x-amz-sns-topic-arn") != topicARN || r.Header.Get("x-amz-sns-message-id") == "" ||
		r.Header.Get("Content-Type") != "text/plain; charset=UTF-8" {
		t.Fatalf("confirmation request: %s %s %v", r.Method, r.URL, r.Header)
	}
	confirmation := envelope(t, body)
	if confirmation["Type"] != "SubscriptionConfirmation" || confirmation["Token"] == "" || confirmation["TopicArn"] != topicARN {
		t.Fatalf("confirmation = %v", confirmation)
	}

	listed, _ := e.sns.ListSubscriptionsByTopic(ctx, &awssns.ListSubscriptionsByTopicInput{TopicArn: aws.String(topicARN)})
	if len(listed.Subscriptions) != 1 || aws.ToString(listed.Subscriptions[0].SubscriptionArn) != "PendingConfirmation" {
		t.Fatalf("a pending subscription is listed as %+v", listed.Subscriptions)
	}
	// Nothing is delivered before confirmation.
	if _, err := e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(topicARN), Message: aws.String("early")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	_, err = e.sns.ConfirmSubscription(ctx, &awssns.ConfirmSubscriptionInput{TopicArn: aws.String(topicARN), Token: aws.String("wrong")})
	var invalid *types.InvalidParameterException
	if !errors.As(err, &invalid) {
		t.Fatalf("ConfirmSubscription with a wrong token: %v, want InvalidParameterException", err)
	}
	// The endpoint confirms by visiting SubscribeURL, unsigned.
	resp, err := http.Get(confirmation["SubscribeURL"].(string))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET SubscribeURL: %v %v", resp, err)
	}
	confirmed, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(string(confirmed), "<SubscriptionArn>"+topicARN+":") {
		t.Fatalf("SubscribeURL answered %s", confirmed)
	}

	pub, err := e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(topicARN), Message: aws.String("hello"), Subject: aws.String("Hi")})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	r, body = ep.next(t)
	n := envelope(t, body)
	if r.Header.Get("x-amz-sns-message-type") != "Notification" || r.Header.Get("x-amz-sns-subscription-arn") == "" ||
		r.Header.Get("x-amz-sns-message-id") != aws.ToString(pub.MessageId) || n["Message"] != "hello" || n["Subject"] != "Hi" {
		t.Fatalf("notification: %v\n%s", r.Header, body)
	}
	verifySignature(t, n)

	subARN := r.Header.Get("x-amz-sns-subscription-arn")
	if _, err := e.sns.Unsubscribe(ctx, &awssns.UnsubscribeInput{SubscriptionArn: aws.String(subARN)}); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	r, _ = ep.next(t)
	if r.Header.Get("x-amz-sns-message-type") != "UnsubscribeConfirmation" {
		t.Fatalf("after Unsubscribe the endpoint got %v", r.Header)
	}
}

func TestSDKHTTPRawDelivery(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	topicARN := e.createTopic(t, "orders", nil)
	ep := newEndpoint(t)
	subARN := e.subscribe(t, topicARN, "http", ep.srv.URL, nil)
	_, body := ep.next(t)
	token := envelope(t, body)["Token"].(string)
	confirmed, err := e.sns.ConfirmSubscription(ctx, &awssns.ConfirmSubscriptionInput{
		TopicArn: aws.String(topicARN), Token: aws.String(token), AuthenticateOnUnsubscribe: aws.String("true"),
	})
	if err != nil || aws.ToString(confirmed.SubscriptionArn) != subARN {
		t.Fatalf("ConfirmSubscription: %v, %v", confirmed, err)
	}
	if _, err := e.sns.SetSubscriptionAttributes(ctx, &awssns.SetSubscriptionAttributesInput{
		SubscriptionArn: aws.String(subARN), AttributeName: aws.String("RawMessageDelivery"), AttributeValue: aws.String("true"),
	}); err != nil {
		t.Fatalf("SetSubscriptionAttributes: %v", err)
	}
	if _, err := e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(topicARN), Message: aws.String("raw body")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	r, body := ep.next(t)
	if body != "raw body" || r.Header.Get("x-amz-sns-rawdelivery") != "true" {
		t.Fatalf("raw delivery: %q %v", body, r.Header)
	}

	// Confirmed with AuthenticateOnUnsubscribe, it cannot be removed unsigned.
	resp, err := http.Get(e.url + sns.ControlPath + "?Action=Unsubscribe&SubscriptionArn=" + subARN)
	if err != nil {
		t.Fatalf("GET UnsubscribeURL: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("an unsigned Unsubscribe answered %d, want 403", resp.StatusCode)
	}
}

func TestRegisteredProtocolAndDeadLetterQueue(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	var got []sns.Delivery
	fail := false
	e.svc.RegisterProtocol("lambda", func(_ context.Context, d sns.Delivery) error {
		got = append(got, d)
		if fail {
			return errors.New("the function failed")
		}
		return nil
	})
	topicARN := e.createTopic(t, "orders", nil)
	dlqURL, dlqARN := e.createQueue(t, "dlq")
	fn := "arn:aws:lambda:eu-central-1:000000000000:function:handler"
	subARN := e.subscribe(t, topicARN, "lambda", fn, map[string]string{
		"RedrivePolicy": `{"deadLetterTargetArn":"` + dlqARN + `"}`,
	})
	if _, err := e.sns.Publish(ctx, &awssns.PublishInput{
		TopicArn: aws.String(topicARN), Message: aws.String("to the function"),
		MessageAttributes: map[string]types.MessageAttributeValue{"k": {DataType: aws.String("String"), StringValue: aws.String("v")}},
	}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(got) != 1 || got[0].Endpoint != fn || got[0].SubscriptionARN != subARN || got[0].Message != "to the function" {
		t.Fatalf("deliveries = %+v", got)
	}
	var event struct {
		Records []struct {
			EventSource          string
			EventSubscriptionArn string //nolint:revive // the wire name
			Sns                  struct {
				Message           string
				Subject           *string
				MessageAttributes map[string]struct{ Type, Value string }
			}
		}
	}
	if err := json.Unmarshal(got[0].LambdaEvent(), &event); err != nil || len(event.Records) != 1 {
		t.Fatalf("LambdaEvent: %v, %s", err, got[0].LambdaEvent())
	}
	rec := event.Records[0]
	if rec.EventSource != "aws:sns" || rec.EventSubscriptionArn != subARN || rec.Sns.Message != "to the function" ||
		rec.Sns.Subject != nil || rec.Sns.MessageAttributes["k"].Value != "v" {
		t.Fatalf("Lambda event record = %+v", rec)
	}

	fail = true
	if _, err := e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(topicARN), Message: aws.String("lost")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	msgs := e.receive(t, dlqURL)
	if len(msgs) != 1 || envelope(t, aws.ToString(msgs[0].Body))["Message"] != "lost" {
		t.Fatalf("the dead-letter queue has %d messages, want the failed one", len(msgs))
	}
}
