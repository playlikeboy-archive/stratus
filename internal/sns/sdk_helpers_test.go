package sns_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/sns"
	"github.com/stratus-emulator/stratus/internal/sqs"
)

var identity = awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}

// env is SNS and SQS behind one endpoint, as the emulator serves them, with
// SNS delivering to the queues.
type env struct {
	url    string
	clock  *clock.Fake
	svc    *sns.Service
	queues *sqs.Service
	sns    *awssns.Client
	sqs    *awssqs.Client
}

func newEnv(t *testing.T) *env {
	t.Helper()
	c := clock.NewFake(time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC))
	queues := sqs.New(identity, c)
	topics := sns.New(identity, c)
	topics.RegisterProtocol("sqs", func(_ context.Context, d sns.Delivery) error {
		name := d.Endpoint[strings.LastIndex(d.Endpoint, ":")+1:]
		in := sqs.SendInput{Body: d.Body, FromTopic: true}
		if d.Raw {
			in.Attributes = map[string]sqs.MessageAttribute{}
			for k, a := range d.Attributes {
				in.Attributes[k] = sqs.MessageAttribute(a)
			}
		}
		if strings.HasSuffix(name, ".fifo") {
			in.GroupID, in.DeduplicationID = d.GroupID, d.DeduplicationID
		}
		_, err := queues.Send(name, in)
		return err
	})
	gw := gateway.New(queues, topics)
	mux := http.NewServeMux()
	mux.Handle(sns.ControlPath, topics.ControlHandler())
	mux.Handle("/", gw)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	creds := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
	})
	return &env{
		url: srv.URL, clock: c, svc: topics, queues: queues,
		sns: awssns.New(awssns.Options{Region: identity.Region, BaseEndpoint: aws.String(srv.URL), Credentials: creds}),
		sqs: awssqs.New(awssqs.Options{Region: identity.Region, BaseEndpoint: aws.String(srv.URL), Credentials: creds}),
	}
}

func (e *env) createTopic(t *testing.T, name string, attrs map[string]string) string {
	t.Helper()
	out, err := e.sns.CreateTopic(t.Context(), &awssns.CreateTopicInput{Name: aws.String(name), Attributes: attrs})
	if err != nil {
		t.Fatalf("CreateTopic(%q): %v", name, err)
	}
	return aws.ToString(out.TopicArn)
}

// createQueue creates a queue and returns its URL and ARN.
func (e *env) createQueue(t *testing.T, name string) (string, string) {
	t.Helper()
	attrs := map[string]string{}
	if strings.HasSuffix(name, ".fifo") {
		attrs["FifoQueue"] = "true"
	}
	out, err := e.sqs.CreateQueue(t.Context(), &awssqs.CreateQueueInput{QueueName: aws.String(name), Attributes: attrs})
	if err != nil {
		t.Fatalf("CreateQueue(%q): %v", name, err)
	}
	return aws.ToString(out.QueueUrl), identity.ARN("sqs", name)
}

func (e *env) subscribe(t *testing.T, topicARN, protocol, endpoint string, attrs map[string]string) string {
	t.Helper()
	out, err := e.sns.Subscribe(t.Context(), &awssns.SubscribeInput{
		TopicArn: aws.String(topicARN), Protocol: aws.String(protocol), Endpoint: aws.String(endpoint),
		Attributes: attrs, ReturnSubscriptionArn: true,
	})
	if err != nil {
		t.Fatalf("Subscribe(%s, %s): %v", protocol, endpoint, err)
	}
	return aws.ToString(out.SubscriptionArn)
}

// receive takes every message waiting in the queue.
func (e *env) receive(t *testing.T, queueURL string) []sqstypes.Message {
	t.Helper()
	var all []sqstypes.Message
	for {
		out, err := e.sqs.ReceiveMessage(t.Context(), &awssqs.ReceiveMessageInput{
			QueueUrl: aws.String(queueURL), MaxNumberOfMessages: 10, MessageAttributeNames: []string{"All"},
		})
		if err != nil {
			t.Fatalf("ReceiveMessage: %v", err)
		}
		if len(out.Messages) == 0 {
			return all
		}
		all = append(all, out.Messages...)
	}
}

// envelope decodes a notification delivered to a queue.
func envelope(t *testing.T, body string) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("the message is not a JSON envelope: %v\n%s", err, body)
	}
	return out
}
