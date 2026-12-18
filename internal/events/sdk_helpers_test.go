package events_test

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsevents "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/events"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/sqs"
)

var identity = awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}

// env is EventBridge and SQS behind one endpoint, with EventBridge
// delivering to the queues through its target registry.
type env struct {
	clock  *clock.Fake
	svc    *events.Service
	queues *sqs.Service
	eb     *awsevents.Client
	sqs    *awssqs.Client
}

func newEnv(t *testing.T) *env {
	t.Helper()
	c := clock.NewFake(time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC))
	queues := sqs.New(identity, c)
	bus := events.New(identity, c)
	bus.RegisterTarget("sqs", func(_ context.Context, d events.Delivery) error {
		name := d.TargetARN[strings.LastIndex(d.TargetARN, ":")+1:]
		in := sqs.SendInput{Body: d.Input}
		if len(d.Attributes) > 0 {
			in.Attributes = map[string]sqs.MessageAttribute{}
			for k, v := range d.Attributes {
				in.Attributes[k] = sqs.MessageAttribute{DataType: "String", StringValue: aws.String(v)}
			}
		}
		if strings.HasSuffix(name, ".fifo") {
			in.GroupID, in.DeduplicationID = d.MessageGroupID, d.EventID
		}
		_, err := queues.Send(name, in)
		return err
	})
	srv := httptest.NewServer(gateway.New(queues, bus))
	t.Cleanup(srv.Close)
	creds := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
	})
	return &env{
		clock: c, svc: bus, queues: queues,
		eb:  awsevents.New(awsevents.Options{Region: identity.Region, BaseEndpoint: aws.String(srv.URL), Credentials: creds}),
		sqs: awssqs.New(awssqs.Options{Region: identity.Region, BaseEndpoint: aws.String(srv.URL), Credentials: creds}),
	}
}

func (e *env) createQueue(t *testing.T, name string, attrs map[string]string) string {
	t.Helper()
	if err := e.queues.CreateQueue(name, attrs); err != nil {
		t.Fatalf("CreateQueue(%q): %v", name, err)
	}
	return identity.ARN("sqs", name)
}

// receive takes every message waiting on a queue.
func (e *env) receive(t *testing.T, name string) []sqs.Received {
	t.Helper()
	msgs, err := e.queues.Receive(t.Context(), name, sqs.ReceiveInput{Max: 10, Wait: aws.Duration(0)})
	if err != nil {
		t.Fatalf("Receive(%q): %v", name, err)
	}
	return msgs
}

func (e *env) putRule(t *testing.T, in *awsevents.PutRuleInput) string {
	t.Helper()
	out, err := e.eb.PutRule(t.Context(), in)
	if err != nil {
		t.Fatalf("PutRule(%s): %v", aws.ToString(in.Name), err)
	}
	return aws.ToString(out.RuleArn)
}

func (e *env) putTargets(t *testing.T, bus, rule string, targets ...types.Target) {
	t.Helper()
	in := &awsevents.PutTargetsInput{Rule: aws.String(rule), Targets: targets}
	if bus != "" {
		in.EventBusName = aws.String(bus)
	}
	out, err := e.eb.PutTargets(t.Context(), in)
	if err != nil {
		t.Fatalf("PutTargets(%s): %v", rule, err)
	}
	if out.FailedEntryCount != 0 {
		t.Fatalf("PutTargets(%s): %d failed: %+v", rule, out.FailedEntryCount, out.FailedEntries)
	}
}

func (e *env) putEvent(t *testing.T, entry types.PutEventsRequestEntry) string {
	t.Helper()
	out, err := e.eb.PutEvents(t.Context(), &awsevents.PutEventsInput{Entries: []types.PutEventsRequestEntry{entry}})
	if err != nil {
		t.Fatalf("PutEvents: %v", err)
	}
	if out.FailedEntryCount != 0 {
		t.Fatalf("PutEvents: entry failed: %s %s", aws.ToString(out.Entries[0].ErrorCode), aws.ToString(out.Entries[0].ErrorMessage))
	}
	return aws.ToString(out.Entries[0].EventId)
}
