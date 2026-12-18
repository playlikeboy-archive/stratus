package kinesis_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

const streamARNPrefix = "arn:aws:kinesis:eu-central-1:000000000000:stream/"

func (e *env) register(t *testing.T, stream, name string) *types.Consumer {
	t.Helper()
	out, err := e.client.RegisterStreamConsumer(t.Context(), &sdk.RegisterStreamConsumerInput{
		StreamARN: aws.String(streamARNPrefix + stream), ConsumerName: aws.String(name),
	})
	if err != nil {
		t.Fatalf("RegisterStreamConsumer(%s): %v", name, err)
	}
	return out.Consumer
}

func TestSDKStreamConsumers(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "orders", 1)
	c := e.register(t, "orders", "billing")
	wantARN := fmt.Sprintf("%sorders/consumer/billing:%d", streamARNPrefix, start.Unix())
	if *c.ConsumerARN != wantARN || c.ConsumerStatus != types.ConsumerStatusActive || !c.ConsumerCreationTimestamp.Equal(start) {
		t.Fatalf("consumer = %+v, want ARN %s", c, wantARN)
	}

	var inUse *types.ResourceInUseException
	if _, err := e.client.RegisterStreamConsumer(ctx, &sdk.RegisterStreamConsumerInput{
		StreamARN: aws.String(streamARNPrefix + "orders"), ConsumerName: aws.String("billing"),
	}); !errors.As(err, &inUse) {
		t.Fatalf("registering a name twice: %v, want ResourceInUseException", err)
	}
	var notFound *types.ResourceNotFoundException
	if _, err := e.client.RegisterStreamConsumer(ctx, &sdk.RegisterStreamConsumerInput{
		StreamARN: aws.String(streamARNPrefix + "missing"), ConsumerName: aws.String("x"),
	}); !errors.As(err, &notFound) {
		t.Fatalf("registering on an unknown stream: %v, want ResourceNotFoundException", err)
	}
	var validation *types.ValidationException
	if _, err := e.client.RegisterStreamConsumer(ctx, &sdk.RegisterStreamConsumerInput{
		StreamARN: aws.String(streamARNPrefix + "orders"), ConsumerName: aws.String("bad name"),
	}); !errors.As(err, &validation) {
		t.Fatalf("a name with a space: %v, want ValidationException", err)
	}

	byARN, err := e.client.DescribeStreamConsumer(ctx, &sdk.DescribeStreamConsumerInput{ConsumerARN: c.ConsumerARN})
	if err != nil || *byARN.ConsumerDescription.ConsumerName != "billing" || *byARN.ConsumerDescription.StreamARN != streamARNPrefix+"orders" ||
		byARN.ConsumerDescription.ConsumerStatus != types.ConsumerStatusActive {
		t.Fatalf("DescribeStreamConsumer by ARN: %+v, %v", byARN, err)
	}
	byName, err := e.client.DescribeStreamConsumer(ctx, &sdk.DescribeStreamConsumerInput{
		StreamARN: aws.String(streamARNPrefix + "orders"), ConsumerName: aws.String("billing"),
	})
	if err != nil || *byName.ConsumerDescription.ConsumerARN != wantARN {
		t.Fatalf("DescribeStreamConsumer by name: %+v, %v", byName, err)
	}
	if _, err := e.client.DescribeStreamConsumer(ctx, &sdk.DescribeStreamConsumerInput{
		ConsumerARN: aws.String(strings.Replace(wantARN, "billing:", "billing:1", 1)),
	}); !errors.As(err, &notFound) {
		t.Fatalf("a consumer ARN of another registration: %v, want ResourceNotFoundException", err)
	}

	for i := range 4 {
		e.register(t, "orders", fmt.Sprintf("c%d", i))
	}
	var names []string
	in := &sdk.ListStreamConsumersInput{StreamARN: aws.String(streamARNPrefix + "orders"), MaxResults: aws.Int32(2)}
	for {
		out, err := e.client.ListStreamConsumers(ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range out.Consumers {
			names = append(names, *c.ConsumerName)
		}
		if out.NextToken == nil {
			break
		}
		in.NextToken = out.NextToken
	}
	if strings.Join(names, ",") != "billing,c0,c1,c2,c3" {
		t.Fatalf("ListStreamConsumers = %v", names)
	}
	sum, err := e.client.DescribeStreamSummary(ctx, &sdk.DescribeStreamSummaryInput{StreamName: aws.String("orders")})
	if err != nil || *sum.StreamDescriptionSummary.ConsumerCount != 5 {
		t.Fatalf("ConsumerCount: %+v, %v", sum, err)
	}

	if _, err := e.client.DeregisterStreamConsumer(ctx, &sdk.DeregisterStreamConsumerInput{ConsumerARN: c.ConsumerARN}); err != nil {
		t.Fatalf("DeregisterStreamConsumer: %v", err)
	}
	if _, err := e.client.DeregisterStreamConsumer(ctx, &sdk.DeregisterStreamConsumerInput{
		StreamARN: aws.String(streamARNPrefix + "orders"), ConsumerName: aws.String("c0"),
	}); err != nil {
		t.Fatalf("DeregisterStreamConsumer by name: %v", err)
	}
	if _, err := e.client.DescribeStreamConsumer(ctx, &sdk.DescribeStreamConsumerInput{ConsumerARN: c.ConsumerARN}); !errors.As(err, &notFound) {
		t.Fatalf("a deregistered consumer: %v, want ResourceNotFoundException", err)
	}
	if _, err := e.client.DeregisterStreamConsumer(ctx, &sdk.DeregisterStreamConsumerInput{ConsumerARN: c.ConsumerARN}); !errors.As(err, &notFound) {
		t.Fatalf("deregistering twice: %v, want ResourceNotFoundException", err)
	}

	// A stream with consumers is deleted only when that is asked for.
	if _, err := e.client.DeleteStream(ctx, &sdk.DeleteStreamInput{StreamName: aws.String("orders")}); !errors.As(err, &inUse) {
		t.Fatalf("deleting a stream with consumers: %v, want ResourceInUseException", err)
	}
	if _, err := e.client.DeleteStream(ctx, &sdk.DeleteStreamInput{
		StreamName: aws.String("orders"), EnforceConsumerDeletion: aws.Bool(true),
	}); err != nil {
		t.Fatalf("DeleteStream with EnforceConsumerDeletion: %v", err)
	}
}

func TestSDKConsumerLimit(t *testing.T) {
	e := newEnv(t)
	e.createStream(t, "orders", 1)
	for i := range 20 {
		e.register(t, "orders", fmt.Sprintf("c%d", i))
	}
	var limit *types.LimitExceededException
	if _, err := e.client.RegisterStreamConsumer(t.Context(), &sdk.RegisterStreamConsumerInput{
		StreamARN: aws.String(streamARNPrefix + "orders"), ConsumerName: aws.String("one-too-many"),
	}); !errors.As(err, &limit) {
		t.Fatalf("21st consumer: %v, want LimitExceededException", err)
	}
}
