package kinesis_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/kinesis"
)

// subscribe opens a subscription on a client of its own: the SDK's clients
// (v1.60.0) share one event stream decoder between their open streams, so two
// subscriptions of one client race in the SDK.
func (e *env) subscribe(t *testing.T, consumerARN, shard string, pos *types.StartingPosition) *sdk.SubscribeToShardEventStream {
	t.Helper()
	out, err := sdk.New(e.client.Options()).SubscribeToShard(t.Context(), &sdk.SubscribeToShardInput{
		ConsumerARN: aws.String(consumerARN), ShardId: aws.String(shard), StartingPosition: pos,
	})
	if err != nil {
		t.Fatalf("SubscribeToShard: %v", err)
	}
	stream := out.GetStream()
	t.Cleanup(func() { _ = stream.Close() })
	return stream
}

// next is the stream's next event, or nil once the stream ended.
func next(t *testing.T, stream *sdk.SubscribeToShardEventStream) *types.SubscribeToShardEvent {
	t.Helper()
	select {
	case ev, ok := <-stream.Events():
		if !ok {
			return nil
		}
		v, isEvent := ev.(*types.SubscribeToShardEventStreamMemberSubscribeToShardEvent)
		if !isEvent {
			t.Fatalf("unexpected event %T", ev)
		}
		return &v.Value
	case <-time.After(5 * time.Second):
		t.Fatal("no event within 5 seconds")
	}
	return nil
}

// nextWithRecords skips events without records.
func nextWithRecords(t *testing.T, stream *sdk.SubscribeToShardEventStream) *types.SubscribeToShardEvent {
	t.Helper()
	for {
		ev := next(t, stream)
		if ev == nil || len(ev.Records) > 0 {
			return ev
		}
	}
}

func datasOf(records []types.Record) []string {
	out := make([]string, len(records))
	for i, r := range records {
		out[i] = string(r.Data)
	}
	return out
}

func trimHorizon() *types.StartingPosition {
	return &types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon}
}

func testSubscriptionStreams(t *testing.T, e *env) {
	ctx := t.Context()
	e.createStream(t, "orders", 1)
	c := e.register(t, "orders", "billing")
	for _, d := range []string{"a", "b", "c"} {
		e.putAt(t, "orders", "0", d)
	}

	stream := e.subscribe(t, *c.ConsumerARN, "shardId-000000000000", trimHorizon())
	first := nextWithRecords(t, stream)
	if first == nil {
		t.Fatalf("the stream ended: %v", stream.Err())
	}
	if got := datasOf(first.Records); len(got) != 3 || got[0] != "a" || got[2] != "c" {
		t.Fatalf("first event records = %v", got)
	}
	if *first.ContinuationSequenceNumber != *first.Records[2].SequenceNumber || first.MillisBehindLatest == nil || first.ChildShards != nil {
		t.Fatalf("first event = %+v", first)
	}

	// Records put after the subscription began are pushed.
	put := e.putAt(t, "orders", "0", "d")
	ev := nextWithRecords(t, stream)
	if ev == nil {
		t.Fatalf("the stream ended: %v", stream.Err())
	}
	if got := datasOf(ev.Records); len(got) != 1 || got[0] != "d" || *ev.ContinuationSequenceNumber != *put.SequenceNumber {
		t.Fatalf("pushed event = %v, continuation %s", got, *ev.ContinuationSequenceNumber)
	}

	// The continuation number resumes the next subscription after it.
	e.clock.Advance(5 * time.Second)
	e.putAt(t, "orders", "0", "e")
	again := e.subscribe(t, *c.ConsumerARN, "shardId-000000000000", &types.StartingPosition{
		Type: types.ShardIteratorTypeAfterSequenceNumber, SequenceNumber: ev.ContinuationSequenceNumber,
	})
	if got := datasOf(nextWithRecords(t, again).Records); len(got) != 1 || got[0] != "e" {
		t.Fatalf("resumed subscription = %v", got)
	}
	// The newer subscription ended the older one.
	for next(t, stream) != nil {
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("the replaced stream ended with %v", err)
	}
	_ = ctx
}

func TestSDKSubscribeToShardHTTP1(t *testing.T) {
	testSubscriptionStreams(t, newEnv(t))
}

// protoRecorder remembers the protocol of the responses it carried.
type protoRecorder struct {
	next   http.RoundTripper
	mu     sync.Mutex
	protos map[string]bool
}

func (p *protoRecorder) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := p.next.RoundTrip(r)
	if err == nil {
		p.mu.Lock()
		p.protos[resp.Proto] = true
		p.mu.Unlock()
	}
	return resp, err
}

// newHTTP2Env serves the service over HTTP/2 only: over TLS, negotiated by
// ALPN, or over cleartext with prior knowledge (h2c), as the AWS SDK for Java
// v2's async client, and so the KCL, speaks it.
func newHTTP2Env(t *testing.T, useTLS bool) (*env, *protoRecorder) {
	t.Helper()
	clk := clock.NewFake(start)
	svc := kinesis.New(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}, clk)
	srv := httptest.NewUnstartedServer(gateway.New(svc))
	var transport *http.Transport
	if useTLS {
		srv.EnableHTTP2 = true
		srv.StartTLS()
		transport = srv.Client().Transport.(*http.Transport).Clone()
		transport.Protocols = new(http.Protocols)
		transport.Protocols.SetHTTP2(true)
	} else {
		srv.Config.Protocols = new(http.Protocols)
		srv.Config.Protocols.SetHTTP1(true)
		srv.Config.Protocols.SetUnencryptedHTTP2(true)
		srv.Start()
		transport = &http.Transport{Protocols: new(http.Protocols)}
		transport.Protocols.SetUnencryptedHTTP2(true)
	}
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	rec := &protoRecorder{next: transport, protos: map[string]bool{}}
	client := sdk.New(sdk.Options{
		Region:       awsapi.DefaultRegion,
		BaseEndpoint: aws.String(srv.URL),
		HTTPClient:   &http.Client{Transport: rec},
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	})
	return &env{client: client, svc: svc, clock: clk, url: srv.URL}, rec
}

func TestSDKSubscribeToShardHTTP2(t *testing.T) {
	for name, useTLS := range map[string]bool{"h2c": false, "TLS": true} {
		t.Run(name, func(t *testing.T) {
			e, rec := newHTTP2Env(t, useTLS)
			testSubscriptionStreams(t, e)
			rec.mu.Lock()
			defer rec.mu.Unlock()
			if len(rec.protos) != 1 || !rec.protos["HTTP/2.0"] {
				t.Fatalf("responses came over %v, want HTTP/2.0 only", rec.protos)
			}
		})
	}
}

func TestSDKSubscribeToShardErrors(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "orders", 1)
	c := e.register(t, "orders", "billing")
	subscribe := func(arn, shard string, pos *types.StartingPosition) error {
		out, err := sdk.New(e.client.Options()).SubscribeToShard(ctx, &sdk.SubscribeToShardInput{
			ConsumerARN: aws.String(arn), ShardId: aws.String(shard), StartingPosition: pos,
		})
		if err == nil {
			_ = out.GetStream().Close()
		}
		return err
	}
	var notFound *types.ResourceNotFoundException
	if err := subscribe(streamARNPrefix+"orders/consumer/nobody:1", "shardId-000000000000", trimHorizon()); !errors.As(err, &notFound) {
		t.Errorf("unknown consumer: %v, want ResourceNotFoundException", err)
	}
	if err := subscribe(*c.ConsumerARN, "shardId-000000000005", trimHorizon()); !errors.As(err, &notFound) {
		t.Errorf("unknown shard: %v, want ResourceNotFoundException", err)
	}
	var invalid *types.InvalidArgumentException
	if err := subscribe(*c.ConsumerARN, "shardId-000000000000", &types.StartingPosition{Type: types.ShardIteratorTypeAtSequenceNumber}); !errors.As(err, &invalid) {
		t.Errorf("AT_SEQUENCE_NUMBER without a number: %v, want InvalidArgumentException", err)
	}
	if err := subscribe(*c.ConsumerARN, "shardId-000000000000", &types.StartingPosition{
		Type: types.ShardIteratorTypeAtSequenceNumber, SequenceNumber: aws.String("1"),
	}); !errors.As(err, &invalid) {
		t.Errorf("a number of no stream: %v, want InvalidArgumentException", err)
	}
	var validation *types.ValidationException
	if err := subscribe("arn:aws:kinesis:nonsense", "shardId-000000000000", trimHorizon()); !errors.As(err, &validation) {
		t.Errorf("a malformed consumer ARN: %v, want ValidationException", err)
	}

	// A second subscription of the consumer and shard within 5 seconds is
	// refused; after 5 seconds it replaces the first.
	if err := subscribe(*c.ConsumerARN, "shardId-000000000000", trimHorizon()); err != nil {
		t.Fatalf("SubscribeToShard: %v", err)
	}
	e.clock.Advance(4 * time.Second)
	var inUse *types.ResourceInUseException
	if err := subscribe(*c.ConsumerARN, "shardId-000000000000", trimHorizon()); !errors.As(err, &inUse) {
		t.Errorf("resubscribing within 5 s: %v, want ResourceInUseException", err)
	}
	e.clock.Advance(time.Second)
	if err := subscribe(*c.ConsumerARN, "shardId-000000000000", trimHorizon()); err != nil {
		t.Errorf("resubscribing after 5 s: %v", err)
	}
}

// At the end of a closed shard the last event names the child shards, has no
// continuation, and the stream ends.
func TestSDKSubscribeToShardEndsWithChildShards(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "orders", 1)
	c := e.register(t, "orders", "billing")
	e.putAt(t, "orders", "0", "a")
	stream := e.subscribe(t, *c.ConsumerARN, "shardId-000000000000", trimHorizon())
	if got := datasOf(nextWithRecords(t, stream).Records); len(got) != 1 {
		t.Fatalf("first records = %v", got)
	}
	e.putAt(t, "orders", "0", "b")
	if _, err := e.client.SplitShard(ctx, &sdk.SplitShardInput{
		StreamName: aws.String("orders"), ShardToSplit: aws.String("shardId-000000000000"), NewStartingHashKey: aws.String(half.String()),
	}); err != nil {
		t.Fatal(err)
	}
	var last *types.SubscribeToShardEvent
	var records []string
	for ev := next(t, stream); ev != nil; ev = next(t, stream) {
		records = append(records, datasOf(ev.Records)...)
		last = ev
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("stream error: %v", err)
	}
	if len(records) != 1 || records[0] != "b" {
		t.Fatalf("records before the end: %v", records)
	}
	if last == nil || last.ContinuationSequenceNumber != nil || len(last.ChildShards) != 2 ||
		*last.ChildShards[0].ShardId != "shardId-000000000001" || *last.ChildShards[1].ShardId != "shardId-000000000002" {
		t.Fatalf("last event = %+v", last)
	}
}

// A stream deleted under a subscription ends it with ResourceNotFoundException.
func TestSDKSubscribeToShardStreamDeleted(t *testing.T) {
	e := newEnv(t)
	e.createStream(t, "orders", 1)
	c := e.register(t, "orders", "billing")
	stream := e.subscribe(t, *c.ConsumerARN, "shardId-000000000000", &types.StartingPosition{Type: types.ShardIteratorTypeLatest})
	if ev := next(t, stream); ev == nil || len(ev.Records) != 0 {
		t.Fatalf("first event = %+v", ev)
	}
	if _, err := e.client.DeleteStream(t.Context(), &sdk.DeleteStreamInput{
		StreamName: aws.String("orders"), EnforceConsumerDeletion: aws.Bool(true),
	}); err != nil {
		t.Fatal(err)
	}
	for next(t, stream) != nil {
	}
	var notFound *types.ResourceNotFoundException
	if err := stream.Err(); !errors.As(err, &notFound) {
		t.Fatalf("stream error = %v, want ResourceNotFoundException", err)
	}
}

// An idle subscription sends events without records, and ends after its
// lifetime.
func TestSDKSubscribeToShardHeartbeatAndLifetime(t *testing.T) {
	e := newEnv(t)
	kinesis.SetSubscriptionTimings(e.svc, 300*time.Millisecond, 50*time.Millisecond)
	e.createStream(t, "orders", 1)
	c := e.register(t, "orders", "billing")
	began := time.Now()
	stream := e.subscribe(t, *c.ConsumerARN, "shardId-000000000000", &types.StartingPosition{
		Type: types.ShardIteratorTypeAtTimestamp, Timestamp: aws.Time(start),
	})
	events := 0
	for ev := next(t, stream); ev != nil; ev = next(t, stream) {
		if len(ev.Records) != 0 || ev.ContinuationSequenceNumber == nil || *ev.MillisBehindLatest != 0 {
			t.Fatalf("idle event = %+v", ev)
		}
		events++
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("stream error: %v", err)
	}
	if took := time.Since(began); events < 3 || took < 300*time.Millisecond {
		t.Fatalf("%d events in %v", events, took)
	}
}
