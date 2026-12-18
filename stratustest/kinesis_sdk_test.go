package stratustest_test

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/stratus-emulator/stratus/stratustest"
)

const kinesisManifest = `
kinesis:
  streams:
    - name: orders
      shards: 2
`

// protocols records the protocol of every response it carries.
type protocols struct {
	next http.RoundTripper
	mu   sync.Mutex
	seen map[string]bool
}

func (p *protocols) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := p.next.RoundTrip(r)
	if err == nil {
		p.mu.Lock()
		p.seen[resp.Proto] = true
		p.mu.Unlock()
	}
	return resp, err
}

func kinesisClient(srv *stratustest.Server, transport http.RoundTripper) *kinesis.Client {
	return kinesis.New(kinesis.Options{
		Region:       stratustest.Region,
		BaseEndpoint: aws.String(srv.URL),
		HTTPClient:   &http.Client{Transport: transport},
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	})
}

// An enhanced fan-out consumer follows a stream through a reshard: it
// subscribes to the open shards, gets the records put after it subscribed,
// reaches the end of a split shard and goes on with its children.
func TestSDKEnhancedFanOutAcrossAReshard(t *testing.T) {
	h2c := &http.Transport{Protocols: new(http.Protocols)}
	h2c.Protocols.SetUnencryptedHTTP2(true)
	for _, c := range []struct {
		name      string
		opts      []stratustest.Option
		transport func(*stratustest.Server) http.RoundTripper
		proto     string
	}{
		{"HTTP/1.1", nil, func(*stratustest.Server) http.RoundTripper { return http.DefaultTransport.(*http.Transport).Clone() }, "HTTP/1.1"},
		{"h2c", nil, func(*stratustest.Server) http.RoundTripper { return h2c.Clone() }, "HTTP/2.0"},
		{"HTTPS", []stratustest.Option{stratustest.WithTLS()}, func(s *stratustest.Server) http.RoundTripper {
			tr := s.Client().Transport.(*http.Transport).Clone()
			tr.Protocols = new(http.Protocols)
			tr.Protocols.SetHTTP2(true)
			return tr
		}, "HTTP/2.0"},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv := stratustest.Start(t, append(c.opts, stratustest.WithManifest(kinesisManifest))...)
			rec := &protocols{next: c.transport(srv), seen: map[string]bool{}}
			client := kinesisClient(srv, rec)
			testFanOut(t, client)
			rec.mu.Lock()
			defer rec.mu.Unlock()
			if len(rec.seen) != 1 || !rec.seen[c.proto] {
				t.Fatalf("responses came over %v, want %s only", rec.seen, c.proto)
			}
		})
	}
}

func testFanOut(t *testing.T, client *kinesis.Client) {
	ctx := t.Context()
	streamARN := aws.String("arn:aws:kinesis:" + stratustest.Region + ":" + stratustest.Account + ":stream/orders")
	reg, err := client.RegisterStreamConsumer(ctx, &kinesis.RegisterStreamConsumerInput{StreamARN: streamARN, ConsumerName: aws.String("app")})
	if err != nil {
		t.Fatalf("RegisterStreamConsumer: %v", err)
	}
	// One client per subscription: the SDK's clients share an event stream
	// decoder between their streams.
	sub, err := kinesis.New(client.Options()).SubscribeToShard(ctx, &kinesis.SubscribeToShardInput{
		ConsumerARN: reg.Consumer.ConsumerARN, ShardId: aws.String("shardId-000000000000"),
		StartingPosition: &types.StartingPosition{Type: types.ShardIteratorTypeLatest},
	})
	if err != nil {
		t.Fatalf("SubscribeToShard: %v", err)
	}
	stream := sub.GetStream()
	defer func() { _ = stream.Close() }()

	put := func(data string) {
		if _, err := client.PutRecord(ctx, &kinesis.PutRecordInput{
			StreamARN: streamARN, PartitionKey: aws.String("k"), ExplicitHashKey: aws.String("0"), Data: []byte(data),
		}); err != nil {
			t.Fatalf("PutRecord: %v", err)
		}
	}
	put("after-subscribe")
	var got []string
	var last *types.SubscribeToShardEvent
	deadline := time.After(10 * time.Second)
	for len(got) == 0 {
		select {
		case ev, ok := <-stream.Events():
			if !ok {
				t.Fatalf("the stream ended early: %v", stream.Err())
			}
			e := ev.(*types.SubscribeToShardEventStreamMemberSubscribeToShardEvent).Value
			for _, r := range e.Records {
				got = append(got, string(r.Data))
			}
		case <-deadline:
			t.Fatal("no record within 10 seconds")
		}
	}
	if got[0] != "after-subscribe" {
		t.Fatalf("records = %v", got)
	}

	if _, err := client.UpdateShardCount(ctx, &kinesis.UpdateShardCountInput{
		StreamARN: streamARN, TargetShardCount: aws.Int32(4), ScalingType: types.ScalingTypeUniformScaling,
	}); err != nil {
		t.Fatalf("UpdateShardCount: %v", err)
	}
	for ev := range stream.Events() {
		e := ev.(*types.SubscribeToShardEventStreamMemberSubscribeToShardEvent).Value
		last = &e
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("stream error: %v", err)
	}
	if last == nil || len(last.ChildShards) != 2 || last.ContinuationSequenceNumber != nil {
		t.Fatalf("last event = %+v", last)
	}
	child := last.ChildShards[0].ShardId
	put("in-child")
	out, err := client.GetShardIterator(ctx, &kinesis.GetShardIteratorInput{
		StreamARN: streamARN, ShardId: child, ShardIteratorType: types.ShardIteratorTypeTrimHorizon,
	})
	if err != nil {
		t.Fatal(err)
	}
	recs, err := client.GetRecords(ctx, &kinesis.GetRecordsInput{StreamARN: streamARN, ShardIterator: out.ShardIterator})
	if err != nil || len(recs.Records) != 1 || string(recs.Records[0].Data) != "in-child" {
		t.Fatalf("child %s: %+v, %v", *child, recs, err)
	}
	shards, err := client.ListShards(ctx, &kinesis.ListShardsInput{
		StreamARN: streamARN, ShardFilter: &types.ShardFilter{Type: types.ShardFilterTypeAtLatest},
	})
	if err != nil || len(shards.Shards) != 4 {
		t.Fatalf("open shards after UpdateShardCount: %+v, %v", shards, err)
	}

	var inUse *types.ResourceInUseException
	if _, err := client.DeleteStream(ctx, &kinesis.DeleteStreamInput{StreamARN: streamARN}); !errors.As(err, &inUse) {
		t.Fatalf("DeleteStream with a consumer: %v, want ResourceInUseException", err)
	}
}
