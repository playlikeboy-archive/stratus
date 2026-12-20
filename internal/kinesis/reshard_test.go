package kinesis

import (
	"encoding/json"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// A snapshot keeps the shard lineage, closed shards, consumers, metrics and
// policies, and records go on to the open shards after Restore.
func TestASnapshotKeepsLineageAndConsumers(t *testing.T) {
	s, clk := newTestService(t, 2)
	mustPut(t, s, "k", "a")
	if _, err := s.splitShard(splitShardInput{streamRef: streamRef{StreamName: "orders"}, ShardToSplit: "shardId-000000000000", NewStartingHashKey: "1000"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.mergeShards(mergeShardsInput{streamRef: streamRef{StreamName: "orders"}, ShardToMerge: "shardId-000000000003", AdjacentShardToMerge: "shardId-000000000001"}); err != nil {
		t.Fatal(err)
	}
	st := mustStream(t, s)
	if _, err := s.registerStreamConsumer(registerConsumerInput{StreamARN: st.arn, ConsumerName: "reader", Tags: map[string]string{"a": "b"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.enableEnhancedMonitoring(monitoringInput{streamRef: streamRef{StreamName: "orders"}, ShardLevelMetrics: []string{"IncomingBytes"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.putResourcePolicy(putPolicyInput{ResourceARN: st.arn, Policy: `{"Statement":[]}`}); err != nil {
		t.Fatal(err)
	}
	data, err := s.Snapshot(nil)
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Minute)
	next := New(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}, clk)
	if err := next.Restore(data, nil); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	got := mustStream(t, next)
	if len(got.shards) != 5 || got.openCount() != 2 || len(got.consumers) != 1 || got.consumers[0].tags["a"] != "b" ||
		got.consumers[0].arn != st.consumers[0].arn || got.policy != `{"Statement":[]}` || strings.Join(got.metrics, ",") != "IncomingBytes" {
		t.Fatalf("restored: %d shards, %d open, consumers %v, policy %q, metrics %v", len(got.shards), got.openCount(), got.consumers, got.policy, got.metrics)
	}
	for i, sh := range got.shards {
		was := st.shards[i]
		if sh.parent != was.parent || sh.adjacentParent != was.adjacentParent || sh.closed != was.closed ||
			sh.endSeq != was.endSeq || sh.startSeq != was.startSeq || !sh.created.Equal(was.created) || !sh.closedAt.Equal(was.closedAt) {
			t.Fatalf("shard %d restored as %+v, was %+v", i, sh, was)
		}
	}
	for _, pk := range []string{"x", "y", "z", "k"} {
		p := mustPut(t, next, pk, "after")
		if idx, _ := parseShardID(p.shard); got.shards[idx].closed {
			t.Fatalf("a record went to the closed shard %s", p.shard)
		}
	}
}

// A state written in format 1, before closed shards and consumers, still loads.
func TestRestoreReadsFormat1(t *testing.T) {
	s, _ := newTestService(t, 2)
	mustPut(t, s, "k", "a")
	data, err := s.Snapshot(nil)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	raw["format"] = 1
	for _, st := range raw["streams"].([]any) {
		for _, sh := range st.(map[string]any)["shards"].([]any) {
			delete(sh.(map[string]any), "startSeq")
			delete(sh.(map[string]any), "created")
		}
	}
	old, _ := json.Marshal(raw)
	next := New(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}, s.clock)
	if err := next.Restore(old, nil); err != nil {
		t.Fatalf("Restore of format 1: %v", err)
	}
	got := mustStream(t, next)
	if got.openCount() != 2 || got.shards[1].startSeq != got.firstSeq || !got.shards[1].created.Equal(got.created) {
		t.Fatalf("format 1 restored: %d open, start %d (first %d)", got.openCount(), got.shards[1].startSeq, got.firstSeq)
	}
	if err := next.Restore([]byte(`{"format":3}`), nil); err == nil {
		t.Fatal("format 3 was read")
	}
}

func TestGoAPIReadsThroughTheLineage(t *testing.T) {
	s, _ := newTestService(t, 1)
	changes, err := s.Changes("orders")
	if err != nil {
		t.Fatal(err)
	}
	shard, seq, err := s.PutRecord("orders", "k", []byte("a"))
	if err != nil || shard != "shardId-000000000000" || len(seq) != 56 {
		t.Fatalf("PutRecord = %s %s %v", shard, seq, err)
	}
	select {
	case <-changes:
	default:
		t.Fatal("Changes was not closed by a put")
	}
	if _, _, err := s.PutRecord(mustStream(t, s).arn, "k", []byte("b")); err != nil {
		t.Fatalf("PutRecord by ARN: %v", err)
	}

	batch, err := s.ReadShard("orders", "shardId-000000000000", Position{Type: "TRIM_HORIZON"}, 1)
	if err != nil || len(batch.Records) != 1 || string(batch.Records[0].Data) != "a" || batch.ShardEnded ||
		batch.Next.Type != "AFTER_SEQUENCE_NUMBER" || batch.Next.SequenceNumber != seq {
		t.Fatalf("first read = %+v, %v", batch, err)
	}
	if _, err := s.updateShardCount(updateShardCountInput{streamRef: streamRef{StreamName: "orders"}, TargetShardCount: ptr(2), ScalingType: "UNIFORM_SCALING"}); err != nil {
		t.Fatal(err)
	}
	batch, err = s.ReadShard("orders", "shardId-000000000000", batch.Next, 0)
	if err != nil || len(batch.Records) != 1 || string(batch.Records[0].Data) != "b" || !batch.ShardEnded ||
		strings.Join(batch.Children, ",") != "shardId-000000000001,shardId-000000000002" {
		t.Fatalf("last read = %+v, %v", batch, err)
	}
	// An empty read keeps its place: what is put afterwards is read next.
	empty, err := s.ReadShard("orders", "shardId-000000000001", Position{Type: "LATEST"}, 0)
	if err != nil || len(empty.Records) != 0 || empty.ShardEnded {
		t.Fatalf("LATEST read = %+v, %v", empty, err)
	}
	if _, err := s.put(mustStream(t, s), []entry{{data: []byte("c"), pk: "k", hash: big.NewInt(0)}}, false); err != nil {
		t.Fatal(err)
	}
	after, err := s.ReadShard("orders", "shardId-000000000001", empty.Next, 0)
	if err != nil || len(after.Records) != 1 || string(after.Records[0].Data) != "c" {
		t.Fatalf("read after an empty read = %+v, %v", after, err)
	}

	if name, err := s.StreamName(mustStream(t, s).arn); err != nil || name != "orders" {
		t.Fatalf("StreamName(arn) = %q, %v", name, err)
	}
	if _, err := s.ReadShard("orders", "shardId-000000000009", Position{Type: "TRIM_HORIZON"}, 0); code(err) != "ResourceNotFoundException" {
		t.Fatalf("unknown shard: %v", err)
	}
	if _, err := s.ReadShard("missing", "shardId-000000000000", Position{Type: "TRIM_HORIZON"}, 0); code(err) != "ResourceNotFoundException" {
		t.Fatalf("unknown stream: %v", err)
	}
	if _, err := s.ReadShard("orders", "shardId-000000000000", Position{Type: "SOMEWHERE"}, 0); code(err) != "InvalidArgumentException" {
		t.Fatalf("unknown position: %v", err)
	}
}

func ptr[T any](v T) *T { return &v }
