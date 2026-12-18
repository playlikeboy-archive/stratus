package kinesis_test

import (
	"errors"
	"math/big"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

const maxHash = "340282366920938463463374607431768211455"

var half = new(big.Int).Lsh(big.NewInt(1), 127) // 2^127, the middle of the hash space

func (e *env) shards(t *testing.T, stream string, filter *types.ShardFilter) []types.Shard {
	t.Helper()
	var all []types.Shard
	in := &sdk.ListShardsInput{StreamName: aws.String(stream), ShardFilter: filter, MaxResults: aws.Int32(2)}
	for {
		out, err := e.client.ListShards(t.Context(), in)
		if err != nil {
			t.Fatalf("ListShards: %v", err)
		}
		all = append(all, out.Shards...)
		if out.NextToken == nil {
			return all
		}
		in = &sdk.ListShardsInput{NextToken: out.NextToken, MaxResults: aws.Int32(2)}
	}
}

func ids(shards []types.Shard) []string {
	out := make([]string, len(shards))
	for i, s := range shards {
		out[i] = *s.ShardId
	}
	return out
}

func openShards(shards []types.Shard) []types.Shard {
	var out []types.Shard
	for _, s := range shards {
		if s.SequenceNumberRange.EndingSequenceNumber == nil {
			out = append(out, s)
		}
	}
	return out
}

func (e *env) putAt(t *testing.T, stream, hashKey, data string) *sdk.PutRecordOutput {
	t.Helper()
	out, err := e.client.PutRecord(t.Context(), &sdk.PutRecordInput{
		StreamName: aws.String(stream), PartitionKey: aws.String("pk"), ExplicitHashKey: aws.String(hashKey), Data: []byte(data),
	})
	if err != nil {
		t.Fatalf("PutRecord: %v", err)
	}
	return out
}

func TestSDKSplitShard(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "orders", 1)
	before := e.putAt(t, "orders", "0", "before")

	e.clock.Advance(time.Second)
	if _, err := e.client.SplitShard(ctx, &sdk.SplitShardInput{
		StreamName: aws.String("orders"), ShardToSplit: aws.String("shardId-000000000000"), NewStartingHashKey: aws.String(half.String()),
	}); err != nil {
		t.Fatalf("SplitShard: %v", err)
	}

	desc, err := e.client.DescribeStream(ctx, &sdk.DescribeStreamInput{StreamName: aws.String("orders")})
	if err != nil {
		t.Fatal(err)
	}
	sh := desc.StreamDescription.Shards
	if len(sh) != 3 || desc.StreamDescription.StreamStatus != types.StreamStatusActive {
		t.Fatalf("shards after the split: %v", ids(sh))
	}
	parent, low, high := sh[0], sh[1], sh[2]
	if parent.SequenceNumberRange.EndingSequenceNumber == nil {
		t.Fatal("the split shard is still open")
	}
	below := new(big.Int).Sub(half, big.NewInt(1)).String()
	if *low.ParentShardId != "shardId-000000000000" || *high.ParentShardId != "shardId-000000000000" ||
		low.AdjacentParentShardId != nil || *low.HashKeyRange.StartingHashKey != "0" || *low.HashKeyRange.EndingHashKey != below ||
		*high.HashKeyRange.StartingHashKey != half.String() || *high.HashKeyRange.EndingHashKey != maxHash {
		t.Fatalf("children: %+v %+v", low, high)
	}
	if low.SequenceNumberRange.EndingSequenceNumber != nil ||
		*low.SequenceNumberRange.StartingSequenceNumber <= *parent.SequenceNumberRange.EndingSequenceNumber {
		t.Fatalf("child sequence range %+v after parent %+v", low.SequenceNumberRange, parent.SequenceNumberRange)
	}
	sum, err := e.client.DescribeStreamSummary(ctx, &sdk.DescribeStreamSummaryInput{StreamName: aws.String("orders")})
	if err != nil || *sum.StreamDescriptionSummary.OpenShardCount != 2 {
		t.Fatalf("OpenShardCount: %+v %v", sum, err)
	}

	// Records go to the open children only.
	if got := *e.putAt(t, "orders", "0", "low").ShardId; got != "shardId-000000000001" {
		t.Fatalf("hash key 0 went to %s", got)
	}
	if got := *e.putAt(t, "orders", maxHash, "high").ShardId; got != "shardId-000000000002" {
		t.Fatalf("the last hash key went to %s", got)
	}
	if n, _ := e.svc.ShardCount("orders"); n != 2 {
		t.Fatalf("ShardCount = %d, want the 2 open shards", n)
	}

	// The parent keeps its records; reading to its end gives no next
	// iterator and names the children.
	it := e.iterator(t, "orders", "shardId-000000000000", types.ShardIteratorTypeTrimHorizon)
	out, err := e.client.GetRecords(ctx, &sdk.GetRecordsInput{ShardIterator: it})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Records) != 1 || *out.Records[0].SequenceNumber != *before.SequenceNumber || out.NextShardIterator != nil {
		t.Fatalf("closed shard read: %d records, next %v", len(out.Records), out.NextShardIterator)
	}
	if len(out.ChildShards) != 2 || *out.ChildShards[0].ShardId != "shardId-000000000001" ||
		!slices.Equal(out.ChildShards[1].ParentShards, []string{"shardId-000000000000"}) ||
		*out.ChildShards[1].HashKeyRange.StartingHashKey != half.String() {
		t.Fatalf("ChildShards = %+v", out.ChildShards)
	}
	// A read that stops before the end still has a next iterator.
	e.createStream(t, "two", 1)
	e.putAt(t, "two", "0", "a")
	e.putAt(t, "two", "0", "b")
	if _, err := e.client.SplitShard(ctx, &sdk.SplitShardInput{
		StreamName: aws.String("two"), ShardToSplit: aws.String("shardId-000000000000"), NewStartingHashKey: aws.String("1000"),
	}); err != nil {
		t.Fatal(err)
	}
	first, err := e.client.GetRecords(ctx, &sdk.GetRecordsInput{
		ShardIterator: e.iterator(t, "two", "shardId-000000000000", types.ShardIteratorTypeTrimHorizon), Limit: aws.Int32(1),
	})
	if err != nil || first.NextShardIterator == nil || first.ChildShards != nil {
		t.Fatalf("first page of a closed shard: %+v, %v", first, err)
	}
	last, err := e.client.GetRecords(ctx, &sdk.GetRecordsInput{ShardIterator: first.NextShardIterator})
	if err != nil || len(last.Records) != 1 || last.NextShardIterator != nil || len(last.ChildShards) != 2 {
		t.Fatalf("last page of a closed shard: %+v, %v", last, err)
	}
	// LATEST on a closed shard is its end at once.
	latest, err := e.client.GetRecords(ctx, &sdk.GetRecordsInput{
		ShardIterator: e.iterator(t, "two", "shardId-000000000000", types.ShardIteratorTypeLatest),
	})
	if err != nil || len(latest.Records) != 0 || latest.NextShardIterator != nil {
		t.Fatalf("LATEST of a closed shard: %+v, %v", latest, err)
	}
}

func TestSDKSplitShardErrors(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "orders", 1)
	split := func(stream, shard, key string) error {
		_, err := e.client.SplitShard(ctx, &sdk.SplitShardInput{
			StreamName: aws.String(stream), ShardToSplit: aws.String(shard), NewStartingHashKey: aws.String(key),
		})
		return err
	}
	var invalid *types.InvalidArgumentException
	for _, key := range []string{"0", "1", maxHash} {
		if err := split("orders", "shardId-000000000000", key); !errors.As(err, &invalid) {
			t.Errorf("split at %s: %v, want InvalidArgumentException", key, err)
		}
	}
	var validation *types.ValidationException
	if err := split("orders", "shardId-000000000000", "12x"); !errors.As(err, &validation) {
		t.Errorf("non-decimal key: %v, want ValidationException", err)
	}
	var notFound *types.ResourceNotFoundException
	if err := split("orders", "shardId-000000000009", "1000"); !errors.As(err, &notFound) {
		t.Errorf("unknown shard: %v, want ResourceNotFoundException", err)
	}
	if err := split("missing", "shardId-000000000000", "1000"); !errors.As(err, &notFound) {
		t.Errorf("unknown stream: %v, want ResourceNotFoundException", err)
	}
	if err := split("orders", "shardId-000000000000", "2"); err != nil {
		t.Fatalf("split at 2: %v", err)
	}
	var inUse *types.ResourceInUseException
	if err := split("orders", "shardId-000000000000", "1000"); !errors.As(err, &inUse) {
		t.Errorf("splitting a closed shard: %v, want ResourceInUseException", err)
	}

	if _, err := e.client.CreateStream(ctx, &sdk.CreateStreamInput{
		StreamName: aws.String("auto"), StreamModeDetails: &types.StreamModeDetails{StreamMode: types.StreamModeOnDemand},
	}); err != nil {
		t.Fatal(err)
	}
	if err := split("auto", "shardId-000000000000", "1000"); !errors.As(err, &validation) {
		t.Errorf("splitting an ON_DEMAND stream: %v, want ValidationException", err)
	}
}

func TestSDKMergeShards(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "orders", 3)
	merge := func(a, b string) error {
		_, err := e.client.MergeShards(ctx, &sdk.MergeShardsInput{
			StreamName: aws.String("orders"), ShardToMerge: aws.String(a), AdjacentShardToMerge: aws.String(b),
		})
		return err
	}
	var invalid *types.InvalidArgumentException
	if err := merge("shardId-000000000000", "shardId-000000000002"); !errors.As(err, &invalid) {
		t.Fatalf("merging shards that do not touch: %v, want InvalidArgumentException", err)
	}
	var notFound *types.ResourceNotFoundException
	if err := merge("shardId-000000000000", "shardId-000000000007"); !errors.As(err, &notFound) {
		t.Fatalf("merging an unknown shard: %v, want ResourceNotFoundException", err)
	}
	if err := merge("shardId-000000000002", "shardId-000000000001"); err != nil {
		t.Fatalf("MergeShards: %v", err)
	}
	all := e.shards(t, "orders", nil)
	if len(all) != 4 {
		t.Fatalf("shards after the merge: %v", ids(all))
	}
	merged := all[3]
	if *merged.ShardId != "shardId-000000000003" || *merged.ParentShardId != "shardId-000000000002" ||
		*merged.AdjacentParentShardId != "shardId-000000000001" || *merged.HashKeyRange.StartingHashKey != *all[1].HashKeyRange.StartingHashKey ||
		*merged.HashKeyRange.EndingHashKey != maxHash {
		t.Fatalf("merged shard: %+v", merged)
	}
	if got := ids(openShards(all)); !slices.Equal(got, []string{"shardId-000000000000", "shardId-000000000003"}) {
		t.Fatalf("open shards: %v", got)
	}
	if got := *e.putAt(t, "orders", maxHash, "x").ShardId; got != "shardId-000000000003" {
		t.Fatalf("the last hash key went to %s", got)
	}
	var inUse *types.ResourceInUseException
	if err := merge("shardId-000000000000", "shardId-000000000001"); !errors.As(err, &inUse) {
		t.Fatalf("merging a closed shard: %v, want ResourceInUseException", err)
	}
	// Both parents end with the merged child.
	for _, parent := range []string{"shardId-000000000001", "shardId-000000000002"} {
		out, err := e.client.GetRecords(ctx, &sdk.GetRecordsInput{ShardIterator: e.iterator(t, "orders", parent, types.ShardIteratorTypeTrimHorizon)})
		if err != nil || out.NextShardIterator != nil || len(out.ChildShards) != 1 ||
			!slices.Equal(out.ChildShards[0].ParentShards, []string{"shardId-000000000002", "shardId-000000000001"}) {
			t.Fatalf("end of %s: %+v, %v", parent, out, err)
		}
	}
}

// uniform checks that the open shards split the hash space into n equal ranges.
func uniform(t *testing.T, open []types.Shard, n int) {
	t.Helper()
	if len(open) != n {
		t.Fatalf("%d open shards, want %d", len(open), n)
	}
	slices.SortFunc(open, func(a, b types.Shard) int {
		x, _ := new(big.Int).SetString(*a.HashKeyRange.StartingHashKey, 10)
		y, _ := new(big.Int).SetString(*b.HashKeyRange.StartingHashKey, 10)
		return x.Cmp(y)
	})
	space := new(big.Int).Lsh(big.NewInt(1), 128)
	for i, s := range open {
		start := new(big.Int).Div(new(big.Int).Mul(space, big.NewInt(int64(i))), big.NewInt(int64(n)))
		end := new(big.Int).Sub(new(big.Int).Div(new(big.Int).Mul(space, big.NewInt(int64(i+1))), big.NewInt(int64(n))), big.NewInt(1))
		if *s.HashKeyRange.StartingHashKey != start.String() || *s.HashKeyRange.EndingHashKey != end.String() {
			t.Fatalf("open shard %d: %s–%s, want %s–%s", i, *s.HashKeyRange.StartingHashKey, *s.HashKeyRange.EndingHashKey, start, end)
		}
	}
}

func TestSDKUpdateShardCount(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "orders", 3)
	e.putAt(t, "orders", "0", "old")
	scale := func(n int32) (*sdk.UpdateShardCountOutput, error) {
		return e.client.UpdateShardCount(ctx, &sdk.UpdateShardCountInput{
			StreamName: aws.String("orders"), TargetShardCount: aws.Int32(n), ScalingType: types.ScalingTypeUniformScaling,
		})
	}
	for _, n := range []int32{5, 8, 4, 3, 3} {
		before := len(openShards(e.shards(t, "orders", nil)))
		out, err := scale(n)
		if err != nil {
			t.Fatalf("UpdateShardCount(%d): %v", n, err)
		}
		if *out.CurrentShardCount != int32(before) || *out.TargetShardCount != n || *out.StreamName != "orders" {
			t.Fatalf("UpdateShardCount(%d) = %+v", n, out)
		}
		all := e.shards(t, "orders", nil)
		uniform(t, openShards(all), int(n))
		// Every shard but the first ones descends from listed shards.
		listed := map[string]bool{}
		for _, s := range all {
			for _, p := range []*string{s.ParentShardId, s.AdjacentParentShardId} {
				if p != nil && !listed[*p] {
					t.Fatalf("shard %s names %s, not listed before it", *s.ShardId, *p)
				}
			}
			listed[*s.ShardId] = true
		}
	}
	// The record of the first shard is still read through the lineage.
	if got := e.drain(t, "orders", "shardId-000000000000"); len(got) != 1 || string(got[0].Data) != "old" {
		t.Fatalf("records of the first shard: %v", got)
	}

	var limit *types.LimitExceededException
	if _, err := scale(7); !errors.As(err, &limit) {
		t.Errorf("3 to 7 shards: %v, want LimitExceededException", err)
	}
	if _, err := scale(1); !errors.As(err, &limit) {
		t.Errorf("3 to 1 shard: %v, want LimitExceededException", err)
	}
	var validation *types.ValidationException
	if _, err := e.client.UpdateShardCount(ctx, &sdk.UpdateShardCountInput{
		StreamName: aws.String("orders"), TargetShardCount: aws.Int32(4), ScalingType: "LUMPY",
	}); !errors.As(err, &validation) {
		t.Errorf("unknown scaling type: %v, want ValidationException", err)
	}
	if _, err := scale(0); !errors.As(err, &validation) {
		t.Errorf("0 shards: %v, want ValidationException", err)
	}
}

func TestSDKListShardsFilters(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "orders", 2)
	created := start
	e.clock.Advance(time.Hour)
	if _, err := e.client.SplitShard(ctx, &sdk.SplitShardInput{
		StreamName: aws.String("orders"), ShardToSplit: aws.String("shardId-000000000000"), NewStartingHashKey: aws.String("1000"),
	}); err != nil {
		t.Fatal(err)
	}
	splitAt := e.clock.Now()
	e.clock.Advance(time.Hour)

	for _, c := range []struct {
		name   string
		filter *types.ShardFilter
		want   []string
	}{
		{"none", nil, []string{"shardId-000000000000", "shardId-000000000001", "shardId-000000000002", "shardId-000000000003"}},
		{"AT_LATEST", &types.ShardFilter{Type: types.ShardFilterTypeAtLatest},
			[]string{"shardId-000000000001", "shardId-000000000002", "shardId-000000000003"}},
		{"AT_TRIM_HORIZON", &types.ShardFilter{Type: types.ShardFilterTypeAtTrimHorizon},
			[]string{"shardId-000000000000", "shardId-000000000001"}},
		{"FROM_TRIM_HORIZON", &types.ShardFilter{Type: types.ShardFilterTypeFromTrimHorizon},
			[]string{"shardId-000000000000", "shardId-000000000001", "shardId-000000000002", "shardId-000000000003"}},
		{"AT_TIMESTAMP before the split", &types.ShardFilter{Type: types.ShardFilterTypeAtTimestamp, Timestamp: aws.Time(created.Add(time.Minute))},
			[]string{"shardId-000000000000", "shardId-000000000001"}},
		{"AT_TIMESTAMP before the stream", &types.ShardFilter{Type: types.ShardFilterTypeAtTimestamp, Timestamp: aws.Time(created.Add(-time.Hour))},
			[]string{"shardId-000000000000", "shardId-000000000001"}},
		{"AT_TIMESTAMP after the split", &types.ShardFilter{Type: types.ShardFilterTypeAtTimestamp, Timestamp: aws.Time(splitAt.Add(time.Minute))},
			[]string{"shardId-000000000001", "shardId-000000000002", "shardId-000000000003"}},
		{"FROM_TIMESTAMP before the split", &types.ShardFilter{Type: types.ShardFilterTypeFromTimestamp, Timestamp: aws.Time(created.Add(time.Minute))},
			[]string{"shardId-000000000000", "shardId-000000000001", "shardId-000000000002", "shardId-000000000003"}},
		{"FROM_TIMESTAMP after the split", &types.ShardFilter{Type: types.ShardFilterTypeFromTimestamp, Timestamp: aws.Time(splitAt.Add(time.Minute))},
			[]string{"shardId-000000000001", "shardId-000000000002", "shardId-000000000003"}},
		{"AFTER_SHARD_ID", &types.ShardFilter{Type: types.ShardFilterTypeAfterShardId, ShardId: aws.String("shardId-000000000001")},
			[]string{"shardId-000000000002", "shardId-000000000003"}},
	} {
		if got := ids(e.shards(t, "orders", c.filter)); !slices.Equal(got, c.want) {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}

	var invalid *types.InvalidArgumentException
	for _, f := range []*types.ShardFilter{
		{Type: types.ShardFilterTypeAfterShardId},
		{Type: types.ShardFilterTypeAtTimestamp},
	} {
		if _, err := e.client.ListShards(ctx, &sdk.ListShardsInput{StreamName: aws.String("orders"), ShardFilter: f}); !errors.As(err, &invalid) {
			t.Errorf("%s without its parameter: %v, want InvalidArgumentException", f.Type, err)
		}
	}
	var validation *types.ValidationException
	if _, err := e.client.ListShards(ctx, &sdk.ListShardsInput{
		StreamName: aws.String("orders"), ShardFilter: &types.ShardFilter{Type: "SOMETIMES"},
	}); !errors.As(err, &validation) {
		t.Errorf("unknown filter type: %v, want ValidationException", err)
	}
}

// A closed shard goes once it closed longer than the retention period ago.
func TestSDKClosedShardExpires(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "orders", 1)
	e.putAt(t, "orders", "0", "old")
	if _, err := e.client.SplitShard(ctx, &sdk.SplitShardInput{
		StreamName: aws.String("orders"), ShardToSplit: aws.String("shardId-000000000000"), NewStartingHashKey: aws.String("1000"),
	}); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(25 * time.Hour)
	if n := e.svc.TrimExpired(); n != 1 {
		t.Fatalf("TrimExpired = %d, want 1", n)
	}
	if got := ids(e.shards(t, "orders", nil)); !slices.Equal(got, []string{"shardId-000000000001", "shardId-000000000002"}) {
		t.Fatalf("shards after expiry: %v", got)
	}
	if got := ids(e.shards(t, "orders", &types.ShardFilter{Type: types.ShardFilterTypeAtTrimHorizon})); len(got) != 2 {
		t.Fatalf("AT_TRIM_HORIZON after expiry: %v", got)
	}
	var notFound *types.ResourceNotFoundException
	if _, err := e.client.GetShardIterator(ctx, &sdk.GetShardIteratorInput{
		StreamName: aws.String("orders"), ShardId: aws.String("shardId-000000000000"), ShardIteratorType: types.ShardIteratorTypeTrimHorizon,
	}); !errors.As(err, &notFound) {
		t.Fatalf("iterator of an expired shard: %v, want ResourceNotFoundException", err)
	}
}
