package kinesis_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

func TestSDKUpdateStreamMode(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "events", 2)
	if _, err := e.client.UpdateStreamMode(ctx, &sdk.UpdateStreamModeInput{
		StreamARN:         aws.String(streamARNPrefix + "events"),
		StreamModeDetails: &types.StreamModeDetails{StreamMode: types.StreamModeOnDemand},
	}); err != nil {
		t.Fatalf("UpdateStreamMode: %v", err)
	}
	sum, err := e.client.DescribeStreamSummary(ctx, &sdk.DescribeStreamSummaryInput{StreamName: aws.String("events")})
	if err != nil || sum.StreamDescriptionSummary.StreamModeDetails.StreamMode != types.StreamModeOnDemand ||
		*sum.StreamDescriptionSummary.OpenShardCount != 2 {
		t.Fatalf("after UpdateStreamMode: %+v, %v", sum, err)
	}
	var notFound *types.ResourceNotFoundException
	if _, err := e.client.UpdateStreamMode(ctx, &sdk.UpdateStreamModeInput{
		StreamARN:         aws.String(streamARNPrefix + "missing"),
		StreamModeDetails: &types.StreamModeDetails{StreamMode: types.StreamModeOnDemand},
	}); !errors.As(err, &notFound) {
		t.Fatalf("unknown stream: %v, want ResourceNotFoundException", err)
	}
	var validation *types.ValidationException
	if _, err := e.client.UpdateStreamMode(ctx, &sdk.UpdateStreamModeInput{
		StreamARN: aws.String(streamARNPrefix + "events"), StreamModeDetails: &types.StreamModeDetails{StreamMode: "SOMETIMES"},
	}); !errors.As(err, &validation) {
		t.Fatalf("unknown mode: %v, want ValidationException", err)
	}
}

func TestSDKDescribeLimits(t *testing.T) {
	e := newEnv(t)
	e.createStream(t, "a", 2)
	if _, err := e.client.CreateStream(t.Context(), &sdk.CreateStreamInput{
		StreamName: aws.String("b"), StreamModeDetails: &types.StreamModeDetails{StreamMode: types.StreamModeOnDemand},
	}); err != nil {
		t.Fatal(err)
	}
	out, err := e.client.DescribeLimits(t.Context(), &sdk.DescribeLimitsInput{})
	if err != nil || *out.OpenShardCount != 6 || *out.OnDemandStreamCount != 1 || *out.ShardLimit < 6 || *out.OnDemandStreamCountLimit < 1 {
		t.Fatalf("DescribeLimits = %+v, %v", out, err)
	}
}

func TestSDKEnhancedMonitoring(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "events", 1)
	on, err := e.client.EnableEnhancedMonitoring(ctx, &sdk.EnableEnhancedMonitoringInput{
		StreamName: aws.String("events"), ShardLevelMetrics: []types.MetricsName{types.MetricsNameIncomingBytes, types.MetricsNameOutgoingRecords},
	})
	if err != nil || len(on.CurrentShardLevelMetrics) != 0 ||
		!slices.Equal(on.DesiredShardLevelMetrics, []types.MetricsName{types.MetricsNameIncomingBytes, types.MetricsNameOutgoingRecords}) {
		t.Fatalf("EnableEnhancedMonitoring = %+v, %v", on, err)
	}
	off, err := e.client.DisableEnhancedMonitoring(ctx, &sdk.DisableEnhancedMonitoringInput{
		StreamName: aws.String("events"), ShardLevelMetrics: []types.MetricsName{types.MetricsNameIncomingBytes},
	})
	if err != nil || len(off.CurrentShardLevelMetrics) != 2 ||
		!slices.Equal(off.DesiredShardLevelMetrics, []types.MetricsName{types.MetricsNameOutgoingRecords}) {
		t.Fatalf("DisableEnhancedMonitoring = %+v, %v", off, err)
	}
	all, err := e.client.EnableEnhancedMonitoring(ctx, &sdk.EnableEnhancedMonitoringInput{
		StreamName: aws.String("events"), ShardLevelMetrics: []types.MetricsName{types.MetricsNameAll},
	})
	if err != nil || len(all.DesiredShardLevelMetrics) != 7 {
		t.Fatalf("ALL = %+v, %v", all, err)
	}
	desc, err := e.client.DescribeStream(ctx, &sdk.DescribeStreamInput{StreamName: aws.String("events")})
	if err != nil || len(desc.StreamDescription.EnhancedMonitoring[0].ShardLevelMetrics) != 7 {
		t.Fatalf("DescribeStream EnhancedMonitoring = %+v, %v", desc.StreamDescription.EnhancedMonitoring, err)
	}
	var validation *types.ValidationException
	if _, err := e.client.EnableEnhancedMonitoring(ctx, &sdk.EnableEnhancedMonitoringInput{
		StreamName: aws.String("events"), ShardLevelMetrics: []types.MetricsName{"Bogus"},
	}); !errors.As(err, &validation) {
		t.Fatalf("unknown metric: %v, want ValidationException", err)
	}
}

func TestSDKTagsAndPoliciesOfResources(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "events", 1)
	streamARN := aws.String(streamARNPrefix + "events")
	c := e.register(t, "events", "reader")

	for _, arn := range []*string{streamARN, c.ConsumerARN} {
		if _, err := e.client.TagResource(ctx, &sdk.TagResourceInput{
			ResourceARN: arn, Tags: map[string]string{"team": "data", "env": "dev"},
		}); err != nil {
			t.Fatalf("TagResource(%s): %v", *arn, err)
		}
		if _, err := e.client.UntagResource(ctx, &sdk.UntagResourceInput{ResourceARN: arn, TagKeys: []string{"env"}}); err != nil {
			t.Fatalf("UntagResource(%s): %v", *arn, err)
		}
		out, err := e.client.ListTagsForResource(ctx, &sdk.ListTagsForResourceInput{ResourceARN: arn})
		if err != nil || len(out.Tags) != 1 || *out.Tags[0].Key != "team" || *out.Tags[0].Value != "data" {
			t.Fatalf("ListTagsForResource(%s) = %+v, %v", *arn, out, err)
		}
	}
	// A stream's tags are the same, whichever API sets them.
	old, err := e.client.ListTagsForStream(ctx, &sdk.ListTagsForStreamInput{StreamName: aws.String("events")})
	if err != nil || len(old.Tags) != 1 || *old.Tags[0].Key != "team" {
		t.Fatalf("ListTagsForStream = %+v, %v", old, err)
	}

	const policy = `{"Version":"2012-10-17","Statement":[]}`
	empty, err := e.client.GetResourcePolicy(ctx, &sdk.GetResourcePolicyInput{ResourceARN: streamARN})
	if err != nil || *empty.Policy != "{}" {
		t.Fatalf("GetResourcePolicy without a policy = %+v, %v", empty, err)
	}
	for _, arn := range []*string{streamARN, c.ConsumerARN} {
		if _, err := e.client.PutResourcePolicy(ctx, &sdk.PutResourcePolicyInput{ResourceARN: arn, Policy: aws.String(policy)}); err != nil {
			t.Fatalf("PutResourcePolicy(%s): %v", *arn, err)
		}
		got, err := e.client.GetResourcePolicy(ctx, &sdk.GetResourcePolicyInput{ResourceARN: arn})
		if err != nil || *got.Policy != policy {
			t.Fatalf("GetResourcePolicy(%s) = %+v, %v", *arn, got, err)
		}
	}
	if _, err := e.client.DeleteResourcePolicy(ctx, &sdk.DeleteResourcePolicyInput{ResourceARN: streamARN}); err != nil {
		t.Fatal(err)
	}
	if got, err := e.client.GetResourcePolicy(ctx, &sdk.GetResourcePolicyInput{ResourceARN: streamARN}); err != nil || *got.Policy != "{}" {
		t.Fatalf("after DeleteResourcePolicy: %+v, %v", got, err)
	}
	var invalid *types.InvalidArgumentException
	if _, err := e.client.PutResourcePolicy(ctx, &sdk.PutResourcePolicyInput{ResourceARN: streamARN, Policy: aws.String("not json")}); !errors.As(err, &invalid) {
		t.Fatalf("a policy that is not JSON: %v, want InvalidArgumentException", err)
	}
	var notFound *types.ResourceNotFoundException
	if _, err := e.client.ListTagsForResource(ctx, &sdk.ListTagsForResourceInput{ResourceARN: aws.String(streamARNPrefix + "missing")}); !errors.As(err, &notFound) {
		t.Fatalf("tags of an unknown stream: %v, want ResourceNotFoundException", err)
	}
}

// CreateStream stores the tags it is given, and refuses more than 50.
func TestSDKCreateStreamTags(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	if _, err := e.client.CreateStream(ctx, &sdk.CreateStreamInput{
		StreamName: aws.String("tagged"), ShardCount: aws.Int32(1), Tags: map[string]string{"team": "a", "env": "dev"},
	}); err != nil {
		t.Fatal(err)
	}
	tags, err := e.client.ListTagsForStream(ctx, &sdk.ListTagsForStreamInput{StreamName: aws.String("tagged")})
	if err != nil || len(tags.Tags) != 2 || *tags.Tags[0].Key != "env" || *tags.Tags[0].Value != "dev" || *tags.Tags[1].Value != "a" {
		t.Fatalf("ListTagsForStream = %+v, %v", tags, err)
	}

	many := map[string]string{}
	for i := range 51 {
		many[fmt.Sprintf("k%02d", i)] = "v"
	}
	var limit *types.LimitExceededException
	if _, err := e.client.CreateStream(ctx, &sdk.CreateStreamInput{StreamName: aws.String("many"), ShardCount: aws.Int32(1), Tags: many}); !errors.As(err, &limit) {
		t.Errorf("51 tags: %v", err)
	}
	var validation *types.ValidationException
	if _, err := e.client.CreateStream(ctx, &sdk.CreateStreamInput{
		StreamName: aws.String("long"), ShardCount: aws.Int32(1), Tags: map[string]string{strings.Repeat("k", 129): "v"},
	}); !errors.As(err, &validation) {
		t.Errorf("129-character tag key: %v", err)
	}
	var notFound *types.ResourceNotFoundException
	for _, name := range []string{"many", "long"} {
		if _, err := e.client.DescribeStreamSummary(ctx, &sdk.DescribeStreamSummaryInput{StreamName: aws.String(name)}); !errors.As(err, &notFound) {
			t.Errorf("stream %s exists after a refused CreateStream: %v", name, err)
		}
	}
}

// One PutRecords request may carry up to 10 MiB, partition keys included.
func TestSDKPutRecordsRequestSize(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "bulk", 1)
	blob := make([]byte, 1<<20-1) // with its one-byte key, a record of exactly 1 MiB
	batch := func(n int) []types.PutRecordsRequestEntry {
		records := make([]types.PutRecordsRequestEntry, n)
		for i := range records {
			records[i] = types.PutRecordsRequestEntry{Data: blob, PartitionKey: aws.String("k")}
		}
		return records
	}
	out, err := e.client.PutRecords(ctx, &sdk.PutRecordsInput{StreamName: aws.String("bulk"), Records: batch(10)})
	if err != nil || len(out.Records) != 10 || aws.ToInt32(out.FailedRecordCount) != 0 {
		t.Fatalf("PutRecords of 10 MiB = %+v, %v", out, err)
	}
	over := append(batch(10), types.PutRecordsRequestEntry{Data: []byte("x"), PartitionKey: aws.String("k")})
	var invalid *types.InvalidArgumentException
	if _, err := e.client.PutRecords(ctx, &sdk.PutRecordsInput{StreamName: aws.String("bulk"), Records: over}); !errors.As(err, &invalid) {
		t.Fatalf("PutRecords over 10 MiB: %v", err)
	}
}

// DryRun checks a request and then refuses it with DryRunOperationException
// instead of carrying it out; a request that is wrong fails as it would
// without DryRun.
func TestSDKDryRun(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createStream(t, "orders", 1)
	stream, shard := aws.String("orders"), "shardId-000000000000"
	dry := func(err error) bool {
		var refused *types.DryRunOperationException
		return errors.As(err, &refused)
	}

	if _, err := e.client.PutRecord(ctx, &sdk.PutRecordInput{
		StreamName: stream, Data: []byte("x"), PartitionKey: aws.String("k"), DryRun: aws.Bool(true),
	}); !dry(err) {
		t.Errorf("PutRecord: %v", err)
	}
	if _, err := e.client.PutRecords(ctx, &sdk.PutRecordsInput{
		StreamName: stream, DryRun: aws.Bool(true),
		Records: []types.PutRecordsRequestEntry{{Data: []byte("x"), PartitionKey: aws.String("k")}},
	}); !dry(err) {
		t.Errorf("PutRecords: %v", err)
	}
	if got := e.drain(t, "orders", shard); len(got) != 0 {
		t.Errorf("dry-run puts stored %d records", len(got))
	}
	var notFound *types.ResourceNotFoundException
	if _, err := e.client.PutRecord(ctx, &sdk.PutRecordInput{
		StreamName: aws.String("nope"), Data: []byte("x"), PartitionKey: aws.String("k"), DryRun: aws.Bool(true),
	}); !errors.As(err, &notFound) {
		t.Errorf("dry-run PutRecord to a missing stream: %v", err)
	}

	if _, err := e.client.GetShardIterator(ctx, &sdk.GetShardIteratorInput{
		StreamName: stream, ShardId: aws.String(shard), ShardIteratorType: types.ShardIteratorTypeTrimHorizon, DryRun: aws.Bool(true),
	}); !dry(err) {
		t.Errorf("GetShardIterator: %v", err)
	}
	if _, err := e.client.GetShardIterator(ctx, &sdk.GetShardIteratorInput{
		StreamName: stream, ShardId: aws.String("shardId-000000000009"), ShardIteratorType: types.ShardIteratorTypeTrimHorizon, DryRun: aws.Bool(true),
	}); !errors.As(err, &notFound) {
		t.Errorf("dry-run GetShardIterator of an unknown shard: %v", err)
	}
	if _, err := e.client.PutRecord(ctx, &sdk.PutRecordInput{StreamName: stream, Data: []byte("x"), PartitionKey: aws.String("k")}); err != nil {
		t.Fatal(err)
	}
	it := e.iterator(t, "orders", shard, types.ShardIteratorTypeTrimHorizon)
	if _, err := e.client.GetRecords(ctx, &sdk.GetRecordsInput{ShardIterator: it, DryRun: aws.Bool(true)}); !dry(err) {
		t.Errorf("GetRecords: %v", err)
	}
	var invalid *types.InvalidArgumentException
	if _, err := e.client.GetRecords(ctx, &sdk.GetRecordsInput{ShardIterator: aws.String("garbage"), DryRun: aws.Bool(true)}); !errors.As(err, &invalid) {
		t.Errorf("dry-run GetRecords with a malformed iterator: %v", err)
	}

	c, err := e.client.RegisterStreamConsumer(ctx, &sdk.RegisterStreamConsumerInput{
		StreamARN: aws.String(streamARNPrefix + "orders"), ConsumerName: aws.String("app"),
	})
	if err != nil {
		t.Fatal(err)
	}
	subscribe := func(dryRun bool) error {
		out, err := e.client.SubscribeToShard(ctx, &sdk.SubscribeToShardInput{
			ConsumerARN: c.Consumer.ConsumerARN, ShardId: aws.String(shard), DryRun: aws.Bool(dryRun),
			StartingPosition: &types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon},
		})
		if err == nil {
			_ = out.GetStream().Close()
		}
		return err
	}
	if err := subscribe(true); !dry(err) {
		t.Errorf("SubscribeToShard: %v", err)
	}
	// The dry run registered nothing: a real subscription is not refused as
	// a second one within five seconds.
	if err := subscribe(false); err != nil {
		t.Errorf("SubscribeToShard after a dry run: %v", err)
	}
}
