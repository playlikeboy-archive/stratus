package kinesis_test

import (
	"errors"
	"slices"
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
