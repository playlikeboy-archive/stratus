package kinesis_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// newThrottledEnv enforces the limits of a shard, with a client that does
// not retry: the SDK would wait a throttled call out.
func newThrottledEnv(t *testing.T) *env {
	t.Helper()
	e := newEnv(t)
	e.svc.EnforceCapacity()
	e.client = sdk.New(sdk.Options{
		Region: awsapi.DefaultRegion, BaseEndpoint: aws.String(e.url), RetryMaxAttempts: 1,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	})
	return e
}

const firstShard = "shardId-000000000000"

func wantRateExceeded(t *testing.T, what string, err error, stream, shard string) {
	t.Helper()
	var throttled *types.ProvisionedThroughputExceededException
	if !errors.As(err, &throttled) {
		t.Fatalf("%s: %v, want ProvisionedThroughputExceededException", what, err)
	}
	if want := "Rate exceeded for shard " + shard + " in stream " + stream + " under account 000000000000."; throttled.ErrorMessage() != want {
		t.Errorf("%s: message = %q, want %q", what, throttled.ErrorMessage(), want)
	}
}

func (e *env) putBytes(t *testing.T, stream string, size int) error {
	t.Helper()
	_, err := e.client.PutRecord(t.Context(), &sdk.PutRecordInput{
		StreamName: aws.String(stream), PartitionKey: aws.String("k"), Data: make([]byte, size),
	})
	return err
}

// A shard takes 1 MiB a second: PutRecord is refused beyond it, until the
// clock moves on.
func TestSDKPutRecordIsThrottledByBytes(t *testing.T) {
	e := newThrottledEnv(t)
	e.createStream(t, "clicks", 1)
	for i := range 2 {
		if err := e.putBytes(t, "clicks", 500<<10); err != nil {
			t.Fatalf("PutRecord %d: %v", i, err)
		}
	}
	wantRateExceeded(t, "the third PutRecord", e.putBytes(t, "clicks", 500<<10), "clicks", firstShard)
	// What is left of the second still takes a small record.
	if err := e.putBytes(t, "clicks", 10<<10); err != nil {
		t.Fatalf("a small PutRecord: %v", err)
	}
	if got := len(e.drainUnlimited(t, "clicks")); got != 3 {
		t.Fatalf("%d records stored, want 3: a throttled record is not stored", got)
	}

	e.clock.Advance(500 * time.Millisecond)
	if err := e.putBytes(t, "clicks", 500<<10); err != nil {
		t.Fatalf("PutRecord half a second later: %v", err)
	}
	wantRateExceeded(t, "PutRecord right after", e.putBytes(t, "clicks", 500<<10), "clicks", firstShard)
	// A shard keeps no unused capacity: an idle hour is worth one second.
	e.clock.Advance(time.Hour)
	for i := range 2 {
		if err := e.putBytes(t, "clicks", 500<<10); err != nil {
			t.Fatalf("PutRecord %d after an hour: %v", i, err)
		}
	}
	wantRateExceeded(t, "the third PutRecord after an hour", e.putBytes(t, "clicks", 500<<10), "clicks", firstShard)
}

// drainUnlimited reads every record of the stream's first shard through
// the service itself, which counts against no limit.
func (e *env) drainUnlimited(t *testing.T, stream string) []string {
	t.Helper()
	records, err := e.svc.RecentRecords(stream, 10000)
	if err != nil {
		t.Fatalf("RecentRecords: %v", err)
	}
	out := make([]string, len(records))
	for i, r := range records {
		out[i] = fmt.Sprint(r.Sequence)
	}
	return out
}

// A shard takes 1,000 records a second; PutRecords fails the records
// beyond a shard's limits one by one, and stores the others.
func TestSDKPutRecordsFailsThrottledRecords(t *testing.T) {
	e := newThrottledEnv(t)
	e.createStream(t, "clicks", 2)
	ctx := t.Context()
	// Explicit hash keys place a record: 0 in the first shard, the top of
	// the hash space in the second.
	const low, high = "0", "340282366920938463463374607431768211455"
	batch := func(n int, hash string) []types.PutRecordsRequestEntry {
		entries := make([]types.PutRecordsRequestEntry, n)
		for i := range entries {
			entries[i] = types.PutRecordsRequestEntry{PartitionKey: aws.String("k"), ExplicitHashKey: aws.String(hash), Data: []byte("d")}
		}
		return entries
	}
	for i := range 2 {
		out, err := e.client.PutRecords(ctx, &sdk.PutRecordsInput{StreamName: aws.String("clicks"), Records: batch(499, low)})
		if err != nil || aws.ToInt32(out.FailedRecordCount) != 0 {
			t.Fatalf("PutRecords %d: %d failed, %v", i, aws.ToInt32(out.FailedRecordCount), err)
		}
	}
	// 998 records are in the first shard: of four more, two fit; the
	// second shard has limits of its own.
	records := append(batch(4, low), batch(1, high)...)
	out, err := e.client.PutRecords(ctx, &sdk.PutRecordsInput{StreamName: aws.String("clicks"), Records: records})
	if err != nil {
		t.Fatalf("PutRecords: %v", err)
	}
	if aws.ToInt32(out.FailedRecordCount) != 2 || len(out.Records) != 5 {
		t.Fatalf("FailedRecordCount = %d of %d records, want 2 of 5", aws.ToInt32(out.FailedRecordCount), len(out.Records))
	}
	for i, r := range out.Records {
		failed := i == 2 || i == 3
		switch {
		case !failed && (r.ErrorCode != nil || aws.ToString(r.SequenceNumber) == "" || aws.ToString(r.ShardId) == ""):
			t.Errorf("record %d: %+v, want it stored", i, r)
		case failed && (aws.ToString(r.ErrorCode) != "ProvisionedThroughputExceededException" || r.SequenceNumber != nil || r.ShardId != nil ||
			aws.ToString(r.ErrorMessage) != "Rate exceeded for shard "+firstShard+" in stream clicks under account 000000000000."):
			t.Errorf("record %d: %+v, want it throttled", i, r)
		}
	}
	// PutRecord sees the same limit.
	_, err = e.client.PutRecord(ctx, &sdk.PutRecordInput{StreamName: aws.String("clicks"), PartitionKey: aws.String("k"),
		ExplicitHashKey: aws.String(low), Data: []byte("d")})
	wantRateExceeded(t, "PutRecord to the full shard", err, "clicks", firstShard)

	e.clock.Advance(time.Second)
	out, err = e.client.PutRecords(ctx, &sdk.PutRecordsInput{StreamName: aws.String("clicks"), Records: batch(2, low)})
	if err != nil || aws.ToInt32(out.FailedRecordCount) != 0 {
		t.Fatalf("PutRecords a second later: %d failed, %v", aws.ToInt32(out.FailedRecordCount), err)
	}
}

// A shard answers five GetRecords calls a second, and 2 MiB a second.
func TestSDKGetRecordsIsThrottled(t *testing.T) {
	e := newThrottledEnv(t)
	e.createStream(t, "clicks", 1)
	ctx := t.Context()
	it := e.iterator(t, "clicks", firstShard, types.ShardIteratorTypeTrimHorizon)
	read := func() (*sdk.GetRecordsOutput, error) {
		out, err := e.client.GetRecords(ctx, &sdk.GetRecordsInput{ShardIterator: it})
		if err == nil {
			it = out.NextShardIterator
		}
		return out, err
	}
	for i := range 5 {
		if _, err := read(); err != nil {
			t.Fatalf("GetRecords %d: %v", i, err)
		}
	}
	_, err := read()
	wantRateExceeded(t, "the sixth GetRecords", err, "clicks", firstShard)
	e.clock.Advance(200 * time.Millisecond)
	if _, err := read(); err != nil {
		t.Fatalf("GetRecords a fifth of a second later: %v", err)
	}
	_, err = read()
	wantRateExceeded(t, "GetRecords right after", err, "clicks", firstShard)

	// Three seconds of writes, nearly 3 MiB, come back in one read: more than
	// the 2 MiB a second allows, so the reads after it wait.
	for range 3 {
		e.clock.Advance(time.Second)
		for range 2 {
			if err := e.putBytes(t, "clicks", 500<<10); err != nil {
				t.Fatalf("PutRecord: %v", err)
			}
		}
	}
	out, err := read()
	if err != nil || len(out.Records) != 6 {
		t.Fatalf("GetRecords of nearly 3 MiB: %d records, %v", len(out.Records), err)
	}
	_, err = read()
	wantRateExceeded(t, "GetRecords after nearly 3 MiB", err, "clicks", firstShard)
	e.clock.Advance(400 * time.Millisecond)
	_, err = read()
	wantRateExceeded(t, "GetRecords while the shard owes", err, "clicks", firstShard)
	e.clock.Advance(200 * time.Millisecond)
	if _, err := read(); err != nil {
		t.Fatalf("GetRecords once the shard is in credit: %v", err)
	}
}

// A shard issues five iterators a second.
func TestSDKGetShardIteratorIsThrottled(t *testing.T) {
	e := newThrottledEnv(t)
	e.createStream(t, "clicks", 1)
	get := func() error {
		_, err := e.client.GetShardIterator(t.Context(), &sdk.GetShardIteratorInput{
			StreamName: aws.String("clicks"), ShardId: aws.String(firstShard), ShardIteratorType: types.ShardIteratorTypeLatest,
		})
		return err
	}
	for i := range 5 {
		if err := get(); err != nil {
			t.Fatalf("GetShardIterator %d: %v", i, err)
		}
	}
	wantRateExceeded(t, "the sixth GetShardIterator", get(), "clicks", firstShard)
	e.clock.Advance(time.Second)
	if err := get(); err != nil {
		t.Fatalf("GetShardIterator a second later: %v", err)
	}
}

// An ON_DEMAND stream is never throttled, nor is anything without
// EnforceCapacity, nor what the emulator's own services write.
func TestSDKThrottlingSparesOnDemandStreams(t *testing.T) {
	for _, enforce := range []bool{true, false} {
		t.Run(fmt.Sprint("enforce=", enforce), func(t *testing.T) {
			e := newEnv(t)
			if enforce {
				e = newThrottledEnv(t)
			}
			ctx := t.Context()
			if enforce {
				if _, err := e.client.CreateStream(ctx, &sdk.CreateStreamInput{
					StreamName: aws.String("clicks"), StreamModeDetails: &types.StreamModeDetails{StreamMode: types.StreamModeOnDemand},
				}); err != nil {
					t.Fatalf("CreateStream: %v", err)
				}
			} else {
				e.createStream(t, "clicks", 1)
			}
			for i := range 4 {
				_, err := e.client.PutRecord(ctx, &sdk.PutRecordInput{StreamName: aws.String("clicks"), PartitionKey: aws.String("k"),
					ExplicitHashKey: aws.String("0"), Data: make([]byte, 900<<10)})
				if err != nil {
					t.Fatalf("PutRecord %d: %v", i, err)
				}
			}
			it := e.iterator(t, "clicks", firstShard, types.ShardIteratorTypeTrimHorizon)
			for i := range 8 {
				out, err := e.client.GetRecords(ctx, &sdk.GetRecordsInput{ShardIterator: it})
				if err != nil {
					t.Fatalf("GetRecords %d: %v", i, err)
				}
				it = out.NextShardIterator
			}
		})
	}

	e := newThrottledEnv(t)
	e.createStream(t, "clicks", 1)
	for i := range 3 {
		if _, _, err := e.svc.PutRecord("clicks", "k", make([]byte, 900<<10)); err != nil {
			t.Fatalf("the service's own PutRecord %d: %v", i, err)
		}
	}
	// They took nothing from the shard's limits either.
	if err := e.putBytes(t, "clicks", 900<<10); err != nil {
		t.Fatalf("PutRecord after the service's own: %v", err)
	}
}
