package lambda_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awskinesis "github.com/aws/aws-sdk-go-v2/service/kinesis"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/stratus-emulator/stratus/internal/lambda"
)

const syncPayloadLimit = 6 * 1024 * 1024

// sizes is an RIE that notes the size of every event and the first byte of
// every record's data or body, which names the record.
type sizes struct {
	mu     sync.Mutex
	events []int
	names  []string
}

func (s *sizes) handle(payload []byte) (int, http.Header, string) {
	var event struct {
		Records []struct {
			Kinesis struct{ Data string }
			Body    string
		}
	}
	_ = json.Unmarshal(payload, &event)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, len(payload))
	for _, r := range event.Records {
		if r.Body != "" {
			s.names = append(s.names, r.Body[:1])
			continue
		}
		data, _ := base64.StdEncoding.DecodeString(r.Kinesis.Data)
		s.names = append(s.names, string(data[:1]))
	}
	return 200, nil, `{}`
}

func (s *sizes) seen() ([]int, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events), slices.Clone(s.names)
}

// Records that add up to more than the 6 MB a synchronous invocation takes
// reach the function in several events, in order, instead of in one event
// that Invoke refuses for ever.
func TestSDKKinesisEventSourceCutsBatchesAtThePayloadLimit(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	if err := e.streams.CreateStream("big", 1); err != nil {
		t.Fatal(err)
	}
	kc := awskinesis.New(awskinesis.Options{Region: identity.Region, BaseEndpoint: aws.String(e.url), Credentials: creds()})
	const names = "abcdefg" // seven records of 1 MiB: 9.8 MB of base64
	for _, name := range names {
		data := bytes.Repeat([]byte{byte(name)}, 1<<20-1)
		if _, err := kc.PutRecord(ctx, &awskinesis.PutRecordInput{StreamName: aws.String("big"), PartitionKey: aws.String("k"), Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	seen := &sizes{}
	r := newRIE(t, seen.handle)
	e.createEndpointFunction(t, "fn", r.URL)
	if _, err := e.lambda.CreateEventSourceMapping(ctx, &awslambda.CreateEventSourceMappingInput{
		FunctionName: aws.String("fn"), EventSourceArn: aws.String("arn:aws:kinesis:eu-central-1:000000000000:stream/big"),
		StartingPosition: types.EventSourcePositionTrimHorizon, BatchSize: aws.Int32(100),
	}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "all seven records", func() bool {
		_, got := seen.seen()
		return len(got) >= len(names)
	})
	events, got := seen.seen()
	if strings.Join(got, "") != names {
		t.Errorf("records reached the function as %v, want %s once and in order", got, names)
	}
	if len(events) < 2 {
		t.Errorf("%d event(s) for 9.8 MB of records", len(events))
	}
	for _, size := range events {
		if size > syncPayloadLimit {
			t.Errorf("an event of %d bytes, over the 6 MB limit", size)
		}
	}
}

func TestSDKQueueEventSourceCutsBatchesAtThePayloadLimit(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	if err := e.queues.CreateQueue("big", nil); err != nil {
		t.Fatal(err)
	}
	queueURL := e.url + "/000000000000/big"
	const names = "abcdefgh" // eight messages of 1 MB
	for _, name := range names {
		if _, err := e.sqs.SendMessage(ctx, &awssqs.SendMessageInput{
			QueueUrl: aws.String(queueURL), MessageBody: aws.String(strings.Repeat(string(name), 1_000_000)),
		}); err != nil {
			t.Fatal(err)
		}
	}
	seen := &sizes{}
	r := newRIE(t, seen.handle)
	e.createEndpointFunction(t, "fn", r.URL)
	if _, err := e.lambda.CreateEventSourceMapping(ctx, &awslambda.CreateEventSourceMappingInput{
		FunctionName: aws.String("fn"), EventSourceArn: aws.String("arn:aws:sqs:eu-central-1:000000000000:big"), BatchSize: aws.Int32(10),
	}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "all eight messages", func() bool {
		_, got := seen.seen()
		return len(got) >= len(names)
	})
	eventually(t, "the handled messages to be deleted", func() bool {
		attrs, err := e.sqs.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{
			QueueUrl: aws.String(queueURL), AttributeNames: []sqstypes.QueueAttributeName{"ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"},
		})
		return err == nil && attrs.Attributes["ApproximateNumberOfMessages"] == "0" && attrs.Attributes["ApproximateNumberOfMessagesNotVisible"] == "0"
	})
	events, got := seen.seen()
	slices.Sort(got)
	if strings.Join(got, "") != names {
		t.Errorf("messages reached the function as %v, want each of %s once", got, names)
	}
	for _, size := range events {
		if size > syncPayloadLimit {
			t.Errorf("an event of %d bytes, over the 6 MB limit", size)
		}
	}
}

// A record that makes an event over the limit by itself cannot be invoked
// with: it goes to the on-failure destination and the shard moves on.
func TestSDKStreamRecordOverThePayloadLimit(t *testing.T) {
	e := newEnv(t)
	lambda.SetBatchPayload(e.svc, 2000)
	ctx := t.Context()
	if err := e.queues.CreateQueue("failures", nil); err != nil {
		t.Fatal(err)
	}
	if err := e.streams.CreateStream("events", 1); err != nil {
		t.Fatal(err)
	}
	kc := awskinesis.New(awskinesis.Options{Region: identity.Region, BaseEndpoint: aws.String(e.url), Credentials: creds()})
	for _, data := range []string{"a", strings.Repeat("X", 3000), "b"} {
		if _, err := kc.PutRecord(ctx, &awskinesis.PutRecordInput{StreamName: aws.String("events"), PartitionKey: aws.String("k"), Data: []byte(data)}); err != nil {
			t.Fatal(err)
		}
	}
	seen := &sizes{}
	r := newRIE(t, seen.handle)
	e.createEndpointFunction(t, "fn", r.URL)
	if _, err := e.lambda.CreateEventSourceMapping(ctx, &awslambda.CreateEventSourceMappingInput{
		FunctionName: aws.String("fn"), EventSourceArn: aws.String("arn:aws:kinesis:eu-central-1:000000000000:stream/events"),
		StartingPosition:  types.EventSourcePositionTrimHorizon,
		DestinationConfig: &types.DestinationConfig{OnFailure: &types.OnFailure{Destination: aws.String("arn:aws:sqs:eu-central-1:000000000000:failures")}},
	}); err != nil {
		t.Fatal(err)
	}
	failure := receiveOne(t, e, "failures")
	var record struct {
		KinesisBatchInfo struct {
			BatchSize int    `json:"batchSize"`
			Start     string `json:"startSequenceNumber"`
			End       string `json:"endSequenceNumber"`
		}
	}
	if err := json.Unmarshal([]byte(failure), &record); err != nil || record.KinesisBatchInfo.BatchSize != 1 ||
		record.KinesisBatchInfo.Start == "" || record.KinesisBatchInfo.Start != record.KinesisBatchInfo.End {
		t.Errorf("on-failure record = %s, %v", failure, err)
	}
	eventually(t, "the record after the oversized one", func() bool {
		_, got := seen.seen()
		return len(got) >= 2
	})
	if _, got := seen.seen(); strings.Join(got, "") != "ab" {
		t.Errorf("records reached the function as %v, want a and b", got)
	}
}

// The child of a merge is read only once both of its parents are read to
// their ends, so that the records of a partition key stay in order.
func TestSDKKinesisEventSourceReadsBothParentsBeforeAMergedShard(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	if err := e.streams.CreateStream("events", 2); err != nil {
		t.Fatal(err)
	}
	kc := awskinesis.New(awskinesis.Options{Region: identity.Region, BaseEndpoint: aws.String(e.url), Credentials: creds()})
	put := func(hashKey, data string) {
		t.Helper()
		if _, err := kc.PutRecord(ctx, &awskinesis.PutRecordInput{
			StreamName: aws.String("events"), PartitionKey: aws.String("k"), ExplicitHashKey: aws.String(hashKey), Data: []byte(data),
		}); err != nil {
			t.Fatal(err)
		}
	}
	const lowKey, highKey = "0", "340282366920938463463374607431768211455"
	put(lowKey, "low")   // shardId-000000000000, the merge's ShardToMerge
	put(highKey, "high") // shardId-000000000001, its AdjacentShardToMerge

	// The function refuses the adjacent parent's record until released, so
	// that shard stays unread while the other parent is read to its end.
	var released atomic.Bool
	rec := &recorder{}
	dataOf := func(rcd map[string]any) string {
		data, _ := base64.StdEncoding.DecodeString(rcd["kinesis"].(map[string]any)["data"].(string))
		return string(data)
	}
	r := newRIE(t, rec.handler(func(records []map[string]any) string {
		for _, rcd := range records {
			if dataOf(rcd) == "high" && !released.Load() {
				return `{"errorType":"NotYet","errorMessage":"held back"}`
			}
		}
		return `{}`
	}))
	e.createEndpointFunction(t, "fn", r.URL)
	if _, err := e.lambda.CreateEventSourceMapping(ctx, &awslambda.CreateEventSourceMappingInput{
		FunctionName: aws.String("fn"), EventSourceArn: aws.String("arn:aws:kinesis:eu-central-1:000000000000:stream/events"),
		StartingPosition: types.EventSourcePositionTrimHorizon,
	}); err != nil {
		t.Fatal(err)
	}
	delivered := func() []string {
		var out []string
		for _, rcd := range rec.records() {
			out = append(out, dataOf(rcd))
		}
		return out
	}
	eventually(t, "the first parent's record", func() bool { return slices.Contains(delivered(), "low") })
	if _, err := kc.MergeShards(ctx, &awskinesis.MergeShardsInput{
		StreamName: aws.String("events"), ShardToMerge: aws.String("shardId-000000000000"), AdjacentShardToMerge: aws.String("shardId-000000000001"),
	}); err != nil {
		t.Fatal(err)
	}
	put(lowKey, "child")

	// The poller looks for new shards every second.
	time.Sleep(2500 * time.Millisecond)
	if got := delivered(); slices.Contains(got, "child") {
		t.Fatalf("the merged shard was read before its adjacent parent: %v", got)
	}
	released.Store(true)
	eventually(t, "the merged shard's record", func() bool { return slices.Contains(delivered(), "child") })
	got := delivered()
	if last := len(got) - 1; got[last] != "child" || got[last-1] != "high" {
		t.Errorf("records reached the function as %v, want the adjacent parent's record right before the child's", got)
	}
}
