package dynamodb

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	streamsdk "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	streamtypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
)

// createStreamTable creates a table with a stream of viewType through the
// API, and returns its stream's ARN.
func (h *harness) createStreamTable(t *testing.T, name string, viewType types.StreamViewType) string {
	t.Helper()
	out, err := h.client.CreateTable(t.Context(), &sdk.CreateTableInput{
		TableName:   aws.String(name),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema:           []types.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash}},
		StreamSpecification: &types.StreamSpecification{StreamEnabled: aws.Bool(true), StreamViewType: viewType},
	})
	if err != nil {
		t.Fatalf("CreateTable with a stream: %v", err)
	}
	d := out.TableDescription
	if d.StreamSpecification == nil || !aws.ToBool(d.StreamSpecification.StreamEnabled) ||
		d.StreamSpecification.StreamViewType != viewType || aws.ToString(d.LatestStreamArn) == "" {
		t.Fatalf("CreateTable description: stream %+v, ARN %q", d.StreamSpecification, aws.ToString(d.LatestStreamArn))
	}
	return aws.ToString(d.LatestStreamArn)
}

// readAll reads the stream's shard from TRIM_HORIZON to its current end.
func (h *harness) readAll(t *testing.T, arn string) []streamtypes.Record {
	t.Helper()
	ctx := t.Context()
	desc, err := h.streams.DescribeStream(ctx, &streamsdk.DescribeStreamInput{StreamArn: aws.String(arn)})
	if err != nil {
		t.Fatalf("DescribeStream: %v", err)
	}
	if len(desc.StreamDescription.Shards) != 1 {
		t.Fatalf("%d shards, want 1", len(desc.StreamDescription.Shards))
	}
	it, err := h.streams.GetShardIterator(ctx, &streamsdk.GetShardIteratorInput{
		StreamArn: aws.String(arn), ShardId: desc.StreamDescription.Shards[0].ShardId,
		ShardIteratorType: streamtypes.ShardIteratorTypeTrimHorizon,
	})
	if err != nil {
		t.Fatalf("GetShardIterator: %v", err)
	}
	out, err := h.streams.GetRecords(ctx, &streamsdk.GetRecordsInput{ShardIterator: it.ShardIterator})
	if err != nil {
		t.Fatalf("GetRecords: %v", err)
	}
	return out.Records
}

func TestSDKStreamRecordsOfEveryWrite(t *testing.T) {
	h := start(t)
	ctx := t.Context()
	arn := h.createStreamTable(t, "events", types.StreamViewTypeNewAndOldImages)
	if want := "arn:aws:dynamodb:eu-central-1:000000000000:table/events/stream/2026-01-01T12:00:00.000"; arn != want {
		t.Errorf("stream ARN = %s, want %s", arn, want)
	}
	item := func(pk, v string) map[string]types.AttributeValue {
		return map[string]types.AttributeValue{"pk": str(pk), "v": str(v)}
	}
	key := func(pk string) map[string]types.AttributeValue { return map[string]types.AttributeValue{"pk": str(pk)} }

	h.put(t, "events", item("a", "1"))                          // INSERT
	h.put(t, "events", item("a", "1"))                          // no change: no record
	h.put(t, "events", item("a", "2"))                          // MODIFY
	if _, err := h.client.UpdateItem(ctx, &sdk.UpdateItemInput{ // MODIFY
		TableName: aws.String("events"), Key: key("a"), UpdateExpression: aws.String("SET v = :v"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":v": str("3")},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.client.UpdateItem(ctx, &sdk.UpdateItemInput{ // no change: no record
		TableName: aws.String("events"), Key: key("a"), UpdateExpression: aws.String("SET v = :v"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":v": str("3")},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.client.DeleteItem(ctx, &sdk.DeleteItemInput{TableName: aws.String("events"), Key: key("a")}); err != nil { // REMOVE
		t.Fatal(err)
	}
	if _, err := h.client.DeleteItem(ctx, &sdk.DeleteItemInput{TableName: aws.String("events"), Key: key("a")}); err != nil { // nothing to delete
		t.Fatal(err)
	}
	if _, err := h.client.BatchWriteItem(ctx, &sdk.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{ // 2 INSERT
		"events": {{PutRequest: &types.PutRequest{Item: item("b", "1")}}, {PutRequest: &types.PutRequest{Item: item("c", "1")}}},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.client.TransactWriteItems(ctx, &sdk.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
		{Delete: &types.Delete{TableName: aws.String("events"), Key: key("b")}}, // REMOVE
		{ConditionCheck: &types.ConditionCheck{TableName: aws.String("events"), Key: key("c"), // nothing
			ConditionExpression: aws.String("attribute_exists(pk)")}},
		{Put: &types.Put{TableName: aws.String("events"), Item: item("d", "1")}}, // INSERT
	}}); err != nil {
		t.Fatal(err)
	}
	// A condition that fails writes nothing.
	_, err := h.client.PutItem(ctx, &sdk.PutItemInput{TableName: aws.String("events"), Item: item("d", "2"),
		ConditionExpression: aws.String("attribute_not_exists(pk)")})
	var failed *types.ConditionalCheckFailedException
	if !errors.As(err, &failed) {
		t.Fatalf("conditional put: %v", err)
	}

	records := h.readAll(t, arn)
	var names []string
	for _, r := range records {
		names = append(names, string(r.EventName)+":"+r.Dynamodb.Keys["pk"].(*streamtypes.AttributeValueMemberS).Value)
	}
	want := "[INSERT:a MODIFY:a MODIFY:a REMOVE:a INSERT:b INSERT:c REMOVE:b INSERT:d]"
	if fmt.Sprint(names) != want {
		t.Fatalf("records = %v, want %s", names, want)
	}

	modify := records[1]
	if aws.ToString(modify.EventSource) != "aws:dynamodb" || aws.ToString(modify.EventVersion) != "1.1" ||
		aws.ToString(modify.AwsRegion) != "eu-central-1" || len(aws.ToString(modify.EventID)) != 32 ||
		modify.UserIdentity != nil {
		t.Errorf("record envelope = %+v", modify)
	}
	d := modify.Dynamodb
	if d.StreamViewType != streamtypes.StreamViewTypeNewAndOldImages || aws.ToInt64(d.SizeBytes) <= 0 ||
		!d.ApproximateCreationDateTime.Equal(testStart) || len(aws.ToString(d.SequenceNumber)) != 21 {
		t.Errorf("record data = %+v", d)
	}
	if d.OldImage["v"].(*streamtypes.AttributeValueMemberS).Value != "1" ||
		d.NewImage["v"].(*streamtypes.AttributeValueMemberS).Value != "2" {
		t.Errorf("images = old %v, new %v; want v 1 then 2", d.OldImage, d.NewImage)
	}
	if aws.ToString(records[0].Dynamodb.SequenceNumber) >= aws.ToString(records[1].Dynamodb.SequenceNumber) {
		t.Error("sequence numbers do not grow")
	}
	if records[0].Dynamodb.OldImage != nil || records[3].Dynamodb.NewImage != nil {
		t.Error("an INSERT has an old image or a REMOVE a new one")
	}
}

func TestSDKStreamViewTypes(t *testing.T) {
	h := start(t)
	for _, tc := range []struct {
		view     types.StreamViewType
		old, new bool
	}{
		{types.StreamViewTypeKeysOnly, false, false},
		{types.StreamViewTypeNewImage, false, true},
		{types.StreamViewTypeOldImage, true, false},
		{types.StreamViewTypeNewAndOldImages, true, true},
	} {
		name := "t-" + string(tc.view)
		arn := h.createStreamTable(t, name, tc.view)
		h.put(t, name, map[string]types.AttributeValue{"pk": str("a"), "v": num("1")})
		h.put(t, name, map[string]types.AttributeValue{"pk": str("a"), "v": num("2")})
		records := h.readAll(t, arn)
		if len(records) != 2 {
			t.Fatalf("%s: %d records, want 2", tc.view, len(records))
		}
		r := records[1].Dynamodb
		if (r.OldImage != nil) != tc.old || (r.NewImage != nil) != tc.new || len(r.Keys) != 1 ||
			string(r.StreamViewType) != string(tc.view) {
			t.Errorf("%s: old image %v, new image %v, keys %v", tc.view, r.OldImage, r.NewImage, r.Keys)
		}
	}
}

func TestSDKStreamTTLDeletion(t *testing.T) {
	h := start(t)
	spec := ordersSpec()
	spec.StreamViewType = StreamOldImage
	if err := h.svc.CreateTable(spec); err != nil {
		t.Fatal(err)
	}
	item := order("c", "1", "", "")
	item["expires"] = num(fmt.Sprint(testStart.Unix() - 60))
	h.put(t, "orders", item)
	if n := h.svc.ExpireTTL(); n != 1 {
		t.Fatalf("ExpireTTL = %d, want 1", n)
	}
	records := h.readAll(t, h.svc.LatestStreamARN("orders"))
	if len(records) != 2 || records[1].EventName != streamtypes.OperationTypeRemove {
		t.Fatalf("records = %+v, want INSERT then REMOVE", records)
	}
	id := records[1].UserIdentity
	if id == nil || aws.ToString(id.PrincipalId) != "dynamodb.amazonaws.com" || aws.ToString(id.Type) != "Service" {
		t.Errorf("userIdentity of the TTL deletion = %+v", id)
	}
	if records[1].Dynamodb.OldImage == nil {
		t.Error("the TTL REMOVE has no old image")
	}
}

func TestSDKStreamIterators(t *testing.T) {
	h := start(t)
	ctx := t.Context()
	arn := h.createStreamTable(t, "events", types.StreamViewTypeKeysOnly)
	desc, err := h.streams.DescribeStream(ctx, &streamsdk.DescribeStreamInput{StreamArn: aws.String(arn)})
	if err != nil {
		t.Fatal(err)
	}
	sd := desc.StreamDescription
	if sd.StreamStatus != streamtypes.StreamStatusEnabled || aws.ToString(sd.TableName) != "events" ||
		sd.StreamViewType != streamtypes.StreamViewTypeKeysOnly || len(sd.KeySchema) != 1 ||
		aws.ToString(sd.StreamLabel) != "2026-01-01T12:00:00.000" || !sd.CreationRequestDateTime.Equal(testStart) {
		t.Errorf("DescribeStream = %+v", sd)
	}
	shard := sd.Shards[0].ShardId
	iterator := func(kind streamtypes.ShardIteratorType, seq string) (*string, error) {
		in := &streamsdk.GetShardIteratorInput{StreamArn: aws.String(arn), ShardId: shard, ShardIteratorType: kind}
		if seq != "" {
			in.SequenceNumber = aws.String(seq)
		}
		out, err := h.streams.GetShardIterator(ctx, in)
		if err != nil {
			return nil, err
		}
		return out.ShardIterator, nil
	}
	read := func(it *string, limit int32) ([]string, *string) {
		t.Helper()
		in := &streamsdk.GetRecordsInput{ShardIterator: it}
		if limit > 0 {
			in.Limit = aws.Int32(limit)
		}
		out, err := h.streams.GetRecords(ctx, in)
		if err != nil {
			t.Fatalf("GetRecords: %v", err)
		}
		var keys []string
		for _, r := range out.Records {
			keys = append(keys, r.Dynamodb.Keys["pk"].(*streamtypes.AttributeValueMemberS).Value)
		}
		return keys, out.NextShardIterator
	}

	latest, err := iterator(streamtypes.ShardIteratorTypeLatest, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, pk := range []string{"a", "b", "c"} {
		h.put(t, "events", map[string]types.AttributeValue{"pk": str(pk)})
	}
	if keys, _ := read(latest, 0); fmt.Sprint(keys) != "[a b c]" {
		t.Errorf("from LATEST taken before the writes: %v", keys)
	}
	horizon, _ := iterator(streamtypes.ShardIteratorTypeTrimHorizon, "")
	keys, next := read(horizon, 2)
	if fmt.Sprint(keys) != "[a b]" || next == nil {
		t.Fatalf("first page = %v, next %v", keys, next)
	}
	keys, next = read(next, 2)
	if fmt.Sprint(keys) != "[c]" {
		t.Fatalf("second page = %v", keys)
	}
	if keys, _ = read(next, 0); len(keys) != 0 {
		t.Errorf("at the end = %v, want nothing", keys)
	}

	all := h.readAll(t, arn)
	second := aws.ToString(all[1].Dynamodb.SequenceNumber)
	at, _ := iterator(streamtypes.ShardIteratorTypeAtSequenceNumber, second)
	if keys, _ := read(at, 0); fmt.Sprint(keys) != "[b c]" {
		t.Errorf("AT_SEQUENCE_NUMBER of b = %v", keys)
	}
	after, _ := iterator(streamtypes.ShardIteratorTypeAfterSequenceNumber, second)
	if keys, _ := read(after, 0); fmt.Sprint(keys) != "[c]" {
		t.Errorf("AFTER_SEQUENCE_NUMBER of b = %v", keys)
	}

	_, err = iterator(streamtypes.ShardIteratorTypeAtSequenceNumber, "999")
	wantAPIError(t, err, "ValidationException", "Invalid SequenceNumber")
	_, err = iterator(streamtypes.ShardIteratorTypeAtSequenceNumber, "")
	wantAPIError(t, err, "ValidationException", "SequenceNumber is required")
	_, err = h.streams.GetShardIterator(ctx, &streamsdk.GetShardIteratorInput{StreamArn: aws.String(arn),
		ShardId: aws.String("shardId-nope"), ShardIteratorType: streamtypes.ShardIteratorTypeLatest})
	var notFound *streamtypes.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		t.Errorf("an unknown shard: %v, want ResourceNotFoundException", err)
	}
	_, err = h.streams.DescribeStream(ctx, &streamsdk.DescribeStreamInput{StreamArn: aws.String(arn + "x")})
	if !errors.As(err, &notFound) {
		t.Errorf("an unknown stream: %v, want ResourceNotFoundException", err)
	}
	_, err = h.streams.GetRecords(ctx, &streamsdk.GetRecordsInput{ShardIterator: horizon, Limit: aws.Int32(1001)})
	wantAPIError(t, err, "ValidationException", "limit")

	// An iterator is valid for 15 minutes.
	h.clock.Advance(16 * time.Minute)
	_, err = h.streams.GetRecords(ctx, &streamsdk.GetRecordsInput{ShardIterator: horizon})
	var expired *streamtypes.ExpiredIteratorException
	if !errors.As(err, &expired) {
		t.Errorf("an iterator 16 minutes old: %v, want ExpiredIteratorException", err)
	}
}

func TestSDKStreamTrimming(t *testing.T) {
	h := start(t)
	ctx := t.Context()
	arn := h.createStreamTable(t, "events", types.StreamViewTypeKeysOnly)
	h.put(t, "events", map[string]types.AttributeValue{"pk": str("old")})
	first := h.readAll(t, arn)[0]
	h.clock.Advance(25 * time.Hour)
	h.put(t, "events", map[string]types.AttributeValue{"pk": str("new")})
	if n := h.svc.TrimStreams(); n != 1 {
		t.Fatalf("TrimStreams = %d, want 1", n)
	}
	records := h.readAll(t, arn)
	if len(records) != 1 || records[0].Dynamodb.Keys["pk"].(*streamtypes.AttributeValueMemberS).Value != "new" {
		t.Fatalf("after trimming: %+v", records)
	}
	desc, _ := h.streams.DescribeStream(ctx, &streamsdk.DescribeStreamInput{StreamArn: aws.String(arn)})
	_, err := h.streams.GetShardIterator(ctx, &streamsdk.GetShardIteratorInput{StreamArn: aws.String(arn),
		ShardId: desc.StreamDescription.Shards[0].ShardId, ShardIteratorType: streamtypes.ShardIteratorTypeAtSequenceNumber,
		SequenceNumber: first.Dynamodb.SequenceNumber})
	var trimmed *streamtypes.TrimmedDataAccessException
	if !errors.As(err, &trimmed) {
		t.Errorf("an iterator at a trimmed record: %v, want TrimmedDataAccessException", err)
	}
	if _, err := h.svc.StreamRecords(arn, aws.ToString(first.Dynamodb.SequenceNumber), 0); err != nil {
		t.Errorf("StreamRecords after the last trimmed record: %v", err)
	}
}

func TestSDKStreamEnableDisable(t *testing.T) {
	h := start(t)
	ctx := t.Context()
	h.createOrders(t)
	if streams, err := h.streams.ListStreams(ctx, &streamsdk.ListStreamsInput{}); err != nil || len(streams.Streams) != 0 {
		t.Fatalf("ListStreams = %+v, %v, want none", streams, err)
	}
	enable := func(enabled bool, view types.StreamViewType) (*sdk.UpdateTableOutput, error) {
		return h.client.UpdateTable(ctx, &sdk.UpdateTableInput{TableName: aws.String("orders"),
			StreamSpecification: &types.StreamSpecification{StreamEnabled: aws.Bool(enabled), StreamViewType: view}})
	}
	out, err := enable(true, types.StreamViewTypeNewImage)
	if err != nil {
		t.Fatalf("enabling the stream: %v", err)
	}
	first := aws.ToString(out.TableDescription.LatestStreamArn)
	_, err = enable(true, types.StreamViewTypeNewImage)
	wantAPIError(t, err, "ValidationException", "already has an enabled stream")
	_, err = enable(true, "")
	wantAPIError(t, err, "ValidationException", "StreamViewType is required")

	h.put(t, "orders", order("c", "1", "", ""))
	if out, err = enable(false, ""); err != nil {
		t.Fatalf("disabling the stream: %v", err)
	}
	if out.TableDescription.StreamSpecification != nil || aws.ToString(out.TableDescription.LatestStreamArn) != first {
		t.Errorf("after disabling: spec %+v, latest %s", out.TableDescription.StreamSpecification,
			aws.ToString(out.TableDescription.LatestStreamArn))
	}
	_, err = enable(false, "")
	wantAPIError(t, err, "ValidationException", "no enabled stream")
	h.put(t, "orders", order("c", "2", "", "")) // not recorded: the stream is disabled

	desc, err := h.streams.DescribeStream(ctx, &streamsdk.DescribeStreamInput{StreamArn: aws.String(first)})
	if err != nil || desc.StreamDescription.StreamStatus != streamtypes.StreamStatusDisabled ||
		desc.StreamDescription.Shards[0].SequenceNumberRange.EndingSequenceNumber == nil {
		t.Fatalf("DescribeStream of the disabled stream = %+v, %v", desc, err)
	}
	it, err := h.streams.GetShardIterator(ctx, &streamsdk.GetShardIteratorInput{StreamArn: aws.String(first),
		ShardId: desc.StreamDescription.Shards[0].ShardId, ShardIteratorType: streamtypes.ShardIteratorTypeTrimHorizon})
	if err != nil {
		t.Fatal(err)
	}
	recs, err := h.streams.GetRecords(ctx, &streamsdk.GetRecordsInput{ShardIterator: it.ShardIterator})
	if err != nil || len(recs.Records) != 1 || recs.NextShardIterator != nil {
		t.Fatalf("reading the closed shard: %d records, next %v, %v; want 1 and no next iterator",
			len(recs.Records), recs.NextShardIterator, err)
	}

	h.clock.Advance(time.Second)
	if out, err = enable(true, types.StreamViewTypeKeysOnly); err != nil {
		t.Fatal(err)
	}
	second := aws.ToString(out.TableDescription.LatestStreamArn)
	if second == first {
		t.Fatal("re-enabling kept the old stream")
	}
	list, err := h.streams.ListStreams(ctx, &streamsdk.ListStreamsInput{TableName: aws.String("orders")})
	if err != nil || len(list.Streams) != 2 || aws.ToString(list.Streams[0].StreamArn) != first ||
		aws.ToString(list.Streams[1].StreamArn) != second {
		t.Fatalf("ListStreams = %+v, %v", list, err)
	}
	page, err := h.streams.ListStreams(ctx, &streamsdk.ListStreamsInput{Limit: aws.Int32(1)})
	if err != nil || len(page.Streams) != 1 || aws.ToString(page.LastEvaluatedStreamArn) != first {
		t.Fatalf("ListStreams page = %+v, %v", page, err)
	}
	_, err = h.streams.ListStreams(ctx, &streamsdk.ListStreamsInput{TableName: aws.String("nope")})
	var notFound *streamtypes.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		t.Errorf("ListStreams of an unknown table: %v, want ResourceNotFoundException", err)
	}

	// Deleting the table closes its stream, which stays readable.
	if _, err := h.client.DeleteTable(ctx, &sdk.DeleteTableInput{TableName: aws.String("orders")}); err != nil {
		t.Fatal(err)
	}
	info, err := h.svc.Stream(second)
	if err != nil || info.Status != StreamDisabled {
		t.Errorf("the stream of a deleted table: %+v, %v", info, err)
	}
	h.clock.Advance(25 * time.Hour)
	h.svc.TrimStreams()
	if _, err := h.svc.Stream(second); !errors.Is(err, ErrStreamNotFound) {
		t.Errorf("a stream disabled 25 hours ago after TrimStreams: %v, want ErrStreamNotFound", err)
	}
}

func TestStreamGoAPI(t *testing.T) {
	h := start(t)
	arn := h.createStreamTable(t, "events", types.StreamViewTypeNewImage)
	if got := h.svc.Streams("events"); len(got) != 1 || got[0].ARN != arn || got[0].Status != StreamEnabled ||
		got[0].LastSequenceNumber != "" {
		t.Fatalf("Streams = %+v", got)
	}
	changes, stop, err := h.svc.WatchStream(arn)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	h.put(t, "events", map[string]types.AttributeValue{"pk": str("a")})
	h.put(t, "events", map[string]types.AttributeValue{"pk": str("b")})
	select {
	case <-changes:
	default:
		t.Fatal("no change signalled after a write")
	}
	records, err := h.svc.StreamRecords(arn, "", 1)
	if err != nil || len(records) != 1 || records[0].EventName != EventInsert || records[0].DynamoDB.NewImage == nil {
		t.Fatalf("StreamRecords = %+v, %v", records, err)
	}
	rest, err := h.svc.StreamRecords(arn, records[0].DynamoDB.SequenceNumber, 0)
	if err != nil || len(rest) != 1 || rest[0].DynamoDB.Keys["pk"].S != "b" {
		t.Fatalf("StreamRecords after the first = %+v, %v", rest, err)
	}
	info, _ := h.svc.Stream(arn)
	if info.LastSequenceNumber != rest[0].DynamoDB.SequenceNumber {
		t.Errorf("LastSequenceNumber = %s, want %s", info.LastSequenceNumber, rest[0].DynamoDB.SequenceNumber)
	}
	if _, err := h.svc.StreamRecords(arn+"x", "", 0); !errors.Is(err, ErrStreamNotFound) {
		t.Errorf("StreamRecords of an unknown stream: %v", err)
	}
	h.svc.Reset()
	select {
	case <-changes:
	default:
		t.Fatal("no change signalled after a reset")
	}
	if _, err := h.svc.Stream(arn); !errors.Is(err, ErrStreamNotFound) {
		t.Errorf("a stream after Reset: %v", err)
	}
}
