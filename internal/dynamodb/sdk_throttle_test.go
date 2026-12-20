package dynamodb

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// startThrottled is a service that enforces provisioned throughput, with a
// table "events" of the given read and write capacity units, keyed by "id",
// and a global secondary index "by-kind" of its own throughput.
func startThrottled(t *testing.T, read, write, indexRead, indexWrite int64) *harness {
	t.Helper()
	h := start(t)
	h.svc.EnforceCapacity()
	if err := h.svc.CreateTable(TableSpec{
		Name:         "events",
		PartitionKey: KeyAttribute{Name: "id", Type: TypeString},
		BillingMode:  Provisioned, ReadCapacity: read, WriteCapacity: write,
		GlobalIndexes: []IndexSpec{{
			Name: "by-kind", PartitionKey: KeyAttribute{Name: "kind", Type: TypeString},
			Projection: Projection{Type: ProjectAll}, ReadCapacity: indexRead, WriteCapacity: indexWrite,
		}},
	}); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
	return h
}

func event(id string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"id": str(id)}
}

func (h *harness) putEvent(t *testing.T, item map[string]types.AttributeValue) error {
	t.Helper()
	_, err := h.client.PutItem(t.Context(), &sdk.PutItemInput{TableName: aws.String("events"), Item: item})
	return err
}

// wantThrottled asserts err is DynamoDB's
// ProvisionedThroughputExceededException with the one throttling reason.
func wantThrottled(t *testing.T, what string, err error, reason, resource string) {
	t.Helper()
	var throttled *types.ProvisionedThroughputExceededException
	if !errors.As(err, &throttled) {
		t.Fatalf("%s: %v, want ProvisionedThroughputExceededException", what, err)
	}
	if !strings.HasPrefix(throttled.ErrorMessage(), "You exceeded your maximum allowed provisioned throughput") {
		t.Errorf("%s: message = %q", what, throttled.ErrorMessage())
	}
	if len(throttled.ThrottlingReasons) != 1 || aws.ToString(throttled.ThrottlingReasons[0].Reason) != reason ||
		aws.ToString(throttled.ThrottlingReasons[0].Resource) != resource {
		t.Errorf("%s: reasons = %+v, want %s on %s", what, throttled.ThrottlingReasons, reason, resource)
	}
}

const eventsARN = "arn:aws:dynamodb:eu-central-1:000000000000:table/events"

// A provisioned table takes its write capacity units a second, then
// throttles until the clock gives it more.
func TestSDKProvisionedWritesAreThrottled(t *testing.T) {
	h := startThrottled(t, 5, 2, 5, 5)
	for i := range 2 {
		if err := h.putEvent(t, event(fmt.Sprint(i))); err != nil {
			t.Fatalf("PutItem %d: %v", i, err)
		}
	}
	wantThrottled(t, "the third PutItem", h.putEvent(t, event("3")), "TableWriteProvisionedThroughputExceeded", eventsARN)
	_, err := h.client.DeleteItem(t.Context(), &sdk.DeleteItemInput{TableName: aws.String("events"), Key: event("0")})
	wantThrottled(t, "DeleteItem", err, "TableWriteProvisionedThroughputExceeded", eventsARN)
	_, err = h.client.UpdateItem(t.Context(), &sdk.UpdateItemInput{TableName: aws.String("events"), Key: event("0"),
		UpdateExpression: aws.String("SET n = :n"), ExpressionAttributeValues: map[string]types.AttributeValue{":n": num("1")}})
	wantThrottled(t, "UpdateItem", err, "TableWriteProvisionedThroughputExceeded", eventsARN)

	// Reads have a budget of their own.
	if _, err := h.client.GetItem(t.Context(), &sdk.GetItemInput{TableName: aws.String("events"), Key: event("0")}); err != nil {
		t.Fatalf("GetItem while writes are throttled: %v", err)
	}
	// The throttled writes changed nothing.
	out, err := h.client.Scan(t.Context(), &sdk.ScanInput{TableName: aws.String("events"), Select: types.SelectCount})
	if err != nil || out.Count != 2 {
		t.Fatalf("Scan: %d items, %v; want 2", out.Count, err)
	}

	// Half a second is one more unit, a second two.
	h.clock.Advance(500 * time.Millisecond)
	if err := h.putEvent(t, event("3")); err != nil {
		t.Fatalf("PutItem after half a second: %v", err)
	}
	wantThrottled(t, "the next PutItem", h.putEvent(t, event("4")), "TableWriteProvisionedThroughputExceeded", eventsARN)
	h.clock.Advance(time.Second)
	for i := range 2 {
		if err := h.putEvent(t, event(fmt.Sprint("later-", i))); err != nil {
			t.Fatalf("PutItem %d after a second: %v", i, err)
		}
	}
	wantThrottled(t, "the PutItem after those", h.putEvent(t, event("5")), "TableWriteProvisionedThroughputExceeded", eventsARN)
}

// Unused capacity is kept for bursts, up to 300 seconds of it.
func TestSDKProvisionedBurstCapacity(t *testing.T) {
	h := startThrottled(t, 1, 1, 1, 1)
	h.clock.Advance(time.Hour)
	for i := range burstSeconds {
		if err := h.putEvent(t, event(fmt.Sprint(i))); err != nil {
			t.Fatalf("PutItem %d of a burst: %v", i, err)
		}
	}
	wantThrottled(t, "the PutItem after the burst", h.putEvent(t, event("x")), "TableWriteProvisionedThroughputExceeded", eventsARN)
}

// Reads cost half a unit when eventually consistent, and a request that is
// let in may take more than is left: later ones wait for the debt.
func TestSDKProvisionedReadsAreThrottled(t *testing.T) {
	h := startThrottled(t, 1, 100, 1, 100)
	ctx := t.Context()
	big := event("big")
	big["payload"] = str(strings.Repeat("x", 9000)) // three 4 KB blocks to read
	if err := h.putEvent(t, big); err != nil {
		t.Fatal(err)
	}
	get := func(id string, consistent bool) error {
		_, err := h.client.GetItem(ctx, &sdk.GetItemInput{TableName: aws.String("events"), Key: event(id), ConsistentRead: aws.Bool(consistent)})
		return err
	}
	for i := range 2 {
		if err := get("none", false); err != nil {
			t.Fatalf("eventually consistent GetItem %d: %v", i, err)
		}
	}
	wantThrottled(t, "the third GetItem", get("none", false), "TableReadProvisionedThroughputExceeded", eventsARN)
	_, err := h.client.Query(ctx, &sdk.QueryInput{TableName: aws.String("events"), KeyConditionExpression: aws.String("id = :id"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":id": str("big")}})
	wantThrottled(t, "Query", err, "TableReadProvisionedThroughputExceeded", eventsARN)
	_, err = h.client.Scan(ctx, &sdk.ScanInput{TableName: aws.String("events")})
	wantThrottled(t, "Scan", err, "TableReadProvisionedThroughputExceeded", eventsARN)

	// A strongly consistent read of the big item takes 3 units of the 1
	// there is: it is let in, and the table owes 2.
	h.clock.Advance(time.Second)
	if err := get("big", true); err != nil {
		t.Fatalf("GetItem of the big item: %v", err)
	}
	h.clock.Advance(2 * time.Second)
	wantThrottled(t, "GetItem while the table owes", get("none", false), "TableReadProvisionedThroughputExceeded", eventsARN)
	h.clock.Advance(time.Second)
	if err := get("none", false); err != nil {
		t.Fatalf("GetItem once the debt is paid: %v", err)
	}
}

// A global secondary index has throughput of its own: a write that changes
// it needs its write capacity, a query through it its read capacity.
func TestSDKProvisionedIndexIsThrottled(t *testing.T) {
	h := startThrottled(t, 100, 100, 1, 1)
	ctx := t.Context()
	indexARN := eventsARN + "/index/by-kind"
	kind := func(id string) map[string]types.AttributeValue {
		item := event(id)
		item["kind"] = str("click")
		return item
	}
	if err := h.putEvent(t, kind("1")); err != nil {
		t.Fatalf("the first write to the index: %v", err)
	}
	wantThrottled(t, "the second write to the index", h.putEvent(t, kind("2")), "IndexWriteProvisionedThroughputExceeded", indexARN)
	// An item that is not in the index does not need it.
	if err := h.putEvent(t, event("plain")); err != nil {
		t.Fatalf("a write that leaves the index alone: %v", err)
	}

	query := func() error {
		_, err := h.client.Query(ctx, &sdk.QueryInput{TableName: aws.String("events"), IndexName: aws.String("by-kind"),
			KeyConditionExpression:    aws.String("kind = :k"),
			ExpressionAttributeValues: map[string]types.AttributeValue{":k": str("click")}})
		return err
	}
	for i := range 2 {
		if err := query(); err != nil {
			t.Fatalf("Query %d of the index: %v", i, err)
		}
	}
	wantThrottled(t, "the third Query of the index", query(), "IndexReadProvisionedThroughputExceeded", indexARN)
	// The table itself still reads.
	if _, err := h.client.GetItem(ctx, &sdk.GetItemInput{TableName: aws.String("events"), Key: event("1")}); err != nil {
		t.Fatalf("GetItem from the table: %v", err)
	}
}

// BatchWriteItem writes what the capacity allows and returns the rest as
// unprocessed; it fails only when it could write nothing.
func TestSDKBatchWriteReturnsUnprocessedItems(t *testing.T) {
	h := startThrottled(t, 5, 3, 5, 5)
	ctx := t.Context()
	var requests []types.WriteRequest
	for i := range 5 {
		requests = append(requests, types.WriteRequest{PutRequest: &types.PutRequest{Item: event(fmt.Sprint(i))}})
	}
	out, err := h.client.BatchWriteItem(ctx, &sdk.BatchWriteItemInput{
		RequestItems: map[string][]types.WriteRequest{"events": requests}, ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal,
	})
	if err != nil {
		t.Fatalf("BatchWriteItem: %v", err)
	}
	left := out.UnprocessedItems["events"]
	if len(left) != 2 || getS(t, left[0].PutRequest.Item, "id") != "3" || getS(t, left[1].PutRequest.Item, "id") != "4" {
		t.Fatalf("UnprocessedItems = %+v, want the items 3 and 4", out.UnprocessedItems)
	}
	if len(out.ConsumedCapacity) != 1 || aws.ToFloat64(out.ConsumedCapacity[0].CapacityUnits) != 3 {
		t.Errorf("ConsumedCapacity = %+v, want the 3 units written", out.ConsumedCapacity)
	}
	scan, err := h.client.Scan(ctx, &sdk.ScanInput{TableName: aws.String("events"), Select: types.SelectCount})
	if err != nil || scan.Count != 3 {
		t.Fatalf("Scan: %d items, %v; want the 3 written", scan.Count, err)
	}

	// Sent again at once, none of the rest can be written.
	_, err = h.client.BatchWriteItem(ctx, &sdk.BatchWriteItemInput{RequestItems: out.UnprocessedItems})
	wantThrottled(t, "BatchWriteItem of the rest", err, "TableWriteProvisionedThroughputExceeded", eventsARN)

	h.clock.Advance(time.Second)
	out, err = h.client.BatchWriteItem(ctx, &sdk.BatchWriteItemInput{RequestItems: out.UnprocessedItems})
	if err != nil || len(out.UnprocessedItems) != 0 {
		t.Fatalf("BatchWriteItem of the rest, a second later: %+v, %v", out.UnprocessedItems, err)
	}
}

// BatchGetItem reads what the capacity allows and returns the other keys
// as unprocessed, with the request's settings for them.
func TestSDKBatchGetReturnsUnprocessedKeys(t *testing.T) {
	h := startThrottled(t, 2, 100, 5, 100)
	ctx := t.Context()
	var keys []map[string]types.AttributeValue
	for i := range 4 {
		if err := h.putEvent(t, event(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, event(fmt.Sprint(i)))
	}
	request := map[string]types.KeysAndAttributes{"events": {
		Keys: keys, ConsistentRead: aws.Bool(true), ProjectionExpression: aws.String("#i"),
		ExpressionAttributeNames: map[string]string{"#i": "id"},
	}}
	out, err := h.client.BatchGetItem(ctx, &sdk.BatchGetItemInput{RequestItems: request})
	if err != nil {
		t.Fatalf("BatchGetItem: %v", err)
	}
	left := out.UnprocessedKeys["events"]
	if len(out.Responses["events"]) != 2 || len(left.Keys) != 2 || getS(t, left.Keys[0], "id") != "2" {
		t.Fatalf("read %d items, left %+v; want 2 read and the keys 2 and 3 left", len(out.Responses["events"]), left.Keys)
	}
	if !aws.ToBool(left.ConsistentRead) || aws.ToString(left.ProjectionExpression) != "#i" || left.ExpressionAttributeNames["#i"] != "id" {
		t.Errorf("UnprocessedKeys lost the request's settings: %+v", left)
	}

	_, err = h.client.BatchGetItem(ctx, &sdk.BatchGetItemInput{RequestItems: out.UnprocessedKeys})
	wantThrottled(t, "BatchGetItem of the rest", err, "TableReadProvisionedThroughputExceeded", eventsARN)

	h.clock.Advance(time.Second)
	out, err = h.client.BatchGetItem(ctx, &sdk.BatchGetItemInput{RequestItems: out.UnprocessedKeys})
	if err != nil || len(out.Responses["events"]) != 2 || len(out.UnprocessedKeys) != 0 {
		t.Fatalf("BatchGetItem of the rest, a second later: %+v, %v", out, err)
	}
}

// A transaction without capacity is cancelled, each of its actions on the
// throttled table with the reason ProvisionedThroughputExceeded.
func TestSDKTransactionIsCancelledWithoutCapacity(t *testing.T) {
	h := startThrottled(t, 2, 2, 5, 5)
	ctx := t.Context()
	h.createOrders(t) // an on-demand table in the same transaction
	write := func(id string) error {
		_, err := h.client.TransactWriteItems(ctx, &sdk.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
			{Put: &types.Put{TableName: aws.String("orders"), Item: order("c", id, "1", "new")}},
			{Put: &types.Put{TableName: aws.String("events"), Item: event(id)}},
		}})
		return err
	}
	// A transactional write costs two units: the table's second holds one.
	if err := write("1"); err != nil {
		t.Fatalf("the first transaction: %v", err)
	}
	err := write("2")
	var cancelled *types.TransactionCanceledException
	if !errors.As(err, &cancelled) {
		t.Fatalf("the second transaction: %v, want TransactionCanceledException", err)
	}
	reasons := cancelled.CancellationReasons
	if len(reasons) != 2 || aws.ToString(reasons[0].Code) != "None" || aws.ToString(reasons[1].Code) != "ProvisionedThroughputExceeded" ||
		!strings.HasPrefix(aws.ToString(reasons[1].Message), "The level of configured provisioned throughput for the table was exceeded.") {
		t.Fatalf("reasons = %+v", reasons)
	}
	// Nothing of it was written, to either table.
	got, err := h.client.GetItem(ctx, &sdk.GetItemInput{TableName: aws.String("orders"), Key: orderKey("c", "2")})
	if err != nil || got.Item != nil {
		t.Fatalf("the cancelled transaction wrote %v, %v", got.Item, err)
	}

	read := func() error {
		_, err := h.client.TransactGetItems(ctx, &sdk.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
			{Get: &types.Get{TableName: aws.String("events"), Key: event("1")}},
		}})
		return err
	}
	if err := read(); err != nil {
		t.Fatalf("the first TransactGetItems: %v", err)
	}
	if err := read(); !errors.As(err, &cancelled) || aws.ToString(cancelled.CancellationReasons[0].Code) != "ProvisionedThroughputExceeded" {
		t.Fatalf("the second TransactGetItems: %v, want it cancelled", err)
	}
}

// A table in the PAY_PER_REQUEST mode is never throttled, and UpdateTable
// changes what a table's budgets fill with.
func TestSDKThrottlingFollowsTheBillingMode(t *testing.T) {
	h := startThrottled(t, 1, 1, 1, 1)
	ctx := t.Context()
	h.createOrders(t)
	for i := range 50 {
		h.put(t, "orders", order("c", fmt.Sprint(i), "1", "new"))
	}

	if err := h.putEvent(t, event("1")); err != nil {
		t.Fatal(err)
	}
	wantThrottled(t, "PutItem", h.putEvent(t, event("2")), "TableWriteProvisionedThroughputExceeded", eventsARN)
	if _, err := h.client.UpdateTable(ctx, &sdk.UpdateTableInput{
		TableName:             aws.String("events"),
		ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(4)},
	}); err != nil {
		t.Fatalf("UpdateTable: %v", err)
	}
	h.clock.Advance(time.Second)
	for i := range 4 {
		if err := h.putEvent(t, event(fmt.Sprint("more-", i))); err != nil {
			t.Fatalf("PutItem %d at 4 units a second: %v", i, err)
		}
	}
	wantThrottled(t, "the fifth PutItem", h.putEvent(t, event("5")), "TableWriteProvisionedThroughputExceeded", eventsARN)

	if _, err := h.client.UpdateTable(ctx, &sdk.UpdateTableInput{
		TableName: aws.String("events"), BillingMode: types.BillingModePayPerRequest,
	}); err != nil {
		t.Fatalf("UpdateTable to PAY_PER_REQUEST: %v", err)
	}
	for i := range 20 {
		if err := h.putEvent(t, event(fmt.Sprint("free-", i))); err != nil {
			t.Fatalf("PutItem %d on demand: %v", i, err)
		}
	}
}

// Without EnforceCapacity a provisioned table is never throttled.
func TestSDKNoThrottlingByDefault(t *testing.T) {
	h := start(t)
	if err := h.svc.CreateTable(TableSpec{
		Name: "events", PartitionKey: KeyAttribute{Name: "id", Type: TypeString},
		BillingMode: Provisioned, ReadCapacity: 1, WriteCapacity: 1,
	}); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		if err := h.putEvent(t, event(fmt.Sprint(i))); err != nil {
			t.Fatalf("PutItem %d: %v", i, err)
		}
	}
	out, err := h.client.BatchGetItem(t.Context(), &sdk.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
		"events": {Keys: []map[string]types.AttributeValue{event("1"), event("2"), event("3")}},
	}})
	if err != nil || len(out.Responses["events"]) != 3 || len(out.UnprocessedKeys) != 0 {
		t.Fatalf("BatchGetItem: %+v, %v", out, err)
	}
}
