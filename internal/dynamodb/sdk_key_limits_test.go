package dynamodb

import (
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// A partition key value has at most 2048 bytes, a sort key value 1024, on a
// table and on an index, in every operation that takes a key.
func TestKeyLengthLimits(t *testing.T) {
	h := start(t)
	h.createOrders(t)
	ctx := t.Context()
	orders := aws.String("orders")
	longPK, longSK := strings.Repeat("p", 2049), strings.Repeat("s", 1025)
	const hashMsg, rangeMsg = "Size of hashkey has exceeded the maximum size limit of 2048 bytes",
		"Size of rangekey has exceeded the maximum size limit of 1024 bytes"

	// The longest keys are fine; bytes count, not characters.
	h.put(t, "orders", order(strings.Repeat("p", 2048), strings.Repeat("s", 1024), "", ""))
	_, err := h.client.PutItem(ctx, &sdk.PutItemInput{TableName: orders, Item: order(strings.Repeat("é", 1025), "1", "", "")})
	wantAPIError(t, err, "ValidationException", hashMsg)

	_, err = h.client.PutItem(ctx, &sdk.PutItemInput{TableName: orders, Item: order(longPK, "1", "", "")})
	wantAPIError(t, err, "ValidationException", hashMsg)
	_, err = h.client.PutItem(ctx, &sdk.PutItemInput{TableName: orders, Item: order("c", longSK, "", "")})
	wantAPIError(t, err, "ValidationException", rangeMsg)
	_, err = h.client.GetItem(ctx, &sdk.GetItemInput{TableName: orders, Key: orderKey(longPK, "1")})
	wantAPIError(t, err, "ValidationException", hashMsg)
	_, err = h.client.DeleteItem(ctx, &sdk.DeleteItemInput{TableName: orders, Key: orderKey("c", longSK)})
	wantAPIError(t, err, "ValidationException", rangeMsg)
	_, err = h.client.UpdateItem(ctx, &sdk.UpdateItemInput{
		TableName: orders, Key: orderKey("c", longSK), UpdateExpression: aws.String("SET note = :n"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":n": str("n")},
	})
	wantAPIError(t, err, "ValidationException", rangeMsg)
	_, err = h.client.BatchWriteItem(ctx, &sdk.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
		"orders": {{PutRequest: &types.PutRequest{Item: order(longPK, "1", "", "")}}},
	}})
	wantAPIError(t, err, "ValidationException", hashMsg)
	_, err = h.client.BatchGetItem(ctx, &sdk.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
		"orders": {Keys: []map[string]types.AttributeValue{orderKey("c", longSK)}},
	}})
	wantAPIError(t, err, "ValidationException", rangeMsg)
	_, err = h.client.TransactWriteItems(ctx, &sdk.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
		{Put: &types.Put{TableName: orders, Item: order("c", longSK, "", "")}},
	}})
	wantAPIError(t, err, "ValidationException", rangeMsg)

	// The global index by-status has status as its partition key: a write
	// that would break the index's key is refused, by PutItem and UpdateItem.
	_, err = h.client.PutItem(ctx, &sdk.PutItemInput{TableName: orders, Item: order("c", "1", "5", longPK)})
	wantAPIError(t, err, "ValidationException", hashMsg+". IndexName: by-status, IndexKey: status")
	h.put(t, "orders", order("c", "1", "5", "open"))
	_, err = h.client.UpdateItem(ctx, &sdk.UpdateItemInput{
		TableName: orders, Key: orderKey("c", "1"), UpdateExpression: aws.String("SET #s = :s"),
		ExpressionAttributeNames:  map[string]string{"#s": "status"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":s": str(longPK)},
	})
	wantAPIError(t, err, "ValidationException", "IndexName: by-status, IndexKey: status")
}

// An index created over items whose attribute is too long for its key leaves
// them out, as DynamoDB's backfill does.
func TestBackfillLeavesOutTooLongKeys(t *testing.T) {
	h := start(t)
	h.createOrders(t)
	ctx := t.Context()
	long := order("c", "1", "", "")
	long["zone"] = str(strings.Repeat("z", 1025))
	h.put(t, "orders", long)
	short := order("c", "2", "", "")
	short["zone"] = str("a")
	short["region"] = str("eu")
	h.put(t, "orders", short)
	long["region"] = str("eu")
	h.put(t, "orders", long)

	out, err := h.client.UpdateTable(ctx, &sdk.UpdateTableInput{
		TableName: aws.String("orders"),
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("region"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("zone"), AttributeType: types.ScalarAttributeTypeS},
		},
		GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{{Create: &types.CreateGlobalSecondaryIndexAction{
			IndexName: aws.String("by-zone"),
			KeySchema: []types.KeySchemaElement{
				{AttributeName: aws.String("region"), KeyType: types.KeyTypeHash},
				{AttributeName: aws.String("zone"), KeyType: types.KeyTypeRange},
			},
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
		}}},
	})
	if err != nil {
		t.Fatalf("UpdateTable: %v", err)
	}
	for _, g := range out.TableDescription.GlobalSecondaryIndexes {
		if aws.ToString(g.IndexName) == "by-zone" && aws.ToInt64(g.ItemCount) != 1 {
			t.Errorf("by-zone has %d items, want 1: the item with the long zone stays out", aws.ToInt64(g.ItemCount))
		}
	}
}
