package dynamodb

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

func tableARN(name string) string {
	return "arn:aws:dynamodb:" + awsapi.DefaultRegion + ":" + awsapi.DefaultAccount + ":table/" + name
}

// A table's ARN works wherever its name does, as the API reference says of
// every TableName.
func TestTableARNAsTableName(t *testing.T) {
	h := start(t)
	h.createOrders(t)
	ctx := t.Context()
	arn := aws.String(tableARN("orders"))

	d, err := h.client.DescribeTable(ctx, &sdk.DescribeTableInput{TableName: arn})
	if err != nil || aws.ToString(d.Table.TableName) != "orders" || aws.ToString(d.Table.TableArn) != *arn {
		t.Fatalf("DescribeTable by ARN = %+v, %v", d, err)
	}
	put, err := h.client.PutItem(ctx, &sdk.PutItemInput{
		TableName: arn, Item: order("c", "1", "10", "open"), ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal,
	})
	if err != nil {
		t.Fatalf("PutItem by ARN: %v", err)
	}
	if got := aws.ToString(put.ConsumedCapacity.TableName); got != *arn {
		t.Errorf("PutItem ConsumedCapacity.TableName = %q, want the ARN", got)
	}
	if _, err := h.client.UpdateItem(ctx, &sdk.UpdateItemInput{
		TableName: arn, Key: orderKey("c", "1"), UpdateExpression: aws.String("SET note = :n"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":n": str("changed")},
	}); err != nil {
		t.Fatalf("UpdateItem by ARN: %v", err)
	}
	got, err := h.client.GetItem(ctx, &sdk.GetItemInput{
		TableName: arn, Key: orderKey("c", "1"), ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal,
	})
	if err != nil || getS(t, got.Item, "note") != "changed" || aws.ToString(got.ConsumedCapacity.TableName) != *arn {
		t.Fatalf("GetItem by ARN = %+v, %v", got, err)
	}
	// By name, the response names the table by name.
	got, err = h.client.GetItem(ctx, &sdk.GetItemInput{
		TableName: aws.String("orders"), Key: orderKey("c", "1"), ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal,
	})
	if err != nil || aws.ToString(got.ConsumedCapacity.TableName) != "orders" {
		t.Fatalf("GetItem by name = %+v, %v", got, err)
	}
	q, err := h.client.Query(ctx, &sdk.QueryInput{
		TableName: arn, KeyConditionExpression: aws.String("customer = :c"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":c": str("c")},
		ReturnConsumedCapacity:    types.ReturnConsumedCapacityTotal,
	})
	if err != nil || q.Count != 1 || aws.ToString(q.ConsumedCapacity.TableName) != *arn {
		t.Fatalf("Query by ARN = %+v, %v", q, err)
	}
	sc, err := h.client.Scan(ctx, &sdk.ScanInput{TableName: arn})
	if err != nil || sc.Count != 1 {
		t.Fatalf("Scan by ARN = %+v, %v", sc, err)
	}

	// Batches: the response maps are keyed as the request was.
	bw, err := h.client.BatchWriteItem(ctx, &sdk.BatchWriteItemInput{
		RequestItems: map[string][]types.WriteRequest{
			*arn: {{PutRequest: &types.PutRequest{Item: order("c", "2", "20", "open")}}},
		},
		ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal,
	})
	if err != nil || len(bw.ConsumedCapacity) != 1 || aws.ToString(bw.ConsumedCapacity[0].TableName) != *arn {
		t.Fatalf("BatchWriteItem by ARN = %+v, %v", bw, err)
	}
	bg, err := h.client.BatchGetItem(ctx, &sdk.BatchGetItemInput{
		RequestItems: map[string]types.KeysAndAttributes{
			*arn: {Keys: []map[string]types.AttributeValue{orderKey("c", "1"), orderKey("c", "2")}},
		},
	})
	if err != nil || len(bg.Responses[*arn]) != 2 || len(bg.Responses) != 1 {
		t.Fatalf("BatchGetItem by ARN = %+v, %v", bg.Responses, err)
	}
	_, err = h.client.BatchGetItem(ctx, &sdk.BatchGetItemInput{
		RequestItems: map[string]types.KeysAndAttributes{
			*arn:     {Keys: []map[string]types.AttributeValue{orderKey("c", "1")}},
			"orders": {Keys: []map[string]types.AttributeValue{orderKey("c", "2")}},
		},
	})
	wantAPIError(t, err, "ValidationException", "more than once")

	// Transactions: one item named by the name and by the ARN is one item.
	tw, err := h.client.TransactWriteItems(ctx, &sdk.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{
			{Put: &types.Put{TableName: arn, Item: order("c", "3", "30", "open")}},
			{Delete: &types.Delete{TableName: aws.String("orders"), Key: orderKey("c", "2")}},
		},
		ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal,
	})
	if err != nil || len(tw.ConsumedCapacity) != 1 || aws.ToString(tw.ConsumedCapacity[0].TableName) != *arn {
		t.Fatalf("TransactWriteItems by ARN = %+v, %v", tw, err)
	}
	_, err = h.client.TransactWriteItems(ctx, &sdk.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{
			{Put: &types.Put{TableName: arn, Item: order("c", "3", "30", "open")}},
			{Delete: &types.Delete{TableName: aws.String("orders"), Key: orderKey("c", "3")}},
		},
	})
	wantAPIError(t, err, "ValidationException", "multiple operations on one item")
	tg, err := h.client.TransactGetItems(ctx, &sdk.TransactGetItemsInput{
		TransactItems: []types.TransactGetItem{{Get: &types.Get{TableName: arn, Key: orderKey("c", "3")}}},
	})
	if err != nil || len(tg.Responses) != 1 || getS(t, tg.Responses[0].Item, "order") != "3" {
		t.Fatalf("TransactGetItems by ARN = %+v, %v", tg, err)
	}
	_, err = h.client.TransactGetItems(ctx, &sdk.TransactGetItemsInput{
		TransactItems: []types.TransactGetItem{
			{Get: &types.Get{TableName: arn, Key: orderKey("c", "3")}},
			{Get: &types.Get{TableName: aws.String("orders"), Key: orderKey("c", "3")}},
		},
	})
	wantAPIError(t, err, "ValidationException", "multiple operations on one item")

	// The control plane.
	if _, err := h.client.UpdateTimeToLive(ctx, &sdk.UpdateTimeToLiveInput{
		TableName: arn, TimeToLiveSpecification: &types.TimeToLiveSpecification{AttributeName: aws.String("expires"), Enabled: aws.Bool(false)},
	}); err != nil {
		t.Fatalf("UpdateTimeToLive by ARN: %v", err)
	}
	ttl, err := h.client.DescribeTimeToLive(ctx, &sdk.DescribeTimeToLiveInput{TableName: arn})
	if err != nil || ttl.TimeToLiveDescription.TimeToLiveStatus != types.TimeToLiveStatusDisabled {
		t.Fatalf("DescribeTimeToLive by ARN = %+v, %v", ttl, err)
	}
	if _, err := h.client.UpdateTable(ctx, &sdk.UpdateTableInput{TableName: arn, DeletionProtectionEnabled: aws.Bool(false)}); err != nil {
		t.Fatalf("UpdateTable by ARN: %v", err)
	}
	if _, err := h.client.DeleteItem(ctx, &sdk.DeleteItemInput{TableName: arn, Key: orderKey("c", "1")}); err != nil {
		t.Fatalf("DeleteItem by ARN: %v", err)
	}
	if _, err := h.client.DeleteTable(ctx, &sdk.DeleteTableInput{TableName: arn}); err != nil {
		t.Fatalf("DeleteTable by ARN: %v", err)
	}
	if h.svc.HasTable("orders") {
		t.Fatal("the table is still there after DeleteTable by ARN")
	}

	// CreateTable takes the ARN too, and names the table by its name.
	created, err := h.client.CreateTable(ctx, &sdk.CreateTableInput{
		TableName:            aws.String(tableARN("made-by-arn")),
		KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: types.KeyTypeHash}},
		AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: types.ScalarAttributeTypeS}},
		BillingMode:          types.BillingModePayPerRequest,
	})
	if err != nil || aws.ToString(created.TableDescription.TableName) != "made-by-arn" {
		t.Fatalf("CreateTable by ARN = %+v, %v", created, err)
	}
}

func TestTableARNErrors(t *testing.T) {
	h := start(t)
	h.createOrders(t)
	ctx := t.Context()
	get := func(ref string) error {
		_, err := h.client.GetItem(ctx, &sdk.GetItemInput{TableName: aws.String(ref), Key: orderKey("c", "1")})
		return err
	}
	for name, tt := range map[string]struct{ ref, code, msg string }{
		"missing table":   {tableARN("nope"), "ResourceNotFoundException", "not found"},
		"other account":   {"arn:aws:dynamodb:" + awsapi.DefaultRegion + ":999999999999:table/orders", "ResourceNotFoundException", "not found"},
		"other region":    {"arn:aws:dynamodb:ap-south-1:" + awsapi.DefaultAccount + ":table/orders", "ValidationException", "region"},
		"other service":   {"arn:aws:sqs:" + awsapi.DefaultRegion + ":" + awsapi.DefaultAccount + ":table/orders", "ValidationException", "Invalid table ARN"},
		"an index's ARN":  {tableARN("orders") + "/index/by-status", "ValidationException", "Invalid table ARN"},
		"no resource":     {"arn:aws:dynamodb:" + awsapi.DefaultRegion + ":" + awsapi.DefaultAccount, "ValidationException", "Invalid table ARN"},
		"not a table ARN": {"arn:aws:dynamodb:" + awsapi.DefaultRegion + ":" + awsapi.DefaultAccount + ":stream/orders", "ValidationException", "Invalid table ARN"},
	} {
		t.Run(name, func(t *testing.T) { wantAPIError(t, get(tt.ref), tt.code, tt.msg) })
	}
	// The same errors in a batch and in a transaction.
	other := "arn:aws:dynamodb:ap-south-1:" + awsapi.DefaultAccount + ":table/orders"
	_, err := h.client.BatchGetItem(ctx, &sdk.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
		other: {Keys: []map[string]types.AttributeValue{orderKey("c", "1")}},
	}})
	wantAPIError(t, err, "ValidationException", "region")
	_, err = h.client.TransactWriteItems(ctx, &sdk.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
		{Delete: &types.Delete{TableName: aws.String(other), Key: orderKey("c", "1")}},
	}})
	wantAPIError(t, err, "ValidationException", "region")
	_, err = h.client.CreateTable(ctx, &sdk.CreateTableInput{
		TableName:            aws.String("arn:aws:dynamodb:" + awsapi.DefaultRegion + ":999999999999:table/theirs"),
		KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: types.KeyTypeHash}},
		AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: types.ScalarAttributeTypeS}},
		BillingMode:          types.BillingModePayPerRequest,
	})
	wantAPIError(t, err, "ValidationException", "another account")
}
