package dynamodb

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	streamtypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
)

func exists(b bool) *types.ExpectedAttributeValue {
	return &types.ExpectedAttributeValue{Exists: aws.Bool(b)}
}

func cond(op types.ComparisonOperator, values ...types.AttributeValue) types.Condition {
	return types.Condition{ComparisonOperator: op, AttributeValueList: values}
}

func expect(op types.ComparisonOperator, values ...types.AttributeValue) types.ExpectedAttributeValue {
	return types.ExpectedAttributeValue{ComparisonOperator: op, AttributeValueList: values}
}

func ss(v ...string) types.AttributeValue { return &types.AttributeValueMemberSS{Value: v} }

// TestSDKLegacyKCLLeaseTable makes the calls the Kinesis Client Library makes
// on its lease table, which it keeps with the legacy parameters.
func TestSDKLegacyKCLLeaseTable(t *testing.T) {
	h := start(t)
	ctx := t.Context()
	created, err := h.client.CreateTable(ctx, &sdk.CreateTableInput{
		TableName:   aws.String("app-leases"),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("leaseKey"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema:           []types.KeySchemaElement{{AttributeName: aws.String("leaseKey"), KeyType: types.KeyTypeHash}},
		StreamSpecification: &types.StreamSpecification{StreamEnabled: aws.Bool(true), StreamViewType: types.StreamViewTypeNewAndOldImages},
	})
	if err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
	arn := aws.ToString(created.TableDescription.LatestStreamArn)
	table := aws.String("app-leases")
	key := map[string]types.AttributeValue{"leaseKey": str("shardId-000")}

	// createLeaseIfNotExists
	lease := map[string]types.AttributeValue{
		"leaseKey": str("shardId-000"), "leaseCounter": num("0"), "checkpoint": str("TRIM_HORIZON"),
		"ownerSwitchesSinceCheckpoint": num("0"),
	}
	create := &sdk.PutItemInput{TableName: table, Item: lease, Expected: map[string]types.ExpectedAttributeValue{
		"leaseKey": *exists(false),
	}}
	if _, err := h.client.PutItem(ctx, create); err != nil {
		t.Fatalf("createLeaseIfNotExists: %v", err)
	}
	_, err = h.client.PutItem(ctx, create)
	var failed *types.ConditionalCheckFailedException
	if !errors.As(err, &failed) {
		t.Fatalf("second createLeaseIfNotExists: %v, want ConditionalCheckFailedException", err)
	}

	// takeLease: the counter must be the one read, and no owner yet.
	take, err := h.client.UpdateItem(ctx, &sdk.UpdateItemInput{
		TableName: table, Key: key,
		Expected: map[string]types.ExpectedAttributeValue{
			"leaseCounter": {Value: num("0")},
			"leaseOwner":   *exists(false),
		},
		AttributeUpdates: map[string]types.AttributeValueUpdate{
			"leaseOwner":                   {Value: str("worker-1"), Action: types.AttributeActionPut},
			"leaseCounter":                 {Value: num("1"), Action: types.AttributeActionAdd},
			"ownerSwitchesSinceCheckpoint": {Value: num("1"), Action: types.AttributeActionAdd},
		},
		ReturnValues: types.ReturnValueUpdatedNew,
	})
	if err != nil {
		t.Fatalf("takeLease: %v", err)
	}
	if getS(t, take.Attributes, "leaseOwner") != "worker-1" || getN(t, take.Attributes, "leaseCounter") != "1" ||
		len(take.Attributes) != 3 {
		t.Fatalf("takeLease UPDATED_NEW = %v", take.Attributes)
	}

	// renewLease with a stale counter fails, and returns the lease when asked.
	_, err = h.client.UpdateItem(ctx, &sdk.UpdateItemInput{
		TableName: table, Key: key,
		Expected: map[string]types.ExpectedAttributeValue{
			"leaseCounter": {Value: num("0")}, "leaseOwner": {Value: str("worker-1")},
		},
		AttributeUpdates: map[string]types.AttributeValueUpdate{
			"leaseCounter": {Value: num("1"), Action: types.AttributeActionAdd},
		},
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	})
	if !errors.As(err, &failed) || getN(t, failed.Item, "leaseCounter") != "1" {
		t.Fatalf("stale renewLease: %v, want ConditionalCheckFailedException with the lease", err)
	}

	// updateLease (checkpoint): PUT and DELETE without a value.
	if _, err := h.client.UpdateItem(ctx, &sdk.UpdateItemInput{
		TableName: table, Key: key,
		Expected: map[string]types.ExpectedAttributeValue{
			"leaseCounter": {Value: num("1")}, "leaseOwner": {Value: str("worker-1")},
		},
		AttributeUpdates: map[string]types.AttributeValueUpdate{
			"leaseCounter":                 {Value: num("1"), Action: types.AttributeActionAdd},
			"checkpoint":                   {Value: str("49590338271490256608559692538361571095921575989136588898")},
			"ownerSwitchesSinceCheckpoint": {Action: types.AttributeActionDelete},
		},
	}); err != nil {
		t.Fatalf("updateLease: %v", err)
	}

	// listLeases: a consistent scan.
	scan, err := h.client.Scan(ctx, &sdk.ScanInput{TableName: table, ConsistentRead: aws.Bool(true)})
	if err != nil || len(scan.Items) != 1 {
		t.Fatalf("listLeases = %v, %v", scan.Items, err)
	}
	got := scan.Items[0]
	if getN(t, got, "leaseCounter") != "2" || getS(t, got, "leaseOwner") != "worker-1" ||
		getS(t, got, "checkpoint") == "TRIM_HORIZON" || got["ownerSwitchesSinceCheckpoint"] != nil {
		t.Fatalf("lease = %v", got)
	}

	// deleteLease by another owner fails; by the owner it deletes.
	del := &sdk.DeleteItemInput{TableName: table, Key: key, Expected: map[string]types.ExpectedAttributeValue{
		"leaseOwner": {Value: str("worker-2")},
	}}
	if _, err := h.client.DeleteItem(ctx, del); !errors.As(err, &failed) {
		t.Fatalf("deleteLease by another owner: %v, want ConditionalCheckFailedException", err)
	}
	del.Expected["leaseOwner"] = types.ExpectedAttributeValue{Value: str("worker-1")}
	if _, err := h.client.DeleteItem(ctx, del); err != nil {
		t.Fatalf("deleteLease: %v", err)
	}

	var names []string
	for _, r := range h.readAll(t, arn) {
		names = append(names, string(r.EventName))
	}
	if fmt.Sprint(names) != "[INSERT MODIFY MODIFY REMOVE]" {
		t.Fatalf("stream records = %v", names)
	}
	records := h.readAll(t, arn)
	if v := records[2].Dynamodb.NewImage["leaseCounter"].(*streamtypes.AttributeValueMemberN).Value; v != "2" {
		t.Errorf("checkpoint record new leaseCounter = %s", v)
	}
}

func TestSDKLegacyExpectedOperators(t *testing.T) {
	h := start(t)
	h.createOrders(t)
	ctx := t.Context()
	item := order("c", "1", "10", "open")
	item["tags"] = ss("red", "blue")
	item["list"] = &types.AttributeValueMemberL{Value: []types.AttributeValue{str("x"), num("2")}}
	item["bin"] = &types.AttributeValueMemberB{Value: []byte("abc")}
	h.put(t, "orders", item)

	b := func(s string) types.AttributeValue { return &types.AttributeValueMemberB{Value: []byte(s)} }
	tests := []struct {
		name     string
		expected map[string]types.ExpectedAttributeValue
		op       types.ConditionalOperator
		holds    bool
	}{
		{"EQ", map[string]types.ExpectedAttributeValue{"total": expect("EQ", num("10.0"))}, "", true},
		{"EQ other type", map[string]types.ExpectedAttributeValue{"total": expect("EQ", str("10"))}, "", false},
		{"EQ set", map[string]types.ExpectedAttributeValue{"tags": expect("EQ", ss("blue", "red"))}, "", true},
		{"EQ missing", map[string]types.ExpectedAttributeValue{"nope": expect("EQ", str("x"))}, "", false},
		{"NE", map[string]types.ExpectedAttributeValue{"status": expect("NE", str("closed"))}, "", true},
		{"NE equal", map[string]types.ExpectedAttributeValue{"status": expect("NE", str("open"))}, "", false},
		{"NE missing", map[string]types.ExpectedAttributeValue{"nope": expect("NE", str("x"))}, "", true},
		{"LT", map[string]types.ExpectedAttributeValue{"total": expect("LT", num("11"))}, "", true},
		{"LT equal", map[string]types.ExpectedAttributeValue{"total": expect("LT", num("10"))}, "", false},
		{"LE", map[string]types.ExpectedAttributeValue{"total": expect("LE", num("10"))}, "", true},
		{"GT", map[string]types.ExpectedAttributeValue{"status": expect("GT", str("ope"))}, "", true},
		{"GT other type", map[string]types.ExpectedAttributeValue{"total": expect("GT", str("1"))}, "", false},
		{"GE", map[string]types.ExpectedAttributeValue{"bin": expect("GE", b("abd"))}, "", false},
		{"NOT_NULL", map[string]types.ExpectedAttributeValue{"note": expect("NOT_NULL")}, "", true},
		{"NOT_NULL missing", map[string]types.ExpectedAttributeValue{"nope": expect("NOT_NULL")}, "", false},
		{"NULL", map[string]types.ExpectedAttributeValue{"nope": expect("NULL")}, "", true},
		{"NULL present", map[string]types.ExpectedAttributeValue{"note": expect("NULL")}, "", false},
		{"CONTAINS substring", map[string]types.ExpectedAttributeValue{"note": expect("CONTAINS", str("-1"))}, "", true},
		{"CONTAINS member", map[string]types.ExpectedAttributeValue{"tags": expect("CONTAINS", str("red"))}, "", true},
		{"CONTAINS list element", map[string]types.ExpectedAttributeValue{"list": expect("CONTAINS", num("2"))}, "", true},
		{"CONTAINS absent", map[string]types.ExpectedAttributeValue{"tags": expect("CONTAINS", str("green"))}, "", false},
		{"NOT_CONTAINS", map[string]types.ExpectedAttributeValue{"tags": expect("NOT_CONTAINS", str("green"))}, "", true},
		{"NOT_CONTAINS present", map[string]types.ExpectedAttributeValue{"tags": expect("NOT_CONTAINS", str("red"))}, "", false},
		{"BEGINS_WITH", map[string]types.ExpectedAttributeValue{"status": expect("BEGINS_WITH", str("op"))}, "", true},
		{"BEGINS_WITH binary", map[string]types.ExpectedAttributeValue{"bin": expect("BEGINS_WITH", b("ab"))}, "", true},
		{"IN", map[string]types.ExpectedAttributeValue{"status": expect("IN", str("new"), str("open"))}, "", true},
		{"IN absent", map[string]types.ExpectedAttributeValue{"status": expect("IN", str("new"))}, "", false},
		{"BETWEEN", map[string]types.ExpectedAttributeValue{"total": expect("BETWEEN", num("10"), num("20"))}, "", true},
		{"BETWEEN outside", map[string]types.ExpectedAttributeValue{"total": expect("BETWEEN", num("11"), num("20"))}, "", false},
		{"Value", map[string]types.ExpectedAttributeValue{"status": {Value: str("open")}}, "", true},
		{"Value with Exists true", map[string]types.ExpectedAttributeValue{"status": {Value: str("x"), Exists: aws.Bool(true)}}, "", false},
		{"Exists false", map[string]types.ExpectedAttributeValue{"status": *exists(false)}, "", false},
		{"AND", map[string]types.ExpectedAttributeValue{
			"status": {Value: str("open")}, "total": expect("GT", num("100")),
		}, types.ConditionalOperatorAnd, false},
		{"OR", map[string]types.ExpectedAttributeValue{
			"status": {Value: str("open")}, "total": expect("GT", num("100")),
		}, types.ConditionalOperatorOr, true},
		{"OR none", map[string]types.ExpectedAttributeValue{
			"status": {Value: str("closed")}, "total": expect("GT", num("100")),
		}, types.ConditionalOperatorOr, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := h.client.PutItem(ctx, &sdk.PutItemInput{
				TableName: aws.String("orders"), Item: item, Expected: tt.expected, ConditionalOperator: tt.op,
			})
			var failed *types.ConditionalCheckFailedException
			switch {
			case tt.holds && err != nil:
				t.Fatalf("PutItem: %v, want the condition to hold", err)
			case !tt.holds && !errors.As(err, &failed):
				t.Fatalf("PutItem: %v, want ConditionalCheckFailedException", err)
			}
		})
	}

	// Expected on a missing item: only NULL-like conditions hold.
	_, err := h.client.DeleteItem(ctx, &sdk.DeleteItemInput{
		TableName: aws.String("orders"), Key: orderKey("c", "missing"),
		Expected: map[string]types.ExpectedAttributeValue{"status": expect("NE", str("open")), "x": *exists(false)},
	})
	if err != nil {
		t.Fatalf("DeleteItem of a missing item: %v", err)
	}
}

func TestSDKLegacyAttributeUpdates(t *testing.T) {
	h := start(t)
	h.createOrders(t)
	ctx := t.Context()
	item := order("c", "1", "10", "open")
	item["tags"] = ss("a", "b")
	item["list"] = &types.AttributeValueMemberL{Value: []types.AttributeValue{str("x")}}
	h.put(t, "orders", item)
	update := func(updates map[string]types.AttributeValueUpdate, rv types.ReturnValue) (*sdk.UpdateItemOutput, error) {
		return h.client.UpdateItem(ctx, &sdk.UpdateItemInput{
			TableName: aws.String("orders"), Key: orderKey("c", "1"), AttributeUpdates: updates, ReturnValues: rv,
		})
	}

	out, err := update(map[string]types.AttributeValueUpdate{
		"total":   {Action: types.AttributeActionAdd, Value: num("-2.5")},
		"visits":  {Action: types.AttributeActionAdd, Value: num("1")},
		"tags":    {Action: types.AttributeActionAdd, Value: ss("b", "c")},
		"colours": {Action: types.AttributeActionAdd, Value: ss("red")},
		"list":    {Action: types.AttributeActionAdd, Value: &types.AttributeValueMemberL{Value: []types.AttributeValue{num("2")}}},
		"status":  {Value: str("paid")}, // PUT is the default
		"note":    {Action: types.AttributeActionDelete},
	}, types.ReturnValueUpdatedOld)
	if err != nil {
		t.Fatalf("UpdateItem: %v", err)
	}
	// UPDATED_OLD holds the updated attributes that existed.
	if len(out.Attributes) != 5 || getN(t, out.Attributes, "total") != "10" || getS(t, out.Attributes, "note") != "n-1" {
		t.Fatalf("UPDATED_OLD = %v", out.Attributes)
	}
	get, err := h.client.GetItem(ctx, &sdk.GetItemInput{TableName: aws.String("orders"), Key: orderKey("c", "1")})
	if err != nil {
		t.Fatal(err)
	}
	got := get.Item
	tags := got["tags"].(*types.AttributeValueMemberSS).Value
	slices.Sort(tags)
	list := got["list"].(*types.AttributeValueMemberL).Value
	if getN(t, got, "total") != "7.5" || getN(t, got, "visits") != "1" || fmt.Sprint(tags) != "[a b c]" ||
		len(got["colours"].(*types.AttributeValueMemberSS).Value) != 1 || len(list) != 2 ||
		getS(t, got, "status") != "paid" || got["note"] != nil {
		t.Fatalf("item = %v", got)
	}

	// DELETE with a set removes members; an emptied set goes.
	if _, err := update(map[string]types.AttributeValueUpdate{
		"tags":    {Action: types.AttributeActionDelete, Value: ss("a", "b", "c")},
		"colours": {Action: types.AttributeActionDelete, Value: ss("blue")},
		"absent":  {Action: types.AttributeActionDelete, Value: ss("x")},
	}, ""); err != nil {
		t.Fatalf("UpdateItem DELETE: %v", err)
	}
	get, _ = h.client.GetItem(ctx, &sdk.GetItemInput{TableName: aws.String("orders"), Key: orderKey("c", "1")})
	if get.Item["tags"] != nil || get.Item["colours"] == nil || get.Item["absent"] != nil {
		t.Fatalf("after DELETE = %v", get.Item)
	}

	// An update of a missing item creates it.
	created, err := h.client.UpdateItem(ctx, &sdk.UpdateItemInput{
		TableName: aws.String("orders"), Key: orderKey("c", "2"), ReturnValues: types.ReturnValueAllNew,
		AttributeUpdates: map[string]types.AttributeValueUpdate{"n": {Action: types.AttributeActionAdd, Value: num("5")}},
	})
	if err != nil || getN(t, created.Attributes, "n") != "5" || getS(t, created.Attributes, "order") != "2" {
		t.Fatalf("upsert = %v, %v", created, err)
	}

	errorCases := []struct {
		name    string
		updates map[string]types.AttributeValueUpdate
		msg     string
	}{
		{"ADD to another type", map[string]types.AttributeValueUpdate{"status": {Action: types.AttributeActionAdd, Value: num("1")}},
			"Type mismatch for attribute to update"},
		{"DELETE from another type", map[string]types.AttributeValueUpdate{"colours": {Action: types.AttributeActionDelete, Value: &types.AttributeValueMemberNS{Value: []string{"1"}}}},
			"Type mismatch for attribute to update"},
		{"ADD a string", map[string]types.AttributeValueUpdate{"x": {Action: types.AttributeActionAdd, Value: str("s")}},
			"ADD action is not supported for the type S"},
		{"DELETE a number", map[string]types.AttributeValueUpdate{"x": {Action: types.AttributeActionDelete, Value: num("1")}},
			"DELETE action with value is not supported for the type N"},
		{"PUT without a value", map[string]types.AttributeValueUpdate{"x": {Action: types.AttributeActionPut}},
			"Only DELETE action is allowed when no attribute value is specified"},
		{"a key attribute", map[string]types.AttributeValueUpdate{"order": {Value: str("3")}},
			"Cannot update attribute order. This attribute is part of the key"},
	}
	for _, tt := range errorCases {
		t.Run(tt.name, func(t *testing.T) {
			_, err := update(tt.updates, "")
			wantAPIError(t, err, "ValidationException", tt.msg)
		})
	}
}

func TestSDKLegacyReads(t *testing.T) {
	h := start(t)
	h.createOrders(t)
	ctx := t.Context()
	for _, o := range [][4]string{
		{"c", "a1", "5", "open"}, {"c", "a2", "15", "paid"}, {"c", "b1", "25", "open"}, {"d", "a1", "35", "open"},
	} {
		h.put(t, "orders", order(o[0], o[1], o[2], o[3]))
	}
	orders := aws.String("orders")

	get, err := h.client.GetItem(ctx, &sdk.GetItemInput{
		TableName: orders, Key: orderKey("c", "a1"), AttributesToGet: []string{"total", "nope"},
	})
	if err != nil || len(get.Item) != 1 || getN(t, get.Item, "total") != "5" {
		t.Fatalf("GetItem AttributesToGet = %v, %v", get.Item, err)
	}
	batch, err := h.client.BatchGetItem(ctx, &sdk.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
		"orders": {Keys: []map[string]types.AttributeValue{orderKey("c", "a1"), orderKey("d", "a1")}, AttributesToGet: []string{"status"}},
	}})
	if err != nil || len(batch.Responses["orders"]) != 2 || len(batch.Responses["orders"][0]) != 1 {
		t.Fatalf("BatchGetItem AttributesToGet = %v, %v", batch.Responses, err)
	}

	ids := func(items []map[string]types.AttributeValue) string {
		var out []string
		for _, it := range items {
			out = append(out, getS(t, it, "order"))
		}
		return fmt.Sprint(out)
	}
	q, err := h.client.Query(ctx, &sdk.QueryInput{
		TableName: orders,
		KeyConditions: map[string]types.Condition{
			"customer": cond("EQ", str("c")), "order": cond("BEGINS_WITH", str("a")),
		},
		ScanIndexForward: aws.Bool(false),
	})
	if err != nil || ids(q.Items) != "[a2 a1]" {
		t.Fatalf("Query KeyConditions = %v, %v", q.Items, err)
	}
	q, err = h.client.Query(ctx, &sdk.QueryInput{
		TableName:           orders,
		KeyConditions:       map[string]types.Condition{"customer": cond("EQ", str("c"))},
		QueryFilter:         map[string]types.Condition{"status": cond("EQ", str("paid")), "total": cond("GT", num("20"))},
		ConditionalOperator: types.ConditionalOperatorOr,
		AttributesToGet:     []string{"order", "total"},
	})
	if err != nil || ids(q.Items) != "[a2 b1]" || len(q.Items[0]) != 2 || q.ScannedCount != 3 {
		t.Fatalf("Query QueryFilter OR = %v, %v", q.Items, err)
	}
	q, err = h.client.Query(ctx, &sdk.QueryInput{
		TableName: orders, IndexName: aws.String("by-status"),
		KeyConditions: map[string]types.Condition{"status": cond("EQ", str("open")), "total": cond("BETWEEN", num("5"), num("25"))},
	})
	if err != nil || ids(q.Items) != "[a1 b1]" {
		t.Fatalf("Query on an index = %v, %v", q.Items, err)
	}

	scan, err := h.client.Scan(ctx, &sdk.ScanInput{
		TableName:  orders,
		ScanFilter: map[string]types.Condition{"status": cond("EQ", str("open")), "total": cond("LT", num("30"))},
		Select:     types.SelectCount,
	})
	if err != nil || scan.Count != 2 || scan.ScannedCount != 4 || scan.Items != nil {
		t.Fatalf("Scan ScanFilter = %d of %d, %v", scan.Count, scan.ScannedCount, err)
	}
	scan, err = h.client.Scan(ctx, &sdk.ScanInput{
		TableName: orders, ScanFilter: map[string]types.Condition{"customer": cond("IN", str("d"), str("x"))},
		AttributesToGet: []string{"customer"},
	})
	if err != nil || len(scan.Items) != 1 || len(scan.Items[0]) != 1 {
		t.Fatalf("Scan IN = %v, %v", scan.Items, err)
	}

	errorCases := []struct {
		name string
		call func() error
		msg  string
	}{
		{"NE on a key", func() error {
			_, err := h.client.Query(ctx, &sdk.QueryInput{TableName: orders, KeyConditions: map[string]types.Condition{
				"customer": cond("EQ", str("c")), "order": cond("NE", str("a1")),
			}})
			return err
		}, "Attempted conditional constraint is not an indexable operation"},
		{"no partition key", func() error {
			_, err := h.client.Query(ctx, &sdk.QueryInput{TableName: orders, KeyConditions: map[string]types.Condition{
				"order": cond("EQ", str("a1")),
			}})
			return err
		}, "Query condition missed key schema element: customer"},
		{"key type", func() error {
			_, err := h.client.Query(ctx, &sdk.QueryInput{TableName: orders, KeyConditions: map[string]types.Condition{
				"customer": cond("EQ", num("1")),
			}})
			return err
		}, "Condition parameter type does not match schema type"},
		{"QueryFilter on a key", func() error {
			_, err := h.client.Query(ctx, &sdk.QueryInput{
				TableName: orders, KeyConditions: map[string]types.Condition{"customer": cond("EQ", str("c"))},
				QueryFilter: map[string]types.Condition{"order": cond("EQ", str("a1"))},
			})
			return err
		}, "QueryFilter can only contain non-primary key attributes: Primary key attribute: order"},
		{"AttributesToGet with COUNT", func() error {
			_, err := h.client.Scan(ctx, &sdk.ScanInput{TableName: orders, AttributesToGet: []string{"x"}, Select: types.SelectCount})
			return err
		}, "Cannot specify the AttributesToGet when choosing to get only the Count"},
		{"duplicate AttributesToGet", func() error {
			_, err := h.client.GetItem(ctx, &sdk.GetItemInput{TableName: orders, Key: orderKey("c", "a1"), AttributesToGet: []string{"x", "x"}})
			return err
		}, "Duplicate value in attribute name: x"},
		{"AttributesToGet and ProjectionExpression", func() error {
			_, err := h.client.GetItem(ctx, &sdk.GetItemInput{
				TableName: orders, Key: orderKey("c", "a1"), AttributesToGet: []string{"x"}, ProjectionExpression: aws.String("y"),
			})
			return err
		}, "Can not use both expression and non-expression parameters in the same request: " +
			"Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression}"},
		{"ScanFilter and FilterExpression", func() error {
			_, err := h.client.Scan(ctx, &sdk.ScanInput{
				TableName: orders, ScanFilter: map[string]types.Condition{"x": cond("NULL")},
				ConditionalOperator: types.ConditionalOperatorAnd, FilterExpression: aws.String("attribute_exists(y)"),
			})
			return err
		}, "Non-expression parameters: {ScanFilter, ConditionalOperator} Expression parameters: {FilterExpression}"},
	}
	for _, tt := range errorCases {
		t.Run(tt.name, func(t *testing.T) {
			wantAPIError(t, tt.call(), "ValidationException", tt.msg)
		})
	}
}

func TestSDKLegacyValidation(t *testing.T) {
	h := start(t)
	h.createOrders(t)
	ctx := t.Context()
	put := func(in *sdk.PutItemInput) error {
		in.TableName = aws.String("orders")
		in.Item = order("c", "1", "10", "open")
		_, err := h.client.PutItem(ctx, in)
		return err
	}
	tests := []struct {
		name string
		in   *sdk.PutItemInput
		msg  string
	}{
		{"with ConditionExpression", &sdk.PutItemInput{
			Expected: map[string]types.ExpectedAttributeValue{"x": *exists(false)}, ConditionExpression: aws.String("attribute_not_exists(y)"),
		}, "Can not use both expression and non-expression parameters in the same request: " +
			"Non-expression parameters: {Expected} Expression parameters: {ConditionExpression}"},
		{"names without expressions", &sdk.PutItemInput{
			Expected: map[string]types.ExpectedAttributeValue{"x": *exists(false)}, ExpressionAttributeNames: map[string]string{"#x": "x"},
		}, "ExpressionAttributeNames can only be specified when using expressions"},
		{"no arguments", &sdk.PutItemInput{Expected: map[string]types.ExpectedAttributeValue{"x": expect("EQ")}},
			"Invalid number of argument(s) for the EQ ComparisonOperator"},
		{"arguments to NULL", &sdk.PutItemInput{Expected: map[string]types.ExpectedAttributeValue{"x": expect("NULL", str("a"))}},
			"Invalid number of argument(s) for the NULL ComparisonOperator"},
		{"one bound", &sdk.PutItemInput{Expected: map[string]types.ExpectedAttributeValue{"x": expect("BETWEEN", num("1"))}},
			"Invalid number of argument(s) for the BETWEEN ComparisonOperator"},
		{"set to LT", &sdk.PutItemInput{Expected: map[string]types.ExpectedAttributeValue{"x": expect("LT", ss("a"))}},
			"ComparisonOperator LT is not valid for SS AttributeValue type"},
		{"number to BEGINS_WITH", &sdk.PutItemInput{Expected: map[string]types.ExpectedAttributeValue{"x": expect("BEGINS_WITH", num("1"))}},
			"ComparisonOperator BEGINS_WITH is not valid for N AttributeValue type"},
		{"mixed BETWEEN", &sdk.PutItemInput{Expected: map[string]types.ExpectedAttributeValue{"x": expect("BETWEEN", num("1"), str("2"))}},
			"AttributeValues inside AttributeValueList must be of same type"},
		{"reversed BETWEEN", &sdk.PutItemInput{Expected: map[string]types.ExpectedAttributeValue{"x": expect("BETWEEN", num("2"), num("1"))}},
			"lower bound is greater than the upper bound"},
		{"unknown operator", &sdk.PutItemInput{Expected: map[string]types.ExpectedAttributeValue{"x": expect("LIKE", str("a"))}},
			"Value 'LIKE' at 'expected.x.member.comparisonOperator' failed to satisfy constraint"},
		{"Exists without Value", &sdk.PutItemInput{Expected: map[string]types.ExpectedAttributeValue{"x": *exists(true)}},
			"Value must be provided when Exists is true for Attribute: x"},
		{"Value with Exists false", &sdk.PutItemInput{Expected: map[string]types.ExpectedAttributeValue{"x": {Value: str("a"), Exists: aws.Bool(false)}}},
			"Value cannot be used when Exists is false for Attribute: x"},
		{"Value with an operator", &sdk.PutItemInput{Expected: map[string]types.ExpectedAttributeValue{"x": {Value: str("a"), ComparisonOperator: "EQ"}}},
			"Value and ComparisonOperator cannot be used together for Attribute: x"},
		{"ConditionalOperator alone", &sdk.PutItemInput{ConditionalOperator: types.ConditionalOperatorOr},
			"ConditionalOperator can only be used when Filter or Expected conditions are present"},
		{"unknown ConditionalOperator", &sdk.PutItemInput{
			Expected: map[string]types.ExpectedAttributeValue{"x": *exists(false)}, ConditionalOperator: "XOR",
		}, "Value 'XOR' at 'conditionalOperator' failed to satisfy constraint"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wantAPIError(t, put(tt.in), "ValidationException", tt.msg)
		})
	}

	_, err := h.client.UpdateItem(ctx, &sdk.UpdateItemInput{
		TableName: aws.String("orders"), Key: orderKey("c", "1"), UpdateExpression: aws.String("SET a = :a"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":a": str("a")},
		AttributeUpdates:          map[string]types.AttributeValueUpdate{"b": {Value: str("b")}},
		Expected:                  map[string]types.ExpectedAttributeValue{"b": *exists(false)},
	})
	wantAPIError(t, err, "ValidationException", "Non-expression parameters: {AttributeUpdates, Expected} "+
		"Expression parameters: {UpdateExpression}")
}
