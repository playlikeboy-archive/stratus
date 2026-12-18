package dynamodb

import (
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestSDKUpdateTableCreatesAndDeletesGlobalIndexes(t *testing.T) {
	h := start(t)
	ctx := t.Context()
	h.createOrders(t)
	h.put(t, "orders", order("c1", "1", "10", "new"))
	h.put(t, "orders", order("c2", "2", "20", "paid"))
	odd := order("c3", "3", "", "")
	odd["region"] = num("7") // the new index's key is a string: this item stays out of it
	h.put(t, "orders", odd)
	eu := order("c4", "4", "", "")
	eu["region"] = str("eu")
	h.put(t, "orders", eu)

	create := &sdk.UpdateTableInput{
		TableName: aws.String("orders"),
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("region"), AttributeType: types.ScalarAttributeTypeS},
		},
		GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{{Create: &types.CreateGlobalSecondaryIndexAction{
			IndexName:  aws.String("by-region"),
			KeySchema:  []types.KeySchemaElement{{AttributeName: aws.String("region"), KeyType: types.KeyTypeHash}},
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
		}}},
	}
	out, err := h.client.UpdateTable(ctx, create)
	if err != nil {
		t.Fatalf("UpdateTable creating an index: %v", err)
	}
	if n := len(out.TableDescription.GlobalSecondaryIndexes); n != 2 {
		t.Fatalf("%d global indexes after the creation, want 2", n)
	}
	query, err := h.client.Query(ctx, &sdk.QueryInput{
		TableName: aws.String("orders"), IndexName: aws.String("by-region"),
		KeyConditionExpression:    aws.String("#r = :r"),
		ExpressionAttributeNames:  map[string]string{"#r": "region"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":r": str("eu")},
	})
	if err != nil || query.Count != 1 || getS(t, query.Items[0], "customer") != "c4" {
		t.Fatalf("Query on the new index = %+v, %v; want the backfilled item c4", query, err)
	}
	desc, _ := h.client.DescribeTable(ctx, &sdk.DescribeTableInput{TableName: aws.String("orders")})
	for _, g := range desc.Table.GlobalSecondaryIndexes {
		if aws.ToString(g.IndexName) == "by-region" &&
			(g.IndexStatus != types.IndexStatusActive || aws.ToInt64(g.ItemCount) != 1) {
			t.Errorf("by-region = %s with %d items, want ACTIVE with 1", g.IndexStatus, aws.ToInt64(g.ItemCount))
		}
	}
	// From now on the index key's type is enforced.
	bad := order("c5", "5", "", "")
	bad["region"] = num("1")
	_, err = h.client.PutItem(ctx, &sdk.PutItemInput{TableName: aws.String("orders"), Item: bad})
	wantAPIError(t, err, "ValidationException", "Type mismatch for Index Key region")

	_, err = h.client.UpdateTable(ctx, create)
	wantAPIError(t, err, "ValidationException", "already exists")

	two := &sdk.UpdateTableInput{TableName: aws.String("orders"), GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{
		{Delete: &types.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("by-region")}},
		{Delete: &types.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("by-status")}},
	}}
	_, err = h.client.UpdateTable(ctx, two)
	var limit *types.LimitExceededException
	if !errors.As(err, &limit) {
		t.Errorf("deleting two indexes at once: %v, want LimitExceededException", err)
	}

	undefined := *create
	undefined.AttributeDefinitions = nil
	undefined.GlobalSecondaryIndexUpdates = []types.GlobalSecondaryIndexUpdate{{Create: &types.CreateGlobalSecondaryIndexAction{
		IndexName:  aws.String("by-zone"),
		KeySchema:  []types.KeySchemaElement{{AttributeName: aws.String("zone"), KeyType: types.KeyTypeHash}},
		Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
	}}}
	_, err = h.client.UpdateTable(ctx, &undefined)
	wantAPIError(t, err, "ValidationException", "not defined in AttributeDefinitions")

	_, err = h.client.UpdateTable(ctx, &sdk.UpdateTableInput{TableName: aws.String("orders"),
		GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{
			{Delete: &types.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("by-region")}},
		}})
	if err != nil {
		t.Fatalf("deleting the index: %v", err)
	}
	_, err = h.client.Query(ctx, &sdk.QueryInput{
		TableName: aws.String("orders"), IndexName: aws.String("by-region"),
		KeyConditionExpression:    aws.String("#r = :r"),
		ExpressionAttributeNames:  map[string]string{"#r": "region"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":r": str("eu")},
	})
	wantAPIError(t, err, "ValidationException", "index")
	// With the index gone, its key may hold any type again.
	h.put(t, "orders", bad)

	_, err = h.client.UpdateTable(ctx, &sdk.UpdateTableInput{TableName: aws.String("orders"),
		GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{
			{Delete: &types.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("by-region")}},
		}})
	var notFound *types.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		t.Errorf("deleting a missing index: %v, want ResourceNotFoundException", err)
	}
	_, err = h.client.UpdateTable(ctx, &sdk.UpdateTableInput{TableName: aws.String("nope"),
		DeletionProtectionEnabled: aws.Bool(true)})
	if !errors.As(err, &notFound) {
		t.Errorf("updating a missing table: %v, want ResourceNotFoundException", err)
	}
	_, err = h.client.UpdateTable(ctx, &sdk.UpdateTableInput{TableName: aws.String("orders")})
	wantAPIError(t, err, "ValidationException", "At least one of")
}

func TestSDKUpdateTableBillingAndThroughput(t *testing.T) {
	h := start(t)
	ctx := t.Context()
	h.createOrders(t) // PAY_PER_REQUEST, with the global index by-status
	update := func(in *sdk.UpdateTableInput) (*types.TableDescription, error) {
		in.TableName = aws.String("orders")
		out, err := h.client.UpdateTable(ctx, in)
		if err != nil {
			return nil, err
		}
		return out.TableDescription, nil
	}
	pt := func(r, w int64) *types.ProvisionedThroughput {
		return &types.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(r), WriteCapacityUnits: aws.Int64(w)}
	}

	_, err := update(&sdk.UpdateTableInput{ProvisionedThroughput: pt(5, 5)})
	wantAPIError(t, err, "ValidationException", "PAY_PER_REQUEST")
	_, err = update(&sdk.UpdateTableInput{BillingMode: types.BillingModeProvisioned})
	wantAPIError(t, err, "ValidationException", "ProvisionedThroughput must be specified")
	_, err = update(&sdk.UpdateTableInput{BillingMode: types.BillingModeProvisioned, ProvisionedThroughput: pt(5, 5)})
	wantAPIError(t, err, "ValidationException", "ProvisionedThroughput must be specified for index: by-status")

	d, err := update(&sdk.UpdateTableInput{
		BillingMode: types.BillingModeProvisioned, ProvisionedThroughput: pt(5, 5),
		GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{{Update: &types.UpdateGlobalSecondaryIndexAction{
			IndexName: aws.String("by-status"), ProvisionedThroughput: pt(2, 3),
		}}},
	})
	if err != nil {
		t.Fatalf("switching to PROVISIONED: %v", err)
	}
	if d.BillingModeSummary.BillingMode != types.BillingModeProvisioned ||
		aws.ToInt64(d.ProvisionedThroughput.ReadCapacityUnits) != 5 ||
		aws.ToInt64(d.GlobalSecondaryIndexes[0].ProvisionedThroughput.WriteCapacityUnits) != 3 {
		t.Errorf("after switching: billing %+v, table %+v, index %+v", d.BillingModeSummary, d.ProvisionedThroughput,
			d.GlobalSecondaryIndexes[0].ProvisionedThroughput)
	}

	_, err = update(&sdk.UpdateTableInput{ProvisionedThroughput: pt(5, 5)})
	wantAPIError(t, err, "ValidationException", "will not change")

	h.clock.Advance(time.Minute)
	d, err = update(&sdk.UpdateTableInput{ProvisionedThroughput: pt(2, 5)})
	if err != nil {
		t.Fatal(err)
	}
	if p := d.ProvisionedThroughput; aws.ToInt64(p.NumberOfDecreasesToday) != 1 || p.LastDecreaseDateTime == nil ||
		!p.LastDecreaseDateTime.Equal(testStart.Add(time.Minute)) || p.LastIncreaseDateTime == nil {
		t.Errorf("after a decrease: %+v", p)
	}

	h.clock.Advance(time.Minute)
	d, err = update(&sdk.UpdateTableInput{BillingMode: types.BillingModePayPerRequest})
	if err != nil {
		t.Fatalf("switching back: %v", err)
	}
	if d.BillingModeSummary.BillingMode != types.BillingModePayPerRequest ||
		!d.BillingModeSummary.LastUpdateToPayPerRequestDateTime.Equal(testStart.Add(2*time.Minute)) ||
		aws.ToInt64(d.ProvisionedThroughput.ReadCapacityUnits) != 0 {
		t.Errorf("after switching back: %+v, %+v", d.BillingModeSummary, d.ProvisionedThroughput)
	}
	_, err = update(&sdk.UpdateTableInput{GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{
		{Update: &types.UpdateGlobalSecondaryIndexAction{IndexName: aws.String("by-status"), ProvisionedThroughput: pt(1, 1)}},
	}})
	wantAPIError(t, err, "ValidationException", "PAY_PER_REQUEST")
	_, err = update(&sdk.UpdateTableInput{BillingMode: "FREE"})
	wantAPIError(t, err, "ValidationException", "billingMode")
	_, err = update(&sdk.UpdateTableInput{ReplicaUpdates: []types.ReplicationGroupUpdate{{}}})
	wantAPIError(t, err, "ValidationException", "global tables")
	if _, err = update(&sdk.UpdateTableInput{TableClass: types.TableClassStandard}); err != nil {
		t.Errorf("a table class, accepted without effect: %v", err)
	}
}

func TestSDKDeletionProtection(t *testing.T) {
	h := start(t)
	ctx := t.Context()
	out, err := h.client.CreateTable(ctx, &sdk.CreateTableInput{
		TableName:                 aws.String("keep"),
		BillingMode:               types.BillingModePayPerRequest,
		AttributeDefinitions:      []types.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS}},
		KeySchema:                 []types.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash}},
		DeletionProtectionEnabled: aws.Bool(true),
	})
	if err != nil || !aws.ToBool(out.TableDescription.DeletionProtectionEnabled) {
		t.Fatalf("CreateTable with deletion protection: %+v, %v", out, err)
	}
	_, err = h.client.DeleteTable(ctx, &sdk.DeleteTableInput{TableName: aws.String("keep")})
	wantAPIError(t, err, "ValidationException", "protected against deletion")

	upd, err := h.client.UpdateTable(ctx, &sdk.UpdateTableInput{TableName: aws.String("keep"),
		DeletionProtectionEnabled: aws.Bool(false)})
	if err != nil || aws.ToBool(upd.TableDescription.DeletionProtectionEnabled) {
		t.Fatalf("disabling deletion protection: %+v, %v", upd, err)
	}
	if _, err := h.client.DeleteTable(ctx, &sdk.DeleteTableInput{TableName: aws.String("keep")}); err != nil {
		t.Errorf("DeleteTable once unprotected: %v", err)
	}
}

func TestSDKTags(t *testing.T) {
	h := start(t)
	ctx := t.Context()
	out, err := h.client.CreateTable(ctx, &sdk.CreateTableInput{
		TableName:            aws.String("tagged"),
		BillingMode:          types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS}},
		KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash}},
		Tags:                 []types.Tag{{Key: aws.String("team"), Value: aws.String("core")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	arn := out.TableDescription.TableArn
	list := func() map[string]string {
		t.Helper()
		got, err := h.client.ListTagsOfResource(ctx, &sdk.ListTagsOfResourceInput{ResourceArn: arn})
		if err != nil {
			t.Fatalf("ListTagsOfResource: %v", err)
		}
		m := map[string]string{}
		for _, tag := range got.Tags {
			m[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
		}
		return m
	}
	if got := list(); len(got) != 1 || got["team"] != "core" {
		t.Fatalf("tags from CreateTable = %v", got)
	}
	if _, err := h.client.TagResource(ctx, &sdk.TagResourceInput{ResourceArn: arn, Tags: []types.Tag{
		{Key: aws.String("team"), Value: aws.String("data")}, {Key: aws.String("env"), Value: aws.String("dev")},
	}}); err != nil {
		t.Fatalf("TagResource: %v", err)
	}
	if got := list(); len(got) != 2 || got["team"] != "data" || got["env"] != "dev" {
		t.Fatalf("tags after TagResource = %v", got)
	}
	if _, err := h.client.UntagResource(ctx, &sdk.UntagResourceInput{ResourceArn: arn, TagKeys: []string{"team", "absent"}}); err != nil {
		t.Fatalf("UntagResource: %v", err)
	}
	if got := list(); len(got) != 1 || got["env"] != "dev" {
		t.Fatalf("tags after UntagResource = %v", got)
	}

	_, err = h.client.TagResource(ctx, &sdk.TagResourceInput{ResourceArn: arn, Tags: []types.Tag{
		{Key: aws.String("aws:owner"), Value: aws.String("x")},
	}})
	wantAPIError(t, err, "ValidationException", "aws:")
	_, err = h.client.ListTagsOfResource(ctx, &sdk.ListTagsOfResourceInput{
		ResourceArn: aws.String("arn:aws:dynamodb:eu-central-1:000000000000:table/nope"),
	})
	var notFound *types.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		t.Errorf("tags of a missing table: %v, want ResourceNotFoundException", err)
	}
	_, err = h.client.ListTagsOfResource(ctx, &sdk.ListTagsOfResourceInput{ResourceArn: aws.String("tagged")})
	wantAPIError(t, err, "ValidationException", "Invalid TableArn")
}

func TestSDKUpdateTableChangesOneThingAtATime(t *testing.T) {
	h := start(t)
	h.createOrders(t)
	_, err := h.client.UpdateTable(t.Context(), &sdk.UpdateTableInput{
		TableName:           aws.String("orders"),
		StreamSpecification: &types.StreamSpecification{StreamEnabled: aws.Bool(true), StreamViewType: types.StreamViewTypeKeysOnly},
		GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{
			{Delete: &types.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("by-status")}},
		},
	})
	wantAPIError(t, err, "ValidationException", "only one of")
	out, err := h.client.UpdateTable(t.Context(), &sdk.UpdateTableInput{
		TableName:                 aws.String("orders"),
		StreamSpecification:       &types.StreamSpecification{StreamEnabled: aws.Bool(true), StreamViewType: types.StreamViewTypeKeysOnly},
		DeletionProtectionEnabled: aws.Bool(true),
	})
	if err != nil || !aws.ToBool(out.TableDescription.DeletionProtectionEnabled) || out.TableDescription.StreamSpecification == nil {
		t.Fatalf("a stream with deletion protection: %+v, %v", out, err)
	}
}
