package stratustest_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	streamtypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"

	"github.com/stratus-emulator/stratus/stratustest"
)

const streamManifest = `
dynamodb:
  tables:
    - name: orders
      partitionKey: {name: id}
      stream: NEW_AND_OLD_IMAGES
`

// A table declared with a stream records its writes, which a DynamoDB
// Streams client reads as AWS's KCL adapter or a Lambda poller would.
func TestTableStreamFromTheManifest(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(streamManifest))
	ctx := t.Context()
	db := dynamodb.New(dynamodb.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	streams := dynamodbstreams.New(dynamodbstreams.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})

	desc, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("orders")})
	if err != nil {
		t.Fatal(err)
	}
	arn := desc.Table.LatestStreamArn
	if arn == nil || desc.Table.StreamSpecification == nil ||
		desc.Table.StreamSpecification.StreamViewType != types.StreamViewTypeNewAndOldImages {
		t.Fatalf("DescribeTable: stream %+v, ARN %v", desc.Table.StreamSpecification, arn)
	}
	for _, v := range []string{"1", "2"} {
		if _, err := db.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberS{Value: "o-1"}, "v": &types.AttributeValueMemberN{Value: v},
		}}); err != nil {
			t.Fatal(err)
		}
	}

	list, err := streams.ListStreams(ctx, &dynamodbstreams.ListStreamsInput{TableName: aws.String("orders")})
	if err != nil || len(list.Streams) != 1 || aws.ToString(list.Streams[0].StreamArn) != aws.ToString(arn) {
		t.Fatalf("ListStreams = %+v, %v", list, err)
	}
	sd, err := streams.DescribeStream(ctx, &dynamodbstreams.DescribeStreamInput{StreamArn: arn})
	if err != nil {
		t.Fatal(err)
	}
	it, err := streams.GetShardIterator(ctx, &dynamodbstreams.GetShardIteratorInput{
		StreamArn: arn, ShardId: sd.StreamDescription.Shards[0].ShardId,
		ShardIteratorType: streamtypes.ShardIteratorTypeTrimHorizon,
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err := streams.GetRecords(ctx, &dynamodbstreams.GetRecordsInput{ShardIterator: it.ShardIterator})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Records) != 2 || out.Records[0].EventName != streamtypes.OperationTypeInsert ||
		out.Records[1].EventName != streamtypes.OperationTypeModify || out.NextShardIterator == nil {
		t.Fatalf("GetRecords = %+v", out)
	}
	if old := out.Records[1].Dynamodb.OldImage["v"].(*streamtypes.AttributeValueMemberN).Value; old != "1" {
		t.Errorf("old image of the MODIFY has v = %s, want 1", old)
	}

	// A reset starts the stream over, empty.
	srv.Reset()
	list, err = streams.ListStreams(ctx, &dynamodbstreams.ListStreamsInput{})
	if err != nil || len(list.Streams) != 1 {
		t.Fatalf("ListStreams after a reset = %+v, %v", list, err)
	}
	sd, err = streams.DescribeStream(ctx, &dynamodbstreams.DescribeStreamInput{StreamArn: list.Streams[0].StreamArn})
	if err != nil {
		t.Fatal(err)
	}
	it, err = streams.GetShardIterator(ctx, &dynamodbstreams.GetShardIteratorInput{
		StreamArn: list.Streams[0].StreamArn, ShardId: sd.StreamDescription.Shards[0].ShardId,
		ShardIteratorType: streamtypes.ShardIteratorTypeTrimHorizon,
	})
	if err != nil {
		t.Fatal(err)
	}
	if out, err = streams.GetRecords(ctx, &dynamodbstreams.GetRecordsInput{ShardIterator: it.ShardIterator}); err != nil || len(out.Records) != 0 {
		t.Fatalf("GetRecords after a reset = %+v, %v", out, err)
	}
}

func TestUpdateTableAndTagsEndToEnd(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(streamManifest))
	ctx := t.Context()
	db := dynamodb.New(dynamodb.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	out, err := db.UpdateTable(ctx, &dynamodb.UpdateTableInput{
		TableName: aws.String("orders"),
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("status"), AttributeType: types.ScalarAttributeTypeS},
		},
		GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{{Create: &types.CreateGlobalSecondaryIndexAction{
			IndexName:  aws.String("by-status"),
			KeySchema:  []types.KeySchemaElement{{AttributeName: aws.String("status"), KeyType: types.KeyTypeHash}},
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
		}}},
		DeletionProtectionEnabled: aws.Bool(true),
	})
	if err != nil {
		t.Fatalf("UpdateTable: %v", err)
	}
	d := out.TableDescription
	if d.StreamSpecification == nil || len(d.GlobalSecondaryIndexes) != 1 || !aws.ToBool(d.DeletionProtectionEnabled) {
		t.Errorf("UpdateTable description: stream %+v, %d indexes, protection %v", d.StreamSpecification,
			len(d.GlobalSecondaryIndexes), aws.ToBool(d.DeletionProtectionEnabled))
	}
	if _, err := db.TagResource(ctx, &dynamodb.TagResourceInput{ResourceArn: d.TableArn,
		Tags: []types.Tag{{Key: aws.String("env"), Value: aws.String("test")}}}); err != nil {
		t.Fatal(err)
	}
	tags, err := db.ListTagsOfResource(ctx, &dynamodb.ListTagsOfResourceInput{ResourceArn: d.TableArn})
	if err != nil || len(tags.Tags) != 1 || aws.ToString(tags.Tags[0].Value) != "test" {
		t.Fatalf("ListTagsOfResource = %+v, %v", tags, err)
	}
	if _, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("orders")}); err == nil {
		t.Error("DeleteTable of a protected table succeeded")
	}
}
