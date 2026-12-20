package stratustest_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	kinesistypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/stratus-emulator/stratus/stratustest"
)

const capacityManifest = `
dynamodb:
  tables:
    - name: on-demand
      partitionKey: {name: id}
kinesis:
  streams:
    - name: clicks
`

func createProvisionedTable(t *testing.T, client *dynamodb.Client, name string) {
	t.Helper()
	if _, err := client.CreateTable(t.Context(), &dynamodb.CreateTableInput{
		TableName:             aws.String(name),
		AttributeDefinitions:  []ddbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		KeySchema:             []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
		ProvisionedThroughput: &ddbtypes.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1)},
	}); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
}

// With capacity enforced, a provisioned table and a provisioned stream
// throttle; a table on demand does not.
func TestCapacityEnforcement(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(capacityManifest), stratustest.WithCapacityEnforcement())
	ctx := t.Context()
	tables := dynamodb.New(dynamodb.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials(), RetryMaxAttempts: 1})
	createProvisionedTable(t, tables, "provisioned")

	// A table has one second's worth of capacity when it is created, and
	// whatever the wall clock has added since: a hundred writes outrun one
	// unit a second.
	var err error
	for range 100 {
		if _, err = tables.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("provisioned"), Item: orderItem("1")}); err != nil {
			break
		}
	}
	var throttled *ddbtypes.ProvisionedThroughputExceededException
	if !errors.As(err, &throttled) {
		t.Fatalf("100 writes at 1 unit a second: %v, want ProvisionedThroughputExceededException", err)
	}
	if len(throttled.ThrottlingReasons) != 1 || aws.ToString(throttled.ThrottlingReasons[0].Reason) != "TableWriteProvisionedThroughputExceeded" {
		t.Errorf("reasons = %+v", throttled.ThrottlingReasons)
	}
	for i := range 100 {
		if _, err := tables.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("on-demand"), Item: orderItem("1")}); err != nil {
			t.Fatalf("write %d to the table on demand: %v", i, err)
		}
	}

	streams := kinesis.New(kinesis.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials(), RetryMaxAttempts: 1})
	records := make([]kinesistypes.PutRecordsRequestEntry, 4)
	for i := range records {
		records[i] = kinesistypes.PutRecordsRequestEntry{PartitionKey: aws.String("k"), Data: make([]byte, 400<<10)}
	}
	out, err := streams.PutRecords(ctx, &kinesis.PutRecordsInput{StreamName: aws.String("clicks"), Records: records})
	if err != nil {
		t.Fatalf("PutRecords: %v", err)
	}
	if failed := aws.ToInt32(out.FailedRecordCount); failed < 1 || failed > 2 ||
		aws.ToString(out.Records[3].ErrorCode) != "ProvisionedThroughputExceededException" {
		t.Fatalf("1.6 MiB into a shard: %d records failed, the last with %q; want it throttled",
			failed, aws.ToString(out.Records[3].ErrorCode))
	}

	if status, body := get(t, srv.Client(), srv.URL+"/_stratus/ready"); status != http.StatusOK || !strings.Contains(body, `"capacity":"enforce"`) {
		t.Errorf("GET /_stratus/ready = %d %s, want it to say that capacity is enforced", status, body)
	}
}

// Without the option, the same table is never throttled.
func TestCapacityIsNotEnforcedByDefault(t *testing.T) {
	srv := stratustest.Start(t)
	tables := dynamodb.New(dynamodb.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials(), RetryMaxAttempts: 1})
	createProvisionedTable(t, tables, "provisioned")
	for i := range 100 {
		if _, err := tables.PutItem(t.Context(), &dynamodb.PutItemInput{TableName: aws.String("provisioned"), Item: orderItem("1")}); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if _, body := get(t, srv.Client(), srv.URL+"/_stratus/ready"); strings.Contains(body, "capacity") {
		t.Errorf("GET /_stratus/ready = %s, want no word of capacity", body)
	}
}

// DynamoDB Streams is a service of its own to a fault.
func TestFaultOnDynamoDBStreams(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(capacityManifest))
	ctx := t.Context()
	streams := dynamodbstreams.New(dynamodbstreams.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials(), RetryMaxAttempts: 1})
	tables := dynamodb.New(dynamodb.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials(), RetryMaxAttempts: 1})

	srv.InjectFault(stratustest.Fault{Service: "dynamodbstreams", Kind: stratustest.FaultThrottling, Count: 1})
	if _, err := tables.ListTables(ctx, &dynamodb.ListTablesInput{}); err != nil {
		t.Fatalf("DynamoDB itself: %v", err)
	}
	_, err := streams.ListStreams(ctx, &dynamodbstreams.ListStreamsInput{})
	wantFault(t, "ListStreams", err, "ThrottlingException", http.StatusBadRequest)
	if _, err := streams.ListStreams(ctx, &dynamodbstreams.ListStreamsInput{}); err != nil {
		t.Fatalf("ListStreams after the fault: %v", err)
	}
}
