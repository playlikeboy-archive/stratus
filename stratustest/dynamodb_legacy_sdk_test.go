package stratustest_test

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/stratus-emulator/stratus/stratustest"
)

const leaseManifest = `
dynamodb:
  tables:
    - name: consumer-leases
      partitionKey: {name: leaseKey}
`

// TestKCLLeaseTable keeps a lease table the way the Kinesis Client Library
// does, with the legacy Expected and AttributeUpdates parameters.
func TestKCLLeaseTable(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(leaseManifest))
	ctx := t.Context()
	client := dynamodb.New(dynamodb.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	table := aws.String("consumer-leases")
	key := map[string]types.AttributeValue{"leaseKey": &types.AttributeValueMemberS{Value: "shardId-000000000000"}}

	create := &dynamodb.PutItemInput{
		TableName: table,
		Item: map[string]types.AttributeValue{
			"leaseKey":     key["leaseKey"],
			"leaseCounter": &types.AttributeValueMemberN{Value: "0"},
			"checkpoint":   &types.AttributeValueMemberS{Value: "TRIM_HORIZON"},
		},
		Expected: map[string]types.ExpectedAttributeValue{"leaseKey": {Exists: aws.Bool(false)}},
	}
	if _, err := client.PutItem(ctx, create); err != nil {
		t.Fatalf("create the lease: %v", err)
	}
	var failed *types.ConditionalCheckFailedException
	if _, err := client.PutItem(ctx, create); !errors.As(err, &failed) {
		t.Fatalf("create the lease again: %v, want ConditionalCheckFailedException", err)
	}

	take := func(counter string) error {
		_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: table, Key: key,
			Expected: map[string]types.ExpectedAttributeValue{"leaseCounter": {Value: &types.AttributeValueMemberN{Value: counter}}},
			AttributeUpdates: map[string]types.AttributeValueUpdate{
				"leaseOwner":   {Action: types.AttributeActionPut, Value: &types.AttributeValueMemberS{Value: "worker-1"}},
				"leaseCounter": {Action: types.AttributeActionAdd, Value: &types.AttributeValueMemberN{Value: "1"}},
				"checkpoint":   {Action: types.AttributeActionDelete},
			},
		})
		return err
	}
	if err := take("0"); err != nil {
		t.Fatalf("take the lease: %v", err)
	}
	if err := take("0"); !errors.As(err, &failed) {
		t.Fatalf("take the lease with a stale counter: %v, want ConditionalCheckFailedException", err)
	}

	scan, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: table, ConsistentRead: aws.Bool(true)})
	if err != nil || len(scan.Items) != 1 {
		t.Fatalf("list the leases: %v, %v", scan.Items, err)
	}
	lease := scan.Items[0]
	if owner, ok := lease["leaseOwner"].(*types.AttributeValueMemberS); !ok || owner.Value != "worker-1" {
		t.Errorf("leaseOwner = %v", lease["leaseOwner"])
	}
	if counter, ok := lease["leaseCounter"].(*types.AttributeValueMemberN); !ok || counter.Value != "1" {
		t.Errorf("leaseCounter = %v", lease["leaseCounter"])
	}
	if _, ok := lease["checkpoint"]; ok {
		t.Error("checkpoint was not deleted")
	}

	if _, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: table, Key: key,
		Expected: map[string]types.ExpectedAttributeValue{"leaseOwner": {Value: &types.AttributeValueMemberS{Value: "worker-1"}}},
	}); err != nil {
		t.Fatalf("delete the lease: %v", err)
	}
}
