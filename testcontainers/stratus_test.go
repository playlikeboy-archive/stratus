package stratus_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/smithy-go"
	"github.com/testcontainers/testcontainers-go"

	stratus "github.com/stratus-emulator/stratus/testcontainers"
)

const manifest = `
sqs:
  queues:
    - name: jobs
dynamodb:
  tables:
    - name: locks
      partitionKey: {name: id}
      ttlAttribute: expires_at
`

// image is the stratus image under test: STRATUS_IMAGE, for example an image
// CI has just built, or the release this module pins.
func image() string {
	if img := os.Getenv("STRATUS_IMAGE"); img != "" {
		return img
	}
	return stratus.DefaultImage
}

// DefaultImage is set by the release, to the image it published; between
// releases it is the edge image. It always names a stratus image and a tag.
func TestDefaultImageForm(t *testing.T) {
	form := regexp.MustCompile(`^(stratusemulator|ghcr\.io/stratus-emulator)/stratus:(edge|\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?)$`)
	if !form.MatchString(stratus.DefaultImage) {
		t.Errorf("DefaultImage = %q, want a stratus image tagged edge or a release", stratus.DefaultImage)
	}
}

func config() aws.Config {
	return aws.Config{
		Region: "eu-central-1",
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	}
}

func run(t *testing.T, opts ...testcontainers.ContainerCustomizer) (*stratus.Container, string) {
	t.Helper()
	ctx := context.Background()
	ctr, err := stratus.Run(ctx, image(), opts...)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	endpoint, err := ctr.BaseEndpoint(ctx)
	if err != nil {
		t.Fatalf("Endpoint: %v", err)
	}
	return ctr, endpoint
}

func TestManifestResourcesExistOnceRunReturns(t *testing.T) {
	ctx := context.Background()
	ctr, endpoint := run(t, stratus.WithManifestYAML(manifest))
	client := sqs.NewFromConfig(config(), func(o *sqs.Options) { o.BaseEndpoint = &endpoint })

	url, err := client.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("jobs")})
	if err != nil {
		t.Fatalf("GetQueueUrl: %v", err)
	}
	if _, err := client.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: url.QueueUrl, MessageBody: aws.String("hello")}); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}

	// Reset empties the queue and keeps it, as the manifest declares it.
	if err := ctr.Reset(ctx); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	out, err := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: url.QueueUrl, WaitTimeSeconds: 0})
	if err != nil {
		t.Fatalf("ReceiveMessage after Reset: %v", err)
	}
	if len(out.Messages) != 0 {
		t.Fatalf("after Reset the queue still holds %d messages", len(out.Messages))
	}
}

func TestManifestFileAndExpireTTL(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "manifest.yaml")
	if err := os.WriteFile(path, []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}
	ctr, endpoint := run(t, stratus.WithManifest(path))
	client := dynamodb.NewFromConfig(config(), func(o *dynamodb.Options) { o.BaseEndpoint = &endpoint })

	past := strconv.FormatInt(time.Now().Add(-time.Hour).Unix(), 10)
	if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("locks"), Item: map[string]ddbtypes.AttributeValue{
		"id": &ddbtypes.AttributeValueMemberS{Value: "stale"}, "expires_at": &ddbtypes.AttributeValueMemberN{Value: past},
	}}); err != nil {
		t.Fatalf("PutItem: %v", err)
	}
	if n, err := ctr.ExpireTTL(ctx); err != nil || n != 1 {
		t.Fatalf("ExpireTTL = %d, %v; want 1 deleted", n, err)
	}
}

func TestFaultsFailCallsUntilTheyAreUsedUpOrRemoved(t *testing.T) {
	ctx := context.Background()
	ctr, endpoint := run(t, stratus.WithManifestYAML(manifest))
	// One attempt: the SDK would otherwise retry the fault away.
	client := sqs.NewFromConfig(config(), func(o *sqs.Options) {
		o.BaseEndpoint = &endpoint
		o.RetryMaxAttempts = 1
	})
	list := func() error {
		_, err := client.ListQueues(ctx, &sqs.ListQueuesInput{})
		return err
	}

	fault, err := ctr.InjectFault(ctx, stratus.Fault{Service: "sqs", Kind: stratus.FaultThrottling, Count: 1})
	if err != nil || fault.ID == "" {
		t.Fatalf("InjectFault = %+v, %v", fault, err)
	}
	var apiErr smithy.APIError
	if err := list(); !errors.As(err, &apiErr) || apiErr.ErrorCode() != "RequestThrottled" {
		t.Fatalf("ListQueues under a throttling fault: %v, want RequestThrottled", err)
	}
	if err := list(); err != nil {
		t.Fatalf("ListQueues once the fault's count is used up: %v", err)
	}
	if faults, err := ctr.Faults(ctx); err != nil || len(faults) != 0 {
		t.Fatalf("Faults = %+v, %v; want none left", faults, err)
	}

	// A fault without a count stays until it is removed.
	fault, err = ctr.InjectFault(ctx, stratus.Fault{Service: "sqs", Operation: "ListQueues", Kind: stratus.FaultInternalError})
	if err != nil {
		t.Fatalf("InjectFault: %v", err)
	}
	for range 2 {
		if err := list(); !errors.As(err, &apiErr) || apiErr.ErrorCode() != "InternalFailure" {
			t.Fatalf("ListQueues under an internal error fault: %v, want InternalFailure", err)
		}
	}
	if faults, err := ctr.Faults(ctx); err != nil || len(faults) != 1 || faults[0].ID != fault.ID || faults[0].Hits != 2 {
		t.Fatalf("Faults = %+v, %v; want the one fault, hit twice", faults, err)
	}
	if err := ctr.RemoveFault(ctx, fault.ID); err != nil {
		t.Fatalf("RemoveFault: %v", err)
	}
	if err := list(); err != nil {
		t.Fatalf("ListQueues once the fault is removed: %v", err)
	}

	if _, err := ctr.InjectFault(ctx, stratus.Fault{Service: "*", Kind: stratus.FaultUnavailable}); err != nil {
		t.Fatalf("InjectFault: %v", err)
	}
	if err := ctr.ClearFaults(ctx); err != nil {
		t.Fatalf("ClearFaults: %v", err)
	}
	if err := list(); err != nil {
		t.Fatalf("ListQueues once the faults are cleared: %v", err)
	}
	if _, err := ctr.InjectFault(ctx, stratus.Fault{Service: "no-such-service"}); err == nil {
		t.Fatal("InjectFault took a fault for a service stratus does not have")
	}
}

func TestCapacityEnforcementThrottlesAProvisionedTable(t *testing.T) {
	ctx := context.Background()
	_, endpoint := run(t, stratus.WithCapacityEnforcement())
	client := dynamodb.NewFromConfig(config(), func(o *dynamodb.Options) {
		o.BaseEndpoint = &endpoint
		o.RetryMaxAttempts = 1
	})
	if _, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("orders"),
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
		BillingMode:          ddbtypes.BillingModeProvisioned,
		ProvisionedThroughput: &ddbtypes.ProvisionedThroughput{
			ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1),
		},
	}); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}

	// One write unit a second: of many writes in a row, some are refused.
	var throttled *ddbtypes.ProvisionedThroughputExceededException
	for i := range 50 {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: map[string]ddbtypes.AttributeValue{
			"id": &ddbtypes.AttributeValueMemberS{Value: strconv.Itoa(i)},
		}})
		if errors.As(err, &throttled) {
			return
		}
		if err != nil {
			t.Fatalf("PutItem: %v", err)
		}
	}
	t.Fatal("50 writes in a row to a table of 1 write capacity unit were never throttled")
}
