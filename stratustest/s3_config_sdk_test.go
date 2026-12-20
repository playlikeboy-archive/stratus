package stratustest_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"

	"github.com/stratus-emulator/stratus/stratustest"
)

const webManifest = `
s3:
  buckets:
    - name: web
      cors:
        - allowedOrigins: ["https://app.example.com"]
          allowedMethods: [GET, PUT]
          allowedHeaders: ["*"]
          exposeHeaders: [ETag]
          maxAgeSeconds: 300
      policy:
        Version: "2012-10-17"
        Statement:
          - Sid: Read
            Effect: Allow
            Principal: "*"
            Action: s3:GetObject
            Resource: arn:aws:s3:::web/*
`

func s3Client(srv *stratustest.Server) *s3.Client {
	return s3.New(s3.Options{
		Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), UsePathStyle: true, Credentials: credentials(),
	})
}

func apiCode(err error) string {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode()
	}
	return ""
}

func TestBucketCORSAndPolicyFromTheManifest(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(webManifest))
	ctx := t.Context()
	objects := s3Client(srv)

	cors, err := objects.GetBucketCors(ctx, &s3.GetBucketCorsInput{Bucket: aws.String("web")})
	if err != nil || len(cors.CORSRules) != 1 || cors.CORSRules[0].AllowedOrigins[0] != "https://app.example.com" ||
		aws.ToInt32(cors.CORSRules[0].MaxAgeSeconds) != 300 {
		t.Fatalf("GetBucketCors = %+v, %v", cors, err)
	}
	policy, err := objects.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String("web")})
	if err != nil || !strings.Contains(aws.ToString(policy.Policy), `"Sid":"Read"`) {
		t.Fatalf("GetBucketPolicy = %v, %v", aws.ToString(policy.Policy), err)
	}

	// What a browser does before it uploads through a presigned URL.
	signed, err := s3.NewPresignClient(objects).PresignPutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("web"), Key: aws.String("up.txt")})
	if err != nil {
		t.Fatal(err)
	}
	resp := do(t, http.MethodOptions, signed.URL, "", map[string]string{
		"Origin": "https://app.example.com", "Access-Control-Request-Method": "PUT", "Access-Control-Request-Headers": "content-type"})
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Access-Control-Allow-Origin") != "https://app.example.com" ||
		resp.Header.Get("Access-Control-Max-Age") != "300" {
		t.Fatalf("preflight: HTTP %d %v", resp.StatusCode, resp.Header)
	}
	resp = do(t, http.MethodPut, signed.URL, "from the browser", map[string]string{"Origin": "https://app.example.com"})
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Access-Control-Allow-Origin") != "https://app.example.com" ||
		resp.Header.Get("Access-Control-Expose-Headers") != "ETag" {
		t.Fatalf("presigned PUT: HTTP %d %v", resp.StatusCode, resp.Header)
	}
	resp = do(t, http.MethodOptions, srv.URL+"/web/up.txt", "", map[string]string{
		"Origin": "https://evil.example.org", "Access-Control-Request-Method": "PUT"})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("preflight from another origin: HTTP %d, want 403", resp.StatusCode)
	}

	// A reset brings back the manifest's configuration, not a test's.
	if _, err := objects.DeleteBucketCors(ctx, &s3.DeleteBucketCorsInput{Bucket: aws.String("web")}); err != nil {
		t.Fatal(err)
	}
	if _, err := objects.PutBucketWebsite(ctx, &s3.PutBucketWebsiteInput{Bucket: aws.String("web"),
		WebsiteConfiguration: &types.WebsiteConfiguration{IndexDocument: &types.IndexDocument{Suffix: aws.String("index.html")}}}); err != nil {
		t.Fatal(err)
	}
	srv.Reset()
	if _, err := objects.GetBucketCors(ctx, &s3.GetBucketCorsInput{Bucket: aws.String("web")}); err != nil {
		t.Errorf("GetBucketCors after a reset: %v", err)
	}
	if _, err := objects.GetBucketWebsite(ctx, &s3.GetBucketWebsiteInput{Bucket: aws.String("web")}); apiCode(err) != "NoSuchWebsiteConfiguration" {
		t.Errorf("GetBucketWebsite after a reset: %v", err)
	}
}

func TestObjectLockEndToEnd(t *testing.T) {
	srv := stratustest.Start(t)
	ctx := t.Context()
	objects := s3Client(srv)
	if _, err := objects.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("ledger"), ObjectLockEnabledForBucket: aws.Bool(true)}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	put, err := objects.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("ledger"), Key: aws.String("2026.csv"), Body: strings.NewReader("rows"),
		ObjectLockMode: types.ObjectLockModeCompliance, ObjectLockRetainUntilDate: aws.Time(time.Now().Add(time.Hour))})
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	_, err = objects.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String("ledger"), Key: aws.String("2026.csv"), VersionId: put.VersionId})
	if apiCode(err) != "AccessDenied" {
		t.Fatalf("DeleteObject of a locked version: %v, want AccessDenied", err)
	}
	attrs, err := objects.GetObjectAttributes(ctx, &s3.GetObjectAttributesInput{Bucket: aws.String("ledger"), Key: aws.String("2026.csv"),
		ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize, types.ObjectAttributesEtag}})
	if err != nil || aws.ToInt64(attrs.ObjectSize) != 4 {
		t.Fatalf("GetObjectAttributes = %+v, %v", attrs, err)
	}
}

func TestQueuePermissionsEndToEnd(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest("sqs:\n  queues:\n    - name: shared\n"))
	ctx := t.Context()
	queues := newClient(srv)
	url := queueURL(t, queues, "shared")
	if _, err := queues.AddPermission(ctx, &sqs.AddPermissionInput{QueueUrl: url, Label: aws.String("partner"),
		AWSAccountIds: []string{"111122223333"}, Actions: []string{"SendMessage"}}); err != nil {
		t.Fatalf("AddPermission: %v", err)
	}
	attrs, err := queues.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: url, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNamePolicy}})
	if err != nil || !strings.Contains(attrs.Attributes["Policy"], `"Sid":"partner"`) {
		t.Fatalf("Policy = %q, %v", attrs.Attributes["Policy"], err)
	}
	if _, err := queues.RemovePermission(ctx, &sqs.RemovePermissionInput{QueueUrl: url, Label: aws.String("partner")}); err != nil {
		t.Fatalf("RemovePermission: %v", err)
	}
}

// PutBucketNotificationConfiguration validates its destinations: it sends an
// s3:TestEvent to each queue and topic, and fails, storing nothing, when one
// of them or a Lambda function does not exist; x-amz-skip-destination-validation
// skips both.
func TestBucketNotificationDestinationValidation(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(topicManifest))
	ctx := t.Context()
	objects := s3Client(srv)
	queues := newClient(srv)
	const region, account = "eu-central-1", "000000000000"
	queueARN := func(name string) *string { return aws.String("arn:aws:sqs:" + region + ":" + account + ":" + name) }
	if _, err := objects.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("checked")}); err != nil {
		t.Fatal(err)
	}
	put := func(cfg *types.NotificationConfiguration, skip bool) error {
		in := &s3.PutBucketNotificationConfigurationInput{Bucket: aws.String("checked"), NotificationConfiguration: cfg}
		if skip {
			in.SkipDestinationValidation = aws.Bool(true)
		}
		_, err := objects.PutBucketNotificationConfiguration(ctx, in)
		return err
	}
	stored := func() *s3.GetBucketNotificationConfigurationOutput {
		out, err := objects.GetBucketNotificationConfiguration(ctx, &s3.GetBucketNotificationConfigurationInput{Bucket: aws.String("checked")})
		if err != nil {
			t.Fatalf("GetBucketNotificationConfiguration: %v", err)
		}
		return out
	}

	good := types.QueueConfiguration{QueueArn: queueARN("uploads"), Events: []types.Event{"s3:ObjectCreated:*"}}
	for name, cfg := range map[string]*types.NotificationConfiguration{
		"queue": {QueueConfigurations: []types.QueueConfiguration{good,
			{QueueArn: queueARN("missing"), Events: []types.Event{"s3:ObjectCreated:*"}}}},
		"topic": {TopicConfigurations: []types.TopicConfiguration{{
			TopicArn: aws.String("arn:aws:sns:" + region + ":" + account + ":missing"), Events: []types.Event{"s3:ObjectCreated:*"}}}},
		"function": {LambdaFunctionConfigurations: []types.LambdaFunctionConfiguration{{
			LambdaFunctionArn: aws.String("arn:aws:lambda:" + region + ":" + account + ":function:missing"), Events: []types.Event{"s3:ObjectCreated:*"}}}},
	} {
		err := put(cfg, false)
		if apiCode(err) != "InvalidArgument" || !strings.Contains(err.Error(), "Unable to validate the following destination configurations") {
			t.Fatalf("missing %s: %v, want InvalidArgument", name, err)
		}
	}
	if out := stored(); len(out.QueueConfigurations)+len(out.TopicConfigurations)+len(out.LambdaFunctionConfigurations) != 0 {
		t.Fatalf("a failed PUT stored %+v", out)
	}
	// The queue that exists got a test event from the failed attempt, as
	// in S3, which sends it while validating.
	receiveAll(t, queues, "uploads")

	if err := put(&types.NotificationConfiguration{QueueConfigurations: []types.QueueConfiguration{good}}, false); err != nil {
		t.Fatalf("PutBucketNotificationConfiguration: %v", err)
	}
	got := receiveAll(t, queues, "uploads")
	if len(got) != 1 || !strings.Contains(got[0], `"Event":"s3:TestEvent"`) || !strings.Contains(got[0], `"Bucket":"checked"`) {
		t.Fatalf("test events = %v", got)
	}

	// Skipping validation stores a missing destination, and sends nothing.
	missing := types.QueueConfiguration{QueueArn: queueARN("missing"), Events: []types.Event{"s3:ObjectCreated:*"}}
	if err := put(&types.NotificationConfiguration{QueueConfigurations: []types.QueueConfiguration{good, missing}}, true); err != nil {
		t.Fatalf("with x-amz-skip-destination-validation: %v", err)
	}
	if out := stored(); len(out.QueueConfigurations) != 2 {
		t.Fatalf("stored %+v", out.QueueConfigurations)
	}
	if got := receiveAll(t, queues, "uploads"); len(got) != 0 {
		t.Fatalf("messages after a skipped validation: %v", got)
	}
}
