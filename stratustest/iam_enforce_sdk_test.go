package stratustest_test

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awscreds "github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	kinesistypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	ststypes "github.com/aws/aws-sdk-go-v2/service/sts/types"

	"github.com/stratus-emulator/stratus/stratustest"
)

const enforceManifest = `
s3:
  buckets:
    - name: reports
sqs:
  queues:
    - name: jobs
dynamodb:
  tables:
    - name: orders
      partitionKey: {name: id}
sns:
  topics:
    - name: alerts
kinesis:
  streams:
    - name: clicks
      shards: 1
secretsManager:
  secrets:
    - name: db/password
      value: hunter2
ssm:
  parameters:
    - name: /app/stage
      value: test
lambda:
  functions:
    - name: worker
      endpoint: %s
`

// allow is a policy that allows the actions on the resources.
func allow(actions, resources string) string {
	return statement("Allow", actions, resources)
}

func statement(effect, actions, resources string) string {
	return `{"Effect":"` + effect + `","Action":[` + quoted(actions) + `],"Resource":[` + quoted(resources) + `]}`
}

func quoted(list string) string {
	parts := strings.Split(list, ",")
	for i, p := range parts {
		parts[i] = `"` + strings.TrimSpace(p) + `"`
	}
	return strings.Join(parts, ",")
}

func policy(statements ...string) string {
	return `{"Version":"2012-10-17","Statement":[` + strings.Join(statements, ",") + `]}`
}

// newUser creates an IAM user with the inline policy, "" for none, and
// returns the credentials of an access key of its own.
func newUser(t *testing.T, admin *iam.Client, name, document string) aws.CredentialsProvider {
	t.Helper()
	ctx := t.Context()
	if _, err := admin.CreateUser(ctx, &iam.CreateUserInput{UserName: aws.String(name)}); err != nil {
		t.Fatalf("CreateUser %s: %v", name, err)
	}
	if document != "" {
		if _, err := admin.PutUserPolicy(ctx, &iam.PutUserPolicyInput{UserName: aws.String(name),
			PolicyName: aws.String("inline"), PolicyDocument: aws.String(document)}); err != nil {
			t.Fatalf("PutUserPolicy %s: %v", name, err)
		}
	}
	key, err := admin.CreateAccessKey(ctx, &iam.CreateAccessKeyInput{UserName: aws.String(name)})
	if err != nil {
		t.Fatalf("CreateAccessKey %s: %v", name, err)
	}
	return awscreds.NewStaticCredentialsProvider(*key.AccessKey.AccessKeyId, *key.AccessKey.SecretAccessKey, "")
}

// wantDenied fails unless err is the service's access-denied error with
// the code and the HTTP status, and its message names the action.
func wantDenied(t *testing.T, what string, err error, code string, status int, action string) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: allowed, want %s", what, code)
		return
	}
	if got := apiCode(err); got != code {
		t.Errorf("%s: error code %q, want %q (%v)", what, got, code, err)
	}
	var resp *awshttp.ResponseError
	if !errors.As(err, &resp) || resp.HTTPStatusCode() != status {
		t.Errorf("%s: want HTTP %d: %v", what, status, err)
	}
	if action != "" && !strings.Contains(err.Error(), action) {
		t.Errorf("%s: the message does not name %s: %v", what, action, err)
	}
}

func wantAllowed(t *testing.T, what string, err error) {
	t.Helper()
	if err != nil {
		t.Errorf("%s: %v", what, err)
	}
}

func arnOf(service, resource string) string {
	region := stratustest.Region
	if service == "s3" || service == "iam" {
		region = ""
	}
	account := stratustest.Account
	if service == "s3" {
		account = ""
	}
	return "arn:aws:" + service + ":" + region + ":" + account + ":" + resource
}

// A user may do what its policy allows and nothing else, on every service,
// and a denial is the service's own error.
func TestIAMEnforcementByService(t *testing.T) {
	fn := newFakeRuntime(t, nil)
	srv := stratustest.Start(t, stratustest.WithManifest(fmt.Sprintf(enforceManifest, fn.URL)), stratustest.WithIAMEnforcement())
	ctx := t.Context()
	admin := inAccount(srv, stratustest.Account)
	if _, err := admin.buckets.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("reports"), Key: aws.String("q1.csv"),
		Body: strings.NewReader("a,b")}); err != nil {
		t.Fatalf("PutObject as root: %v", err)
	}

	creds := newUser(t, admin.users, "reader", policy(
		allow("s3:GetObject", "arn:aws:s3:::reports/*"),
		allow("sqs:SendMessage, sqs:GetQueueUrl", arnOf("sqs", "jobs")),
		allow("dynamodb:GetItem", arnOf("dynamodb", "table/orders")),
		allow("sns:ListTopics", "*"),
		allow("secretsmanager:DescribeSecret", "*"),
		allow("ssm:DescribeParameters", "*"),
		allow("kinesis:DescribeStreamSummary", arnOf("kinesis", "stream/clicks")),
		allow("lambda:GetFunction", arnOf("lambda", "function:worker")),
		allow("iam:GetUser", arnOf("iam", "user/reader")),
	))
	user := clientsFor(srv, creds)
	cfg := aws.Config{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: creds}
	userARN := arnOf("iam", "user/reader")

	// S3: 403 AccessDenied.
	_, err := user.buckets.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("reports"), Key: aws.String("q1.csv")})
	wantAllowed(t, "s3 GetObject", err)
	_, err = user.buckets.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("reports"), Key: aws.String("q2.csv"), Body: strings.NewReader("x")})
	wantDenied(t, "s3 PutObject", err, "AccessDenied", 403, "s3:PutObject")
	if err != nil && !strings.Contains(err.Error(), userARN) {
		t.Errorf("the message does not name the user: %v", err)
	}
	_, err = user.buckets.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String("reports")})
	wantDenied(t, "s3 ListObjectsV2", err, "AccessDenied", 403, "s3:ListBucket")
	_, err = user.buckets.ListBuckets(ctx, &s3.ListBucketsInput{})
	wantDenied(t, "s3 ListBuckets", err, "AccessDenied", 403, "s3:ListAllMyBuckets")

	// SQS: AccessDenied, 400 over the JSON protocol.
	url, err := user.queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("jobs")})
	if err != nil {
		t.Fatalf("sqs GetQueueUrl: %v", err)
	}
	_, err = user.queues.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: url.QueueUrl, MessageBody: aws.String("hi")})
	wantAllowed(t, "sqs SendMessage", err)
	_, err = user.queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: url.QueueUrl})
	wantDenied(t, "sqs ReceiveMessage", err, "AccessDenied", 400, "sqs:ReceiveMessage")
	_, err = user.queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("other")})
	wantDenied(t, "sqs CreateQueue", err, "AccessDenied", 400, "sqs:CreateQueue")

	// DynamoDB: 400 AccessDeniedException.
	key := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: "1"}}
	_, err = user.tables.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("orders"), Key: key})
	wantAllowed(t, "dynamodb GetItem", err)
	_, err = user.tables.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: key})
	wantDenied(t, "dynamodb PutItem", err, "AccessDeniedException", 400, "dynamodb:PutItem")
	_, err = user.tables.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("orders")})
	wantDenied(t, "dynamodb Scan", err, "AccessDeniedException", 400, "dynamodb:Scan")

	// SNS: 403 AuthorizationError.
	_, err = user.topics.ListTopics(ctx, &sns.ListTopicsInput{})
	wantAllowed(t, "sns ListTopics", err)
	_, err = user.topics.Publish(ctx, &sns.PublishInput{TopicArn: aws.String(arnOf("sns", "alerts")), Message: aws.String("m")})
	wantDenied(t, "sns Publish", err, "AuthorizationError", 403, "sns:Publish")
	var authorization *snstypes.AuthorizationErrorException
	if !errors.As(err, &authorization) {
		t.Errorf("sns Publish: want an AuthorizationErrorException: %v", err)
	}

	// Secrets Manager: 400 AccessDeniedException.
	_, err = user.secrets.DescribeSecret(ctx, &secretsmanager.DescribeSecretInput{SecretId: aws.String("db/password")})
	wantAllowed(t, "secretsmanager DescribeSecret", err)
	_, err = user.secrets.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: aws.String("db/password")})
	wantDenied(t, "secretsmanager GetSecretValue", err, "AccessDeniedException", 400, "secretsmanager:GetSecretValue")

	// Systems Manager: 400 AccessDeniedException.
	params := ssm.NewFromConfig(cfg)
	_, err = params.DescribeParameters(ctx, &ssm.DescribeParametersInput{})
	wantAllowed(t, "ssm DescribeParameters", err)
	_, err = params.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String("/app/stage")})
	wantDenied(t, "ssm GetParameter", err, "AccessDeniedException", 400, "ssm:GetParameter")

	// Kinesis: 400 AccessDeniedException.
	streams := kinesis.NewFromConfig(cfg)
	_, err = streams.DescribeStreamSummary(ctx, &kinesis.DescribeStreamSummaryInput{StreamName: aws.String("clicks")})
	wantAllowed(t, "kinesis DescribeStreamSummary", err)
	_, err = streams.PutRecord(ctx, &kinesis.PutRecordInput{StreamName: aws.String("clicks"), PartitionKey: aws.String("k"), Data: []byte("d")})
	wantDenied(t, "kinesis PutRecord", err, "AccessDeniedException", 400, "kinesis:PutRecord")
	var kinesisDenied *kinesistypes.AccessDeniedException
	if !errors.As(err, &kinesisDenied) {
		t.Errorf("kinesis PutRecord: want an AccessDeniedException: %v", err)
	}

	// Lambda: 403 AccessDeniedException.
	functions := lambda.NewFromConfig(cfg)
	_, err = functions.GetFunction(ctx, &lambda.GetFunctionInput{FunctionName: aws.String("worker")})
	wantAllowed(t, "lambda GetFunction", err)
	_, err = functions.Invoke(ctx, &lambda.InvokeInput{FunctionName: aws.String("worker"), Payload: []byte(`{}`)})
	wantDenied(t, "lambda Invoke", err, "AccessDeniedException", 403, "lambda:InvokeFunction")
	if len(fn.received()) != 0 {
		t.Error("the function ran for a denied Invoke")
	}

	// IAM and STS: 403 AccessDenied.
	_, err = user.users.GetUser(ctx, &iam.GetUserInput{})
	wantAllowed(t, "iam GetUser of itself", err)
	_, err = user.users.ListUsers(ctx, &iam.ListUsersInput{})
	wantDenied(t, "iam ListUsers", err, "AccessDenied", 403, "iam:ListUsers")
	_, err = user.users.PutUserPolicy(ctx, &iam.PutUserPolicyInput{UserName: aws.String("reader"),
		PolicyName: aws.String("more"), PolicyDocument: aws.String(policy(allow("*", "*")))})
	wantDenied(t, "iam PutUserPolicy", err, "AccessDenied", 403, "iam:PutUserPolicy")
	// No permission is needed to ask who one is.
	who, err := user.tokens.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil || *who.Arn != userARN {
		t.Errorf("GetCallerIdentity = %+v, %v", who, err)
	}

	// The denials are listed, each once.
	var missing []string
	for _, d := range srv.IAMDenials() {
		if d.Principal != userARN || !d.Enforced {
			t.Errorf("unexpected denial %+v", d)
		}
		missing = append(missing, d.Action)
	}
	for _, action := range []string{"s3:PutObject", "sqs:ReceiveMessage", "dynamodb:PutItem", "sns:Publish", "lambda:InvokeFunction"} {
		if !containsString(missing, action) {
			t.Errorf("the denials do not list %s: %v", action, missing)
		}
	}
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// The policies of a user's groups count, an explicit deny beats any allow,
// and a permissions boundary limits what the policies allow.
func TestIAMEnforcementGroupsDenyAndBoundary(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(fmt.Sprintf(enforceManifest, "http://127.0.0.1:1")), stratustest.WithIAMEnforcement())
	ctx := t.Context()
	admin := inAccount(srv, stratustest.Account)
	jobs := arnOf("sqs", "jobs")

	// A user without a policy of its own, in a group that allows the queue.
	member := clientsFor(srv, newUser(t, admin.users, "member", ""))
	url, err := admin.queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("jobs")})
	if err != nil {
		t.Fatal(err)
	}
	send := func(c tenant) error {
		_, err := c.queues.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: url.QueueUrl, MessageBody: aws.String("m")})
		return err
	}
	receive := func(c tenant) error {
		_, err := c.queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: url.QueueUrl})
		return err
	}
	wantDenied(t, "before the group", send(member), "AccessDenied", 400, "sqs:SendMessage")
	if _, err := admin.users.CreateGroup(ctx, &iam.CreateGroupInput{GroupName: aws.String("workers")}); err != nil {
		t.Fatal(err)
	}
	managed, err := admin.users.CreatePolicy(ctx, &iam.CreatePolicyInput{PolicyName: aws.String("use-jobs"),
		PolicyDocument: aws.String(policy(allow("sqs:SendMessage, sqs:ReceiveMessage", jobs)))})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.users.AttachGroupPolicy(ctx, &iam.AttachGroupPolicyInput{GroupName: aws.String("workers"), PolicyArn: managed.Policy.Arn}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.users.AddUserToGroup(ctx, &iam.AddUserToGroupInput{GroupName: aws.String("workers"), UserName: aws.String("member")}); err != nil {
		t.Fatal(err)
	}
	wantAllowed(t, "send through the group's managed policy", send(member))
	wantAllowed(t, "receive through the group's managed policy", receive(member))

	// An explicit deny in the user's own policy beats the group's allow.
	if _, err := admin.users.PutUserPolicy(ctx, &iam.PutUserPolicyInput{UserName: aws.String("member"), PolicyName: aws.String("no-receive"),
		PolicyDocument: aws.String(policy(statement("Deny", "sqs:ReceiveMessage", "*")))}); err != nil {
		t.Fatal(err)
	}
	err = receive(member)
	wantDenied(t, "explicit deny", err, "AccessDenied", 400, "sqs:ReceiveMessage")
	if err != nil && !strings.Contains(err.Error(), "explicit deny") {
		t.Errorf("the message does not say explicit deny: %v", err)
	}
	wantAllowed(t, "send is not denied", send(member))

	// A boundary that allows only receiving takes sending away; with the
	// deny still in place nothing is left.
	boundary, err := admin.users.CreatePolicy(ctx, &iam.CreatePolicyInput{PolicyName: aws.String("boundary"),
		PolicyDocument: aws.String(policy(allow("sqs:ReceiveMessage", "*")))})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.users.PutUserPermissionsBoundary(ctx, &iam.PutUserPermissionsBoundaryInput{UserName: aws.String("member"),
		PermissionsBoundary: boundary.Policy.Arn}); err != nil {
		t.Fatal(err)
	}
	err = send(member)
	wantDenied(t, "outside the boundary", err, "AccessDenied", 400, "sqs:SendMessage")
	if err != nil && !strings.Contains(err.Error(), "permissions boundary") {
		t.Errorf("the message does not name the permissions boundary: %v", err)
	}
	if _, err := admin.users.DeleteUserPolicy(ctx, &iam.DeleteUserPolicyInput{UserName: aws.String("member"), PolicyName: aws.String("no-receive")}); err != nil {
		t.Fatal(err)
	}
	wantAllowed(t, "inside the boundary", receive(member))
	if _, err := admin.users.DeleteUserPermissionsBoundary(ctx, &iam.DeleteUserPermissionsBoundaryInput{UserName: aws.String("member")}); err != nil {
		t.Fatal(err)
	}
	wantAllowed(t, "without the boundary", send(member))
}

// A role is assumed only by whom its trust policy names; its session has
// the role's permissions, narrowed by a session policy.
func TestIAMEnforcementAssumedRole(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(fmt.Sprintf(enforceManifest, "http://127.0.0.1:1")), stratustest.WithIAMEnforcement())
	ctx := t.Context()
	admin := inAccount(srv, stratustest.Account)
	roleARN := arnOf("iam", "role/worker")
	trusted := newUser(t, admin.users, "trusted", policy(allow("sts:AssumeRole", roleARN)))
	// The stranger's own policy allows the call, the trust policy does not
	// name it; the other way round for the unprivileged user.
	stranger := newUser(t, admin.users, "stranger", policy(allow("sts:AssumeRole", "*")))
	unprivileged := newUser(t, admin.users, "unprivileged", "")
	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + arnOf("iam", "user/trusted") +
		`"},"Action":"sts:AssumeRole"}]}`
	if _, err := admin.users.CreateRole(ctx, &iam.CreateRoleInput{RoleName: aws.String("worker"), AssumeRolePolicyDocument: aws.String(trust)}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.users.PutRolePolicy(ctx, &iam.PutRolePolicyInput{RoleName: aws.String("worker"), PolicyName: aws.String("data"),
		PolicyDocument: aws.String(policy(allow("dynamodb:GetItem, dynamodb:PutItem", arnOf("dynamodb", "table/orders"))))}); err != nil {
		t.Fatal(err)
	}

	assume := func(creds aws.CredentialsProvider, sessionPolicy *string) (*sts.AssumeRoleOutput, error) {
		return stsClient(srv, creds).AssumeRole(ctx, &sts.AssumeRoleInput{RoleArn: aws.String(roleARN),
			RoleSessionName: aws.String("run"), Policy: sessionPolicy})
	}
	_, err := assume(stranger, nil)
	wantDenied(t, "AssumeRole by a user the trust policy does not name", err, "AccessDenied", 403, "sts:AssumeRole")
	_, err = assume(unprivileged, nil)
	wantDenied(t, "AssumeRole by a user outside the trust policy and without a policy", err, "AccessDenied", 403, "sts:AssumeRole")

	out, err := assume(trusted, nil)
	if err != nil {
		t.Fatalf("AssumeRole: %v", err)
	}
	session := func(o *sts.AssumeRoleOutput) tenant {
		c := o.Credentials
		return clientsFor(srv, awscreds.NewStaticCredentialsProvider(*c.AccessKeyId, *c.SecretAccessKey, *c.SessionToken))
	}
	key := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: "1"}}
	role := session(out)
	_, err = role.tables.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: key})
	wantAllowed(t, "PutItem as the role", err)
	_, err = role.tables.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String("orders"), Key: key})
	wantDenied(t, "DeleteItem as the role", err, "AccessDeniedException", 400, "dynamodb:DeleteItem")
	if err != nil && !strings.Contains(err.Error(), "assumed-role/worker/run") {
		t.Errorf("the message does not name the session: %v", err)
	}
	// The user's own permissions are not the session's.
	_, err = role.tokens.AssumeRole(ctx, &sts.AssumeRoleInput{RoleArn: aws.String(roleARN), RoleSessionName: aws.String("again")})
	wantDenied(t, "AssumeRole as the role", err, "AccessDenied", 403, "sts:AssumeRole")

	// A session policy narrows the session to reading.
	out, err = assume(trusted, aws.String(policy(allow("dynamodb:GetItem", "*"))))
	if err != nil {
		t.Fatalf("AssumeRole with a session policy: %v", err)
	}
	narrowed := session(out)
	_, err = narrowed.tables.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("orders"), Key: key})
	wantAllowed(t, "GetItem in the narrowed session", err)
	_, err = narrowed.tables.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: key})
	wantDenied(t, "PutItem in the narrowed session", err, "AccessDeniedException", 400, "dynamodb:PutItem")
	if err != nil && !strings.Contains(err.Error(), "session policy") {
		t.Errorf("the message does not name the session policy: %v", err)
	}

	// A session token has the user's permissions; a federation token only
	// what its policy leaves of them.
	fed := newUser(t, admin.users, "fed", policy(allow("sts:GetFederationToken", "*"), allow("sqs:ListQueues, sns:ListTopics", "*")))
	tokens := stsClient(srv, fed)
	st, err := tokens.GetSessionToken(ctx, &sts.GetSessionTokenInput{})
	if err != nil {
		t.Fatalf("GetSessionToken: %v", err)
	}
	withToken := func(c *ststypes.Credentials) tenant {
		return clientsFor(srv, awscreds.NewStaticCredentialsProvider(*c.AccessKeyId, *c.SecretAccessKey, *c.SessionToken))
	}
	_, err = withToken(st.Credentials).queues.ListQueues(ctx, &sqs.ListQueuesInput{})
	wantAllowed(t, "ListQueues with a session token", err)
	ft, err := tokens.GetFederationToken(ctx, &sts.GetFederationTokenInput{Name: aws.String("bob"),
		Policy: aws.String(policy(allow("sqs:ListQueues", "*")))})
	if err != nil {
		t.Fatalf("GetFederationToken: %v", err)
	}
	federated := withToken(ft.Credentials)
	_, err = federated.queues.ListQueues(ctx, &sqs.ListQueuesInput{})
	wantAllowed(t, "ListQueues as the federated user", err)
	_, err = federated.topics.ListTopics(ctx, &sns.ListTopicsInput{})
	wantDenied(t, "ListTopics as the federated user", err, "AuthorizationError", 403, "sns:ListTopics")
	ft, err = tokens.GetFederationToken(ctx, &sts.GetFederationTokenInput{Name: aws.String("carol")})
	if err != nil {
		t.Fatalf("GetFederationToken without a policy: %v", err)
	}
	_, err = withToken(ft.Credentials).queues.ListQueues(ctx, &sqs.ListQueuesInput{})
	wantDenied(t, "ListQueues as a federated user without a policy", err, "AccessDenied", 400, "sqs:ListQueues")
}

// get sends an unsigned GET and returns the status and the body.
func get(t *testing.T, client *http.Client, url string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

// A bucket policy opens a bucket to everyone or to another account; an
// unsigned request is allowed only by it, and a principal of another
// account needs its own policy as well.
func TestIAMEnforcementBucketPolicy(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithIAMEnforcement())
	ctx := t.Context()
	a, b := inAccount(srv, accountA), inAccount(srv, accountB)
	for _, name := range []string{"public", "private", "shared"} {
		if _, err := a.buckets.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(name)}); err != nil {
			t.Fatal(err)
		}
		if _, err := a.buckets.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(name), Key: aws.String("index.html"),
			Body: strings.NewReader("hello")}); err != nil {
			t.Fatal(err)
		}
	}
	put := func(bucket, document string) {
		t.Helper()
		if _, err := a.buckets.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(document)}); err != nil {
			t.Fatalf("PutBucketPolicy %s: %v", bucket, err)
		}
	}
	put("public", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::public/*"}]}`)

	// Unsigned requests: the public bucket's objects only, and only to read.
	if status, body := get(t, srv.Client(), srv.URL+"/public/index.html"); status != 200 || body != "hello" {
		t.Errorf("anonymous GET of a public object = %d %q", status, body)
	}
	if status, body := get(t, srv.Client(), srv.URL+"/private/index.html"); status != 403 || !strings.Contains(body, "<Code>AccessDenied</Code>") {
		t.Errorf("anonymous GET of a private object = %d %q", status, body)
	}
	if status, _ := get(t, srv.Client(), srv.URL+"/public"); status != 403 {
		t.Errorf("anonymous listing of the public bucket = %d, want 403", status)
	}

	// The root user of another account has every permission of its own
	// account, so the bucket policy alone decides.
	read := func(c tenant, bucket string) error {
		_, err := c.buckets.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("index.html")})
		return err
	}
	wantDenied(t, "account B on a bucket without a policy", read(b, "private"), "AccessDenied", 403, "s3:GetObject")
	put("shared", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::`+accountB+
		`:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::shared/*"}]}`)
	wantAllowed(t, "account B's root through the bucket policy", read(b, "shared"))

	// A user of account B needs its own policy too.
	without := clientsFor(srv, newUser(t, b.users, "without", ""))
	with := clientsFor(srv, newUser(t, b.users, "with", policy(allow("s3:GetObject", "arn:aws:s3:::shared/*, arn:aws:s3:::private/*"))))
	wantDenied(t, "a user of B without a policy of its own", read(without, "shared"), "AccessDenied", 403, "s3:GetObject")
	wantAllowed(t, "a user of B with both sides", read(with, "shared"))
	wantDenied(t, "a user of B without the bucket's side", read(with, "private"), "AccessDenied", 403, "s3:GetObject")

	// In the bucket's own account either side is enough, and a deny of the
	// bucket policy beats the user's allow.
	local := clientsFor(srv, newUser(t, a.users, "local", policy(allow("s3:GetObject", "arn:aws:s3:::private/*"))))
	wantAllowed(t, "a user of A through its own policy", read(local, "private"))
	wantAllowed(t, "a user of A through the public bucket's policy", read(local, "public"))
	put("private", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::private/*"}]}`)
	wantDenied(t, "a deny in the bucket policy", read(local, "private"), "AccessDenied", 403, "s3:GetObject")

	// A presigned URL acts as the principal whose key signed it.
	presigner := func(c tenant) *s3.PresignClient { return s3.NewPresignClient(c.buckets) }
	for _, tc := range []struct {
		name   string
		client tenant
		want   int
	}{{"with", with, 200}, {"without", without, 403}} {
		signed, err := presigner(tc.client).PresignGetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("shared"), Key: aws.String("index.html")})
		if err != nil {
			t.Fatal(err)
		}
		if status, body := get(t, srv.Client(), signed.URL); status != tc.want {
			t.Errorf("presigned GET by the user %s = %d %q, want %d", tc.name, status, body, tc.want)
		}
	}

	// DeleteObjects answers for each key.
	deleter := clientsFor(srv, newUser(t, a.users, "deleter", policy(allow("s3:DeleteObject", "arn:aws:s3:::shared/tmp/*"))))
	for _, key := range []string{"tmp/a", "keep/b"} {
		if _, err := a.buckets.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("shared"), Key: aws.String(key), Body: strings.NewReader("x")}); err != nil {
			t.Fatal(err)
		}
	}
	deleted, err := deleter.buckets.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String("shared"), Delete: deleteOf("tmp/a", "keep/b")})
	if err != nil {
		t.Fatalf("DeleteObjects: %v", err)
	}
	if len(deleted.Deleted) != 1 || *deleted.Deleted[0].Key != "tmp/a" || len(deleted.Errors) != 1 ||
		*deleted.Errors[0].Key != "keep/b" || *deleted.Errors[0].Code != "AccessDenied" {
		t.Errorf("DeleteObjects = %+v, errors %+v", deleted.Deleted, deleted.Errors)
	}
}

// A queue policy lets another account use a queue; the caller needs its
// own side as well, unless it is that account's root user.
func TestIAMEnforcementQueuePolicy(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithIAMEnforcement())
	ctx := t.Context()
	a, b := inAccount(srv, accountA), inAccount(srv, accountB)
	arn := queueARN(accountA, "inbox")
	queuePolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + accountB +
		`"},"Action":"sqs:SendMessage","Resource":"` + arn + `"}]}`
	created, err := a.queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("inbox"),
		Attributes: map[string]string{"Policy": queuePolicy}})
	if err != nil {
		t.Fatal(err)
	}
	closed := createQueue(t, a, "closed")
	send := func(c tenant, url string) error {
		_, err := c.queues.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: aws.String(url), MessageBody: aws.String("from b")})
		return err
	}
	wantAllowed(t, "account B's root through the queue policy", send(b, *created.QueueUrl))
	wantDenied(t, "account B on a queue without a policy", send(b, closed), "AccessDenied", 400, "sqs:SendMessage")
	_, err = b.queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: created.QueueUrl})
	wantDenied(t, "an action the queue policy does not allow", err, "AccessDenied", 400, "sqs:ReceiveMessage")

	without := clientsFor(srv, newUser(t, b.users, "without", ""))
	with := clientsFor(srv, newUser(t, b.users, "with", policy(allow("sqs:SendMessage", arn))))
	wantDenied(t, "a user of B without a policy of its own", send(without, *created.QueueUrl), "AccessDenied", 400, "sqs:SendMessage")
	wantAllowed(t, "a user of B with both sides", send(with, *created.QueueUrl))
	if got := bodies(t, a, *created.QueueUrl); len(got) != 2 {
		t.Errorf("the queue holds %v, want two messages", got)
	}
}

// Access keys the emulator did not issue are the root user of an account
// and are never restricted.
func TestIAMEnforcementRootKeysAreUnrestricted(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(fmt.Sprintf(enforceManifest, "http://127.0.0.1:1")), stratustest.WithIAMEnforcement())
	ctx := t.Context()
	for _, creds := range []aws.CredentialsProvider{
		awscreds.NewStaticCredentialsProvider("test", "test", ""),
		awscreds.NewStaticCredentialsProvider("AKIAIOSFODNN7EXAMPLE", "secret", ""),
		stratustest.Credentials(stratustest.Account),
	} {
		c := clientsFor(srv, creds)
		if _, err := c.queues.ListQueues(ctx, &sqs.ListQueuesInput{}); err != nil {
			t.Errorf("ListQueues: %v", err)
		}
		if _, err := c.buckets.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String("reports")}); err != nil {
			t.Errorf("ListObjectsV2: %v", err)
		}
		if _, err := c.users.ListUsers(ctx, &iam.ListUsersInput{}); err != nil {
			t.Errorf("ListUsers: %v", err)
		}
	}
	if denials := srv.IAMDenials(); len(denials) != 0 {
		t.Errorf("denials = %+v", denials)
	}
}

// In the log mode nothing is denied, and the missing permissions are
// recorded, each once.
func TestIAMLogMode(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(fmt.Sprintf(enforceManifest, "http://127.0.0.1:1")), stratustest.WithIAMLog())
	ctx := t.Context()
	admin := inAccount(srv, stratustest.Account)
	user := clientsFor(srv, newUser(t, admin.users, "app", policy(allow("sqs:GetQueueUrl", "*"))))
	url, err := user.queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("jobs")})
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := user.queues.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: url.QueueUrl, MessageBody: aws.String("m")}); err != nil {
			t.Fatalf("SendMessage in the log mode: %v", err)
		}
	}
	if _, err := user.buckets.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("reports"), Key: aws.String("k"), Body: strings.NewReader("x")}); err != nil {
		t.Fatalf("PutObject in the log mode: %v", err)
	}
	denials := srv.IAMDenials()
	if len(denials) != 2 {
		t.Fatalf("denials = %+v, want two", denials)
	}
	first, second := denials[0], denials[1]
	if first.Action != "sqs:SendMessage" || first.Resource != arnOf("sqs", "jobs") || first.Count != 3 || first.Enforced ||
		first.Principal != arnOf("iam", "user/app") || !strings.HasPrefix(first.Reason, "ImplicitDeny") ||
		!strings.Contains(first.Message, "sqs:SendMessage") {
		t.Errorf("first denial = %+v", first)
	}
	if second.Action != "s3:PutObject" || second.Resource != "arn:aws:s3:::reports/k" || second.Count != 1 {
		t.Errorf("second denial = %+v", second)
	}

	// The control endpoint lists them and DELETE forgets them.
	status, body := get(t, srv.Client(), srv.URL+"/_stratus/iam/denials")
	if status != 200 || !strings.Contains(body, `"mode":"log"`) || !strings.Contains(body, `"action":"sqs:SendMessage"`) {
		t.Errorf("GET /_stratus/iam/denials = %d %s", status, body)
	}
	resp := do(t, http.MethodDelete, srv.URL+"/_stratus/iam/denials", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || len(srv.IAMDenials()) != 0 {
		t.Errorf("DELETE /_stratus/iam/denials = %d, %d denials left", resp.StatusCode, len(srv.IAMDenials()))
	}
}

// Without enforcement no policy is evaluated: a user without a policy may
// do everything, and the control endpoint says the mode is off.
func TestIAMEnforcementOffByDefault(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(fmt.Sprintf(enforceManifest, "http://127.0.0.1:1")))
	ctx := t.Context()
	admin := inAccount(srv, stratustest.Account)
	user := clientsFor(srv, newUser(t, admin.users, "nobody", policy(statement("Deny", "*", "*"))))
	if _, err := user.queues.ListQueues(ctx, &sqs.ListQueuesInput{}); err != nil {
		t.Errorf("ListQueues without enforcement: %v", err)
	}
	if status, body := get(t, srv.Client(), srv.URL+"/reports"); status != 200 {
		t.Errorf("anonymous listing without enforcement = %d %s", status, body)
	}
	status, body := get(t, srv.Client(), srv.URL+"/_stratus/iam/denials")
	if status != 200 || !strings.Contains(body, `"mode":"off"`) || !strings.Contains(body, `"denials":[]`) {
		t.Errorf("GET /_stratus/iam/denials = %d %s", status, body)
	}
	if len(srv.IAMDenials()) != 0 {
		t.Errorf("denials = %+v", srv.IAMDenials())
	}
}

func deleteOf(keys ...string) *s3types.Delete {
	d := &s3types.Delete{}
	for _, k := range keys {
		d.Objects = append(d.Objects, s3types.ObjectIdentifier{Key: aws.String(k)})
	}
	return d
}

// Conditions are evaluated on the keys stratus knows; a key about the
// network is absent, so a condition on it does not match.
func TestIAMEnforcementConditionKeys(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(fmt.Sprintf(enforceManifest, "http://127.0.0.1:1")), stratustest.WithIAMEnforcement())
	ctx := t.Context()
	admin := inAccount(srv, stratustest.Account)
	conditional := func(action, resource, condition string) string {
		return `{"Effect":"Allow","Action":"` + action + `","Resource":"` + resource + `","Condition":` + condition + `}`
	}
	creds := newUser(t, admin.users, "conditional", policy(
		conditional("s3:ListBucket", "arn:aws:s3:::reports", `{"StringLike":{"s3:prefix":"home/*"}}`),
		conditional("sqs:ListQueues", "*", `{"Bool":{"aws:SecureTransport":"false"},"DateGreaterThan":{"aws:CurrentTime":"2020-01-01T00:00:00Z"},`+
			`"StringEquals":{"aws:RequestedRegion":"`+stratustest.Region+`","aws:PrincipalTag/team":"data"}}`),
		conditional("sns:ListTopics", "*", `{"IpAddress":{"aws:SourceIp":"0.0.0.0/0"}}`),
		conditional("dynamodb:ListTables", "*", `{"Bool":{"aws:SecureTransport":"true"}}`),
	))
	user := clientsFor(srv, creds)

	_, err := user.buckets.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String("reports"), Prefix: aws.String("home/ann/")})
	wantAllowed(t, "listing under the allowed prefix", err)
	_, err = user.buckets.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String("reports")})
	wantDenied(t, "listing the whole bucket", err, "AccessDenied", 403, "s3:ListBucket")
	_, err = user.buckets.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String("reports"), Prefix: aws.String("other/")})
	wantDenied(t, "listing another prefix", err, "AccessDenied", 403, "s3:ListBucket")

	// The principal's tag is missing at first.
	_, err = user.queues.ListQueues(ctx, &sqs.ListQueuesInput{})
	wantDenied(t, "before the user has the tag", err, "AccessDenied", 400, "sqs:ListQueues")
	if _, err := admin.users.TagUser(ctx, &iam.TagUserInput{UserName: aws.String("conditional"),
		Tags: []iamtypes.Tag{{Key: aws.String("team"), Value: aws.String("data")}}}); err != nil {
		t.Fatal(err)
	}
	_, err = user.queues.ListQueues(ctx, &sqs.ListQueuesInput{})
	wantAllowed(t, "with the tag, over HTTP, in the region, after 2020", err)

	_, err = user.topics.ListTopics(ctx, &sns.ListTopicsInput{})
	wantDenied(t, "a condition on aws:SourceIp", err, "AuthorizationError", 403, "sns:ListTopics")
	_, err = user.tables.ListTables(ctx, &dynamodb.ListTablesInput{})
	wantDenied(t, "a condition on HTTPS, over HTTP", err, "AccessDeniedException", 400, "dynamodb:ListTables")
}

// AdministratorAccess is the one AWS managed policy stratus knows the
// document of; any other grants nothing.
func TestIAMEnforcementAWSManagedPolicies(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(fmt.Sprintf(enforceManifest, "http://127.0.0.1:1")), stratustest.WithIAMEnforcement())
	ctx := t.Context()
	admin := inAccount(srv, stratustest.Account)
	attach := func(user, arn string) tenant {
		creds := newUser(t, admin.users, user, "")
		if _, err := admin.users.AttachUserPolicy(ctx, &iam.AttachUserPolicyInput{UserName: aws.String(user), PolicyArn: aws.String(arn)}); err != nil {
			t.Fatal(err)
		}
		return clientsFor(srv, creds)
	}
	_, err := attach("boss", "arn:aws:iam::aws:policy/AdministratorAccess").queues.ListQueues(ctx, &sqs.ListQueuesInput{})
	wantAllowed(t, "AdministratorAccess", err)
	_, err = attach("reader", "arn:aws:iam::aws:policy/AmazonSQSReadOnlyAccess").queues.ListQueues(ctx, &sqs.ListQueuesInput{})
	wantDenied(t, "an AWS managed policy stratus has no document of", err, "AccessDenied", 400, "sqs:ListQueues")
}

const internalCallsManifest = `
s3:
  buckets:
    - name: reports
kinesis:
  streams:
    - name: clicks
      shards: 1
lambda:
  functions:
    - name: worker
      endpoint: %s
      eventSources:
        - stream: clicks
          startingPosition: TRIM_HORIZON
`

// What the emulator's services do for a resource is not checked: a state
// machine's integrations and a function's event source mapping work
// whatever the caller that started them may do itself. Creating a state
// machine passes its role, which needs iam:PassRole.
func TestIAMEnforcementLeavesTheServicesOwnCallsAlone(t *testing.T) {
	fn := newFakeRuntime(t, nil)
	srv := stratustest.Start(t, stratustest.WithManifest(fmt.Sprintf(internalCallsManifest, fn.URL)), stratustest.WithIAMEnforcement())
	ctx := t.Context()
	admin := inAccount(srv, stratustest.Account)
	roleARN := arnOf("iam", "role/machines")
	definition := `{"StartAt": "Put", "States": {"Put": {"Type": "Task", "Resource": "arn:aws:states:::aws-sdk:s3:putObject",
	  "Parameters": {"Bucket": "reports", "Key": "from-machine", "Body": "x"}, "End": true}}}`

	creds := newUser(t, admin.users, "starter", policy(
		allow("states:CreateStateMachine, states:StartExecution, states:DescribeExecution", "*"),
		allow("kinesis:PutRecord", "*")))
	starter := clientsFor(srv, creds)
	_, err := starter.machines.CreateStateMachine(ctx, &sfn.CreateStateMachineInput{Name: aws.String("writer"),
		RoleArn: aws.String(roleARN), Definition: aws.String(definition)})
	wantDenied(t, "CreateStateMachine without iam:PassRole", err, "AccessDeniedException", 400, "iam:PassRole")
	if _, err := admin.users.PutUserPolicy(ctx, &iam.PutUserPolicyInput{UserName: aws.String("starter"), PolicyName: aws.String("pass"),
		PolicyDocument: aws.String(policy(`{"Effect":"Allow","Action":"iam:PassRole","Resource":"` + roleARN +
			`","Condition":{"StringEquals":{"iam:PassedToService":"states.amazonaws.com"}}}`))}); err != nil {
		t.Fatal(err)
	}
	created, err := starter.machines.CreateStateMachine(ctx, &sfn.CreateStateMachineInput{Name: aws.String("writer"),
		RoleArn: aws.String(roleARN), Definition: aws.String(definition)})
	if err != nil {
		t.Fatalf("CreateStateMachine: %v", err)
	}
	started, err := starter.machines.StartExecution(ctx, &sfn.StartExecutionInput{StateMachineArn: created.StateMachineArn})
	if err != nil {
		t.Fatalf("StartExecution: %v", err)
	}
	if out := waitExecution(t, starter.machines, started.ExecutionArn); out.Status != sfntypes.ExecutionStatusSucceeded {
		t.Errorf("the execution = %s (%s)", out.Status, aws.ToString(out.Cause))
	}
	// The user itself may not write the object the machine wrote.
	_, err = starter.buckets.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("reports"), Key: aws.String("from-user"), Body: strings.NewReader("x")})
	wantDenied(t, "PutObject by the user", err, "AccessDenied", 403, "s3:PutObject")
	if _, err := admin.buckets.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String("reports"), Key: aws.String("from-machine")}); err != nil {
		t.Errorf("the machine's object: %v", err)
	}

	// The event source mapping reads the stream the user may only write.
	cfg := aws.Config{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: creds}
	if _, err := kinesis.NewFromConfig(cfg).PutRecord(ctx, &kinesis.PutRecordInput{StreamName: aws.String("clicks"),
		PartitionKey: aws.String("k"), Data: []byte("click")}); err != nil {
		t.Fatalf("PutRecord: %v", err)
	}
	waitFor(t, "the function to get the record", func() bool { return len(fn.records()) == 1 })
}
