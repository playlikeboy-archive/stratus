package stratustest_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscreds "github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/stratus-emulator/stratus/stratustest"
)

const (
	accountA = "111111111111"
	accountB = "222222222222"
)

// tenant is the clients of one account of an emulator.
type tenant struct {
	queues   *sqs.Client
	tables   *dynamodb.Client
	buckets  *s3.Client
	topics   *sns.Client
	secrets  *secretsmanager.Client
	users    *iam.Client
	tokens   *sts.Client
	machines *sfn.Client
	bus      *eventbridge.Client
}

// clientsFor returns clients that sign with creds.
func clientsFor(srv *stratustest.Server, creds aws.CredentialsProvider) tenant {
	cfg := aws.Config{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: creds}
	return tenant{
		queues:   sqs.NewFromConfig(cfg),
		tables:   dynamodb.NewFromConfig(cfg),
		buckets:  s3.NewFromConfig(cfg, func(o *s3.Options) { o.UsePathStyle = true }),
		topics:   sns.NewFromConfig(cfg),
		secrets:  secretsmanager.NewFromConfig(cfg),
		users:    iam.NewFromConfig(cfg),
		tokens:   sts.NewFromConfig(cfg),
		machines: sfn.NewFromConfig(cfg),
		bus:      eventbridge.NewFromConfig(cfg),
	}
}

func inAccount(srv *stratustest.Server, account string) tenant {
	return clientsFor(srv, stratustest.Credentials(account))
}

func callerAccount(t *testing.T, c tenant) string {
	t.Helper()
	out, err := c.tokens.GetCallerIdentity(t.Context(), &sts.GetCallerIdentityInput{})
	if err != nil {
		t.Fatalf("GetCallerIdentity: %v", err)
	}
	return aws.ToString(out.Account)
}

func createQueue(t *testing.T, c tenant, name string) string {
	t.Helper()
	out, err := c.queues.CreateQueue(t.Context(), &sqs.CreateQueueInput{QueueName: aws.String(name)})
	if err != nil {
		t.Fatalf("CreateQueue(%q): %v", name, err)
	}
	return aws.ToString(out.QueueUrl)
}

// bodies receives every message of the queue that is there now.
func bodies(t *testing.T, c tenant, queueURL string) []string {
	t.Helper()
	out, err := c.queues.ReceiveMessage(t.Context(), &sqs.ReceiveMessageInput{QueueUrl: aws.String(queueURL), MaxNumberOfMessages: 10})
	if err != nil {
		t.Fatalf("ReceiveMessage(%s): %v", queueURL, err)
	}
	var got []string
	for _, m := range out.Messages {
		got = append(got, aws.ToString(m.Body))
	}
	return got
}

func queueARN(account, name string) string {
	return "arn:aws:sqs:" + stratustest.Region + ":" + account + ":" + name
}

// Two accounts hold resources of the same name side by side, each through
// its own credentials, and the default account is untouched by both.
func TestAccountsHoldResourcesOfTheSameName(t *testing.T) {
	srv := stratustest.Start(t)
	ctx := t.Context()
	a, b := inAccount(srv, accountA), inAccount(srv, accountB)
	def := clientsFor(srv, awscreds.NewStaticCredentialsProvider("test", "test", ""))

	for account, c := range map[string]tenant{accountA: a, accountB: b, stratustest.Account: def} {
		if got := callerAccount(t, c); got != account {
			t.Errorf("GetCallerIdentity with the credentials of %s: account %s", account, got)
		}
	}

	t.Run("SQS", func(t *testing.T) {
		urlA, urlB := createQueue(t, a, "orders"), createQueue(t, b, "orders")
		if !strings.HasSuffix(urlA, "/"+accountA+"/orders") || !strings.HasSuffix(urlB, "/"+accountB+"/orders") {
			t.Fatalf("queue URLs: %s and %s", urlA, urlB)
		}
		for body, c := range map[string]tenant{"from a": a, "from b": b} {
			url := urlA
			if c == b {
				url = urlB
			}
			if _, err := c.queues.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: aws.String(url), MessageBody: aws.String(body)}); err != nil {
				t.Fatal(err)
			}
		}
		if got := bodies(t, a, urlA); !slices.Equal(got, []string{"from a"}) {
			t.Errorf("account A's orders holds %v", got)
		}
		if got := bodies(t, b, urlB); !slices.Equal(got, []string{"from b"}) {
			t.Errorf("account B's orders holds %v", got)
		}
		attrs, err := a.queues.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: aws.String(urlA),
			AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
		if err != nil || attrs.Attributes["QueueArn"] != queueARN(accountA, "orders") {
			t.Errorf("QueueArn in account A: %v, %v", attrs, err)
		}
		listed, err := def.queues.ListQueues(ctx, &sqs.ListQueuesInput{})
		if err != nil || len(listed.QueueUrls) != 0 {
			t.Errorf("the default account lists %v, %v", listed, err)
		}
	})

	t.Run("DynamoDB", func(t *testing.T) {
		for _, c := range []tenant{a, b} {
			out, err := c.tables.CreateTable(ctx, &dynamodb.CreateTableInput{
				TableName:            aws.String("orders"),
				BillingMode:          ddbtypes.BillingModePayPerRequest,
				AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
				KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
			})
			if err != nil {
				t.Fatal(err)
			}
			account := callerAccount(t, c)
			if arn := aws.ToString(out.TableDescription.TableArn); !strings.Contains(arn, ":"+account+":table/orders") {
				t.Errorf("TableArn in %s: %s", account, arn)
			}
			if _, err := c.tables.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: map[string]ddbtypes.AttributeValue{
				"id": &ddbtypes.AttributeValueMemberS{Value: "1"}, "owner": &ddbtypes.AttributeValueMemberS{Value: account},
			}}); err != nil {
				t.Fatal(err)
			}
		}
		for _, c := range []tenant{a, b} {
			got, err := c.tables.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("orders"),
				Key: map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: "1"}}})
			if err != nil {
				t.Fatal(err)
			}
			if owner := got.Item["owner"].(*ddbtypes.AttributeValueMemberS).Value; owner != callerAccount(t, c) {
				t.Errorf("the item of %s belongs to %s", callerAccount(t, c), owner)
			}
		}
		if _, err := def.tables.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("orders")}); apiCode(err) != "ResourceNotFoundException" {
			t.Errorf("the default account sees the table: %v", err)
		}
	})

	t.Run("SNS", func(t *testing.T) {
		ta, err := a.topics.CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String("events")})
		if err != nil {
			t.Fatal(err)
		}
		tb, err := b.topics.CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String("events")})
		if err != nil {
			t.Fatal(err)
		}
		if aws.ToString(ta.TopicArn) != "arn:aws:sns:"+stratustest.Region+":"+accountA+":events" ||
			aws.ToString(tb.TopicArn) != "arn:aws:sns:"+stratustest.Region+":"+accountB+":events" {
			t.Errorf("topic ARNs: %s and %s", aws.ToString(ta.TopicArn), aws.ToString(tb.TopicArn))
		}
		listed, err := a.topics.ListTopics(ctx, &sns.ListTopicsInput{})
		if err != nil || len(listed.Topics) != 1 {
			t.Errorf("account A lists %v, %v", listed, err)
		}
	})

	t.Run("SecretsManager", func(t *testing.T) {
		for _, c := range []tenant{a, b} {
			if _, err := c.secrets.CreateSecret(ctx, &secretsmanager.CreateSecretInput{
				Name: aws.String("db"), SecretString: aws.String("password of " + callerAccount(t, c)),
			}); err != nil {
				t.Fatal(err)
			}
		}
		for _, c := range []tenant{a, b} {
			got, err := c.secrets.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: aws.String("db")})
			if err != nil || aws.ToString(got.SecretString) != "password of "+callerAccount(t, c) {
				t.Errorf("the secret of %s: %v, %v", callerAccount(t, c), aws.ToString(got.SecretString), err)
			}
		}
	})

	t.Run("IAM", func(t *testing.T) {
		for _, c := range []tenant{a, b} {
			out, err := c.users.CreateUser(ctx, &iam.CreateUserInput{UserName: aws.String("deploy")})
			if err != nil {
				t.Fatal(err)
			}
			if want := "arn:aws:iam::" + callerAccount(t, c) + ":user/deploy"; aws.ToString(out.User.Arn) != want {
				t.Errorf("user ARN %s, want %s", aws.ToString(out.User.Arn), want)
			}
		}
		listed, err := def.users.ListUsers(ctx, &iam.ListUsersInput{})
		if err != nil || len(listed.Users) != 0 {
			t.Errorf("the default account lists the users %v, %v", listed.Users, err)
		}
	})

	t.Run("S3", func(t *testing.T) {
		// Bucket names are one namespace: the bucket is A's, B cannot take
		// the name, lists none, and reaches the bucket by name all the same.
		if _, err := a.buckets.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("lake"),
			CreateBucketConfiguration: &s3types.CreateBucketConfiguration{LocationConstraint: s3types.BucketLocationConstraint(stratustest.Region)}}); err != nil {
			t.Fatal(err)
		}
		_, err := b.buckets.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("lake"),
			CreateBucketConfiguration: &s3types.CreateBucketConfiguration{LocationConstraint: s3types.BucketLocationConstraint(stratustest.Region)}})
		if apiCode(err) != "BucketAlreadyExists" {
			t.Errorf("account B creating A's bucket: %v", err)
		}
		_, err = a.buckets.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("lake"),
			CreateBucketConfiguration: &s3types.CreateBucketConfiguration{LocationConstraint: s3types.BucketLocationConstraint(stratustest.Region)}})
		if apiCode(err) != "BucketAlreadyOwnedByYou" {
			t.Errorf("account A creating its bucket again: %v", err)
		}
		for account, want := range map[string]int{accountA: 1, accountB: 0, stratustest.Account: 0} {
			c := inAccount(srv, account)
			listed, err := c.buckets.ListBuckets(ctx, &s3.ListBucketsInput{})
			if err != nil || len(listed.Buckets) != want {
				t.Errorf("account %s lists %d buckets, want %d (%v)", account, len(listed.Buckets), want, err)
			}
		}
		if _, err := b.buckets.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("lake"), Key: aws.String("from-b"), Body: strings.NewReader("hello")}); err != nil {
			t.Fatalf("account B writing to A's bucket: %v", err)
		}
		got, err := a.buckets.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("lake"), Key: aws.String("from-b")})
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(got.Body)
		if string(body) != "hello" {
			t.Errorf("the object reads %q", body)
		}
		// An unsigned request reaches the bucket by name too.
		resp, err := http.Get(srv.URL + "/lake/from-b")
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Errorf("anonymous GET: %v, %v", resp, err)
		}
		if resp != nil {
			_ = resp.Body.Close()
		}
	})

	if got := srv.Accounts(); !slices.Equal(got, []string{stratustest.Account, accountA, accountB}) {
		t.Errorf("Accounts() = %v", got)
	}
}

// A message sent to another account's queue URL arrives there, and
// GetQueueUrl finds another account's queue by its owner.
func TestSendMessageToAnotherAccountsQueue(t *testing.T) {
	srv := stratustest.Start(t)
	ctx := t.Context()
	a, b := inAccount(srv, accountA), inAccount(srv, accountB)
	urlA, urlB := createQueue(t, a, "orders"), createQueue(t, b, "orders")

	if _, err := a.queues.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: aws.String(urlB), MessageBody: aws.String("for b")}); err != nil {
		t.Fatalf("SendMessage to account B's queue URL: %v", err)
	}
	if got := bodies(t, b, urlB); !slices.Equal(got, []string{"for b"}) {
		t.Errorf("account B's queue holds %v", got)
	}
	if got := bodies(t, a, urlA); len(got) != 0 {
		t.Errorf("account A's queue of the same name holds %v", got)
	}

	found, err := a.queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("orders"), QueueOwnerAWSAccountId: aws.String(accountB)})
	if err != nil || aws.ToString(found.QueueUrl) != urlB {
		t.Errorf("GetQueueUrl with QueueOwnerAWSAccountId: %v, %v", aws.ToString(found.QueueUrl), err)
	}
	if _, err := a.queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("only-in-a"), QueueOwnerAWSAccountId: aws.String(accountB)}); apiCode(err) != "QueueDoesNotExist" &&
		apiCode(err) != "AWS.SimpleQueueService.NonExistentQueue" {
		t.Errorf("GetQueueUrl of a queue account B does not have: %v", err)
	}

	// A dead-letter queue must be in the source queue's account, as in SQS.
	policy, _ := json.Marshal(map[string]any{"deadLetterTargetArn": queueARN(accountB, "orders"), "maxReceiveCount": 2})
	_, err = a.queues.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{QueueUrl: aws.String(urlA),
		Attributes: map[string]string{"RedrivePolicy": string(policy)}})
	if err == nil {
		t.Error("a dead-letter queue in another account was accepted")
	}
}

// A queue of one account subscribes to a topic of another, and gets what is
// published there: the subscription is made by the queue's owner, with the
// topic's ARN.
func TestTopicDeliversToAnotherAccountsQueue(t *testing.T) {
	srv := stratustest.Start(t)
	ctx := t.Context()
	a, b := inAccount(srv, accountA), inAccount(srv, accountB)
	topic, err := a.topics.CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String("events")})
	if err != nil {
		t.Fatal(err)
	}
	urlB := createQueue(t, b, "inbox")
	sub, err := b.topics.Subscribe(ctx, &sns.SubscribeInput{TopicArn: topic.TopicArn, Protocol: aws.String("sqs"),
		Endpoint: aws.String(queueARN(accountB, "inbox")), Attributes: map[string]string{"RawMessageDelivery": "true"}})
	if err != nil {
		t.Fatalf("account B subscribing to account A's topic: %v", err)
	}
	if !strings.HasPrefix(aws.ToString(sub.SubscriptionArn), aws.ToString(topic.TopicArn)+":") {
		t.Errorf("subscription ARN %s", aws.ToString(sub.SubscriptionArn))
	}
	if _, err := a.topics.Publish(ctx, &sns.PublishInput{TopicArn: topic.TopicArn, Message: aws.String("shipped")}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the message in account B's queue", func() bool {
		return slices.Equal(bodies(t, b, urlB), []string{"shipped"})
	})
}

// A bucket notifies a queue of another account, named by its ARN.
func TestBucketNotifiesAnotherAccountsQueue(t *testing.T) {
	srv := stratustest.Start(t)
	ctx := t.Context()
	a, b := inAccount(srv, accountA), inAccount(srv, accountB)
	urlB := createQueue(t, b, "uploads")
	// A queue of the same name in the bucket's own account gets nothing.
	urlA := createQueue(t, a, "uploads")
	if _, err := a.buckets.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("incoming"),
		CreateBucketConfiguration: &s3types.CreateBucketConfiguration{LocationConstraint: s3types.BucketLocationConstraint(stratustest.Region)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.buckets.PutBucketNotificationConfiguration(ctx, &s3.PutBucketNotificationConfigurationInput{
		Bucket: aws.String("incoming"),
		NotificationConfiguration: &s3types.NotificationConfiguration{QueueConfigurations: []s3types.QueueConfiguration{{
			QueueArn: aws.String(queueARN(accountB, "uploads")), Events: []s3types.Event{"s3:ObjectCreated:*"},
		}}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.buckets.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("incoming"), Key: aws.String("report.csv"), Body: strings.NewReader("x")}); err != nil {
		t.Fatal(err)
	}
	var got []string
	eventually(t, "the event in account B's queue", func() bool {
		got = append(got, bodies(t, b, urlB)...)
		return len(got) > 0
	})
	var event struct {
		Records []struct {
			EventName string `json:"eventName"`
			S3        struct {
				Bucket struct {
					Name          string `json:"name"`
					OwnerIdentity struct {
						PrincipalID string `json:"principalId"`
					} `json:"ownerIdentity"`
				} `json:"bucket"`
			} `json:"s3"`
		}
	}
	for _, body := range got {
		if err := json.Unmarshal([]byte(body), &event); err == nil && len(event.Records) == 1 {
			break
		}
	}
	if len(event.Records) != 1 || event.Records[0].S3.Bucket.Name != "incoming" || event.Records[0].S3.Bucket.OwnerIdentity.PrincipalID != accountA {
		t.Errorf("the event: %v", got)
	}
	if got := bodies(t, a, urlA); len(got) != 0 {
		t.Errorf("account A's queue of the same name holds %v", got)
	}
}

// A state machine of one account sends to a queue of another, by its URL:
// through the optimized integration and the AWS SDK integration.
func TestStateMachineSendsToAnotherAccountsQueue(t *testing.T) {
	srv := stratustest.Start(t)
	a, b := inAccount(srv, accountA), inAccount(srv, accountB)
	urlB := createQueue(t, b, "work")
	urlA := createQueue(t, a, "work")
	for name, resource := range map[string]string{
		"optimized": "arn:aws:states:::sqs:sendMessage",
		"sdk":       "arn:aws:states:::aws-sdk:sqs:sendMessage",
	} {
		definition := `{"StartAt":"Send","States":{"Send":{"Type":"Task","Resource":"` + resource + `",
			"Parameters":{"QueueUrl":"` + urlB + `","MessageBody":"` + name + `"},"End":true}}}`
		created, err := a.machines.CreateStateMachine(t.Context(), &sfn.CreateStateMachineInput{
			Name: aws.String("send-" + name), RoleArn: aws.String("arn:aws:iam::" + accountA + ":role/r"), Definition: aws.String(definition),
		})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(aws.ToString(created.StateMachineArn), ":"+accountA+":stateMachine:") {
			t.Errorf("state machine ARN %s", aws.ToString(created.StateMachineArn))
		}
		started, err := a.machines.StartExecution(t.Context(), &sfn.StartExecutionInput{StateMachineArn: created.StateMachineArn})
		if err != nil {
			t.Fatal(err)
		}
		if out := waitExecution(t, a.machines, started.ExecutionArn); out.Status != sfntypes.ExecutionStatusSucceeded {
			t.Fatalf("%s: the execution %s: %s", name, out.Status, aws.ToString(out.Cause))
		}
	}
	got := bodies(t, b, urlB)
	slices.Sort(got)
	if !slices.Equal(got, []string{"optimized", "sdk"}) {
		t.Errorf("account B's queue holds %v", got)
	}
	if got := bodies(t, a, urlA); len(got) != 0 {
		t.Errorf("account A's queue of the same name holds %v", got)
	}
}

// An EventBridge rule of one account delivers to a queue of another.
func TestRuleTargetsAnotherAccountsQueue(t *testing.T) {
	srv := stratustest.Start(t)
	ctx := t.Context()
	a, b := inAccount(srv, accountA), inAccount(srv, accountB)
	urlB := createQueue(t, b, "audit")
	if _, err := a.bus.PutRule(ctx, &eventbridge.PutRuleInput{Name: aws.String("all-orders"), EventPattern: aws.String(`{"source":["shop"]}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.bus.PutTargets(ctx, &eventbridge.PutTargetsInput{Rule: aws.String("all-orders"),
		Targets: []ebtypes.Target{{Id: aws.String("audit"), Arn: aws.String(queueARN(accountB, "audit"))}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.bus.PutEvents(ctx, &eventbridge.PutEventsInput{Entries: []ebtypes.PutEventsRequestEntry{{
		Source: aws.String("shop"), DetailType: aws.String("order"), Detail: aws.String(`{"id":7}`),
	}}}); err != nil {
		t.Fatal(err)
	}
	var got []string
	eventually(t, "the event in account B's queue", func() bool {
		got = append(got, bodies(t, b, urlB)...)
		return len(got) == 1
	})
	if !strings.Contains(got[0], `"account":"`+accountA+`"`) {
		t.Errorf("the event does not come from account A: %s", got[0])
	}
}

// Credentials IAM and STS hand out act in the account of the user or role
// they belong to, whatever they look like.
func TestIssuedCredentialsActInTheirAccount(t *testing.T) {
	srv := stratustest.Start(t)
	ctx := t.Context()
	a, b := inAccount(srv, accountA), inAccount(srv, accountB)
	createQueue(t, b, "private")

	// An access key of a user of account B.
	if _, err := b.users.CreateUser(ctx, &iam.CreateUserInput{UserName: aws.String("worker")}); err != nil {
		t.Fatal(err)
	}
	key, err := b.users.CreateAccessKey(ctx, &iam.CreateAccessKeyInput{UserName: aws.String("worker")})
	if err != nil {
		t.Fatal(err)
	}
	worker := clientsFor(srv, awscreds.NewStaticCredentialsProvider(aws.ToString(key.AccessKey.AccessKeyId), aws.ToString(key.AccessKey.SecretAccessKey), ""))
	who, err := worker.tokens.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil || aws.ToString(who.Account) != accountB || aws.ToString(who.Arn) != "arn:aws:iam::"+accountB+":user/worker" {
		t.Fatalf("the user's key: %v, %v", who, err)
	}
	if _, err := worker.queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("private")}); err != nil {
		t.Errorf("the user's key does not act in account B: %v", err)
	}
	info, err := a.tokens.GetAccessKeyInfo(ctx, &sts.GetAccessKeyInfoInput{AccessKeyId: key.AccessKey.AccessKeyId})
	if err != nil || aws.ToString(info.Account) != accountB {
		t.Errorf("GetAccessKeyInfo: %v, %v", info, err)
	}

	// A caller of account A assumes a role of account B.
	if _, err := b.users.CreateRole(ctx, &iam.CreateRoleInput{RoleName: aws.String("reader"), AssumeRolePolicyDocument: aws.String(
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::` + accountA + `:root"},"Action":"sts:AssumeRole"}]}`)}); err != nil {
		t.Fatal(err)
	}
	assumed := clientsFor(srv, aws.NewCredentialsCache(stscreds.NewAssumeRoleProvider(a.tokens, "arn:aws:iam::"+accountB+":role/reader",
		func(o *stscreds.AssumeRoleOptions) { o.RoleSessionName = "nightly" })))
	who, err = assumed.tokens.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil || aws.ToString(who.Account) != accountB || aws.ToString(who.Arn) != "arn:aws:sts::"+accountB+":assumed-role/reader/nightly" {
		t.Fatalf("the assumed role: %v, %v", who, err)
	}
	if _, err := assumed.queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("private")}); err != nil {
		t.Errorf("the assumed role does not act in account B: %v", err)
	}
	if _, err := a.queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("private")}); err == nil {
		t.Error("account A sees account B's queue as its own")
	}
}

const accountsManifest = `
sqs:
  queues:
    - name: orders
accessKeys:
  AKIATEAMBLUE: "222222222222"
accounts:
  "111111111111":
    sqs:
      queues:
        - name: orders
          deadLetter: {queue: orders-dlq, maxReceiveCount: 3}
        - name: orders-dlq
    sns:
      topics:
        - name: events
    iam:
      roles:
        - name: worker
          assumeRolePolicy: '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"sts:AssumeRole"}]}'
  "222222222222":
    s3:
      buckets:
        - name: lake
          notifications:
            - queue: lake-events
    sqs:
      queues:
        - name: lake-events
    dynamodb:
      tables:
        - name: ledger
          partitionKey: {name: id, type: S}
`

// The manifest declares resources per account; the emulator is ready with
// all of them, and a reset returns every account to them.
func TestManifestDeclaresResourcesPerAccount(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(accountsManifest))
	ctx := t.Context()
	a, b := inAccount(srv, accountA), inAccount(srv, accountB)
	def := clientsFor(srv, awscreds.NewStaticCredentialsProvider("test", "test", ""))

	check := func(t *testing.T) {
		t.Helper()
		for name, c := range map[string]tenant{stratustest.Account: def, accountA: a} {
			out, err := c.queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("orders")})
			if err != nil || !strings.HasSuffix(aws.ToString(out.QueueUrl), "/"+name+"/orders") {
				t.Errorf("orders in %s: %v, %v", name, aws.ToString(out.QueueUrl), err)
			}
		}
		attrs, err := a.queues.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: aws.String(srv.URL + "/" + accountA + "/orders"),
			AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameRedrivePolicy}})
		if err != nil || !strings.Contains(attrs.Attributes["RedrivePolicy"], queueARN(accountA, "orders-dlq")) {
			t.Errorf("the dead-letter queue of account A's orders: %v, %v", attrs, err)
		}
		if _, err := b.queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("orders")}); err == nil {
			t.Error("account B has a queue the manifest declares for others")
		}
		if _, err := a.users.GetRole(ctx, &iam.GetRoleInput{RoleName: aws.String("worker")}); err != nil {
			t.Errorf("account A's role: %v", err)
		}
		if _, err := b.tables.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("ledger")}); err != nil {
			t.Errorf("account B's table: %v", err)
		}
		listed, err := b.buckets.ListBuckets(ctx, &s3.ListBucketsInput{})
		if err != nil || len(listed.Buckets) != 1 || aws.ToString(listed.Buckets[0].Name) != "lake" {
			t.Errorf("account B's buckets: %v, %v", listed, err)
		}
		if got := srv.Accounts(); !slices.Equal(got, []string{stratustest.Account, accountA, accountB}) {
			t.Errorf("Accounts() = %v", got)
		}
	}
	check(t)

	// The bucket of account B notifies the queue of account B.
	if _, err := b.buckets.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("lake"), Key: aws.String("k"), Body: strings.NewReader("v")}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the bucket's event", func() bool { return len(bodies(t, b, srv.URL+"/"+accountB+"/lake-events")) == 1 })

	// An access key the manifest maps acts in its account.
	blue := clientsFor(srv, awscreds.NewStaticCredentialsProvider("AKIATEAMBLUE", "secret", ""))
	if got := callerAccount(t, blue); got != accountB {
		t.Errorf("the mapped access key acts in %s", got)
	}

	// /_stratus/ready names the accounts.
	resp, err := http.Get(srv.URL + "/_stratus/ready")
	if err != nil {
		t.Fatal(err)
	}
	var ready struct {
		Ready    bool
		Accounts []string
	}
	err = json.NewDecoder(resp.Body).Decode(&ready)
	_ = resp.Body.Close()
	if err != nil || !ready.Ready || !slices.Equal(ready.Accounts, []string{stratustest.Account, accountA, accountB}) {
		t.Errorf("ready: %+v, %v", ready, err)
	}

	// A reset: what was added is gone, in every account, an account made
	// at runtime with it, and the manifest's resources are back.
	createQueue(t, a, "extra")
	c := inAccount(srv, "333333333333")
	createQueue(t, c, "scratch")
	if _, err := c.buckets.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("scratch-bucket"),
		CreateBucketConfiguration: &s3types.CreateBucketConfiguration{LocationConstraint: s3types.BucketLocationConstraint(stratustest.Region)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.queues.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: aws.String(srv.URL + "/" + accountA + "/orders-dlq")}); err != nil {
		t.Fatal(err)
	}
	srv.Reset()
	check(t)
	if _, err := a.queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("extra")}); err == nil {
		t.Error("a queue added to account A outlived the reset")
	}
	if _, err := def.buckets.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String("scratch-bucket")}); err == nil {
		t.Error("the bucket of an account made at runtime outlived the reset")
	}
	// The account made at runtime is empty again when it is used again.
	listed, err := c.queues.ListQueues(context.Background(), &sqs.ListQueuesInput{})
	if err != nil || len(listed.QueueUrls) != 0 {
		t.Errorf("the account made at runtime holds %v after the reset, %v", listed.QueueUrls, err)
	}
}

// A request that names a resource of another account by its ARN is served
// by that account, for every service that takes an ARN in place of a name.
func TestAnARNReachesAnotherAccountsResource(t *testing.T) {
	srv := stratustest.Start(t)
	ctx := t.Context()
	a, b := inAccount(srv, accountA), inAccount(srv, accountB)
	arn := func(service, resource string) string {
		return "arn:aws:" + service + ":" + stratustest.Region + ":" + accountB + ":" + resource
	}

	t.Run("SecretsManager", func(t *testing.T) {
		created, err := b.secrets.CreateSecret(ctx, &secretsmanager.CreateSecretInput{Name: aws.String("shared"), SecretString: aws.String("of b")})
		if err != nil {
			t.Fatal(err)
		}
		got, err := a.secrets.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: created.ARN})
		if err != nil || aws.ToString(got.SecretString) != "of b" {
			t.Errorf("GetSecretValue by ARN from account A: %v, %v", aws.ToString(got.SecretString), err)
		}
		if _, err := a.secrets.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: aws.String("shared")}); err == nil {
			t.Error("account A reads account B's secret by its name")
		}
	})

	t.Run("Kinesis", func(t *testing.T) {
		streams := func(c aws.CredentialsProvider) *kinesis.Client {
			return kinesis.New(kinesis.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: c})
		}
		ka, kb := streams(stratustest.Credentials(accountA)), streams(stratustest.Credentials(accountB))
		if _, err := kb.CreateStream(ctx, &kinesis.CreateStreamInput{StreamName: aws.String("clicks"), ShardCount: aws.Int32(1)}); err != nil {
			t.Fatal(err)
		}
		if _, err := ka.PutRecord(ctx, &kinesis.PutRecordInput{StreamARN: aws.String(arn("kinesis", "stream/clicks")),
			PartitionKey: aws.String("k"), Data: []byte("from a")}); err != nil {
			t.Fatalf("PutRecord by stream ARN from account A: %v", err)
		}
		if _, err := ka.DescribeStreamSummary(ctx, &kinesis.DescribeStreamSummaryInput{StreamName: aws.String("clicks")}); err == nil {
			t.Error("account A sees account B's stream by its name")
		}
	})

	t.Run("SNS", func(t *testing.T) {
		topic, err := b.topics.CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String("news")})
		if err != nil {
			t.Fatal(err)
		}
		url := createQueue(t, b, "news-inbox")
		if _, err := b.topics.Subscribe(ctx, &sns.SubscribeInput{TopicArn: topic.TopicArn, Protocol: aws.String("sqs"),
			Endpoint: aws.String(queueARN(accountB, "news-inbox")), Attributes: map[string]string{"RawMessageDelivery": "true"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := a.topics.Publish(ctx, &sns.PublishInput{TopicArn: topic.TopicArn, Message: aws.String("from a")}); err != nil {
			t.Fatalf("Publish to account B's topic from account A: %v", err)
		}
		eventually(t, "the message", func() bool { return slices.Equal(bodies(t, b, url), []string{"from a"}) })
	})

	t.Run("StepFunctions", func(t *testing.T) {
		created, err := b.machines.CreateStateMachine(ctx, &sfn.CreateStateMachineInput{Name: aws.String("noop"),
			RoleArn:    aws.String("arn:aws:iam::" + accountB + ":role/r"),
			Definition: aws.String(`{"StartAt":"Done","States":{"Done":{"Type":"Pass","End":true}}}`)})
		if err != nil {
			t.Fatal(err)
		}
		started, err := a.machines.StartExecution(ctx, &sfn.StartExecutionInput{StateMachineArn: created.StateMachineArn})
		if err != nil {
			t.Fatalf("StartExecution of account B's state machine from account A: %v", err)
		}
		if out := waitExecution(t, a.machines, started.ExecutionArn); out.Status != sfntypes.ExecutionStatusSucceeded {
			t.Errorf("the execution %s", out.Status)
		}
		listed, err := b.machines.ListExecutions(ctx, &sfn.ListExecutionsInput{StateMachineArn: created.StateMachineArn})
		if err != nil || len(listed.Executions) != 1 {
			t.Errorf("account B's executions: %v, %v", listed, err)
		}
	})

	t.Run("EventBridge", func(t *testing.T) {
		url := createQueue(t, b, "bus-inbox")
		if _, err := b.bus.PutRule(ctx, &eventbridge.PutRuleInput{Name: aws.String("all"), EventPattern: aws.String(`{"source":["partner"]}`)}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.bus.PutTargets(ctx, &eventbridge.PutTargetsInput{Rule: aws.String("all"),
			Targets: []ebtypes.Target{{Id: aws.String("q"), Arn: aws.String(queueARN(accountB, "bus-inbox"))}}}); err != nil {
			t.Fatal(err)
		}
		out, err := a.bus.PutEvents(ctx, &eventbridge.PutEventsInput{Entries: []ebtypes.PutEventsRequestEntry{{
			EventBusName: aws.String(arn("events", "event-bus/default")),
			Source:       aws.String("partner"), DetailType: aws.String("hello"), Detail: aws.String(`{}`),
		}}})
		if err != nil || out.FailedEntryCount != 0 {
			t.Fatalf("PutEvents on account B's bus from account A: %v, %v", out, err)
		}
		eventually(t, "the event", func() bool { return len(bodies(t, b, url)) == 1 })
	})
}

// Two accounts each run a function of the same name, declared in the
// manifest with code named relative to it; one account invokes the other's
// by its ARN.
func TestAccountsRunFunctionsOfTheSameName(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "bootstrap")
	build := exec.Command("go", "build", "-o", bin, "../internal/lambda/testdata/bootstrap")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if msg, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building the bootstrap: %v\n%s", err, msg)
	}
	writeZip(t, filepath.Join(dir, "function.zip"), bin)
	manifestPath := filepath.Join(dir, "stratus.yaml")
	function := func(greeting string) string {
		return `
    lambda:
      functions:
        - name: greet
          runtime: provided.al2023
          handler: greet
          zipFile: function.zip
          environment:
            GREETING: ` + greeting
	}
	if err := os.WriteFile(manifestPath, []byte("accounts:\n  \""+accountA+"\":"+function("from a")+"\n  \""+accountB+"\":"+function("from b")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	srv := stratustest.Start(t, stratustest.WithManifestFile(manifestPath))
	functions := func(account string) *lambda.Client {
		return lambda.New(lambda.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: stratustest.Credentials(account)})
	}
	greeting := func(client *lambda.Client, name string) string {
		t.Helper()
		out, err := client.Invoke(t.Context(), &lambda.InvokeInput{FunctionName: aws.String(name), Payload: []byte(`{"name":"x"}`)})
		if err != nil {
			t.Fatalf("Invoke(%s): %v", name, err)
		}
		var got map[string]any
		if err := json.Unmarshal(out.Payload, &got); err != nil {
			t.Fatalf("Invoke(%s) = %s", name, out.Payload)
		}
		text, _ := got["greeting"].(string)
		return text
	}
	la, lb := functions(accountA), functions(accountB)
	if got := greeting(la, "greet"); got != "from a" {
		t.Errorf("account A's function says %q", got)
	}
	if got := greeting(lb, "greet"); got != "from b" {
		t.Errorf("account B's function says %q", got)
	}
	arnB := "arn:aws:lambda:" + stratustest.Region + ":" + accountB + ":function:greet"
	if got := greeting(la, arnB); got != "from b" {
		t.Errorf("account B's function, invoked by ARN from account A, says %q", got)
	}
	described, err := lb.GetFunction(t.Context(), &lambda.GetFunctionInput{FunctionName: aws.String("greet")})
	if err != nil || aws.ToString(described.Configuration.FunctionArn) != arnB {
		t.Errorf("GetFunction in account B: %v, %v", described, err)
	}
	// The code location of a function of another account than the default
	// is served under that account's control path.
	location := aws.ToString(described.Code.Location)
	if !strings.Contains(location, "/_stratus/accounts/"+accountB+"/lambda/code/greet/") {
		t.Fatalf("the code location: %s", location)
	}
	resp, err := http.Get(location)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Errorf("GET the code location: %v, %v", resp, err)
	}
	if resp != nil {
		_ = resp.Body.Close()
	}
}

// A state machine of one account publishes to a topic of another, and an
// S3 bucket notifies a topic of another account.
func TestStateMachineAndBucketPublishToAnotherAccountsTopic(t *testing.T) {
	srv := stratustest.Start(t)
	ctx := t.Context()
	a, b := inAccount(srv, accountA), inAccount(srv, accountB)
	topic, err := b.topics.CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String("alerts")})
	if err != nil {
		t.Fatal(err)
	}
	urlB := createQueue(t, b, "alerts-inbox")
	if _, err := b.topics.Subscribe(ctx, &sns.SubscribeInput{TopicArn: topic.TopicArn, Protocol: aws.String("sqs"),
		Endpoint: aws.String(queueARN(accountB, "alerts-inbox")), Attributes: map[string]string{"RawMessageDelivery": "true"}}); err != nil {
		t.Fatal(err)
	}

	definition := `{"StartAt":"Publish","States":{"Publish":{"Type":"Task","Resource":"arn:aws:states:::sns:publish",
		"Parameters":{"TopicArn":"` + aws.ToString(topic.TopicArn) + `","Message":"from the state machine"},"End":true}}}`
	created, err := a.machines.CreateStateMachine(ctx, &sfn.CreateStateMachineInput{
		Name: aws.String("alert"), RoleArn: aws.String("arn:aws:iam::" + accountA + ":role/r"), Definition: aws.String(definition)})
	if err != nil {
		t.Fatal(err)
	}
	started, err := a.machines.StartExecution(ctx, &sfn.StartExecutionInput{StateMachineArn: created.StateMachineArn})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitExecution(t, a.machines, started.ExecutionArn); out.Status != sfntypes.ExecutionStatusSucceeded {
		t.Fatalf("the execution %s: %s", out.Status, aws.ToString(out.Cause))
	}
	eventually(t, "the state machine's message", func() bool {
		return slices.Equal(bodies(t, b, urlB), []string{"from the state machine"})
	})

	if _, err := a.buckets.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("alerting"),
		CreateBucketConfiguration: &s3types.CreateBucketConfiguration{LocationConstraint: s3types.BucketLocationConstraint(stratustest.Region)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.buckets.PutBucketNotificationConfiguration(ctx, &s3.PutBucketNotificationConfigurationInput{
		Bucket: aws.String("alerting"),
		NotificationConfiguration: &s3types.NotificationConfiguration{TopicConfigurations: []s3types.TopicConfiguration{{
			TopicArn: topic.TopicArn, Events: []s3types.Event{"s3:ObjectCreated:*"},
		}}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.buckets.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("alerting"), Key: aws.String("k"), Body: strings.NewReader("v")}); err != nil {
		t.Fatal(err)
	}
	var got []string
	eventually(t, "the bucket's event", func() bool {
		got = append(got, bodies(t, b, urlB)...)
		return len(got) > 0
	})
	if !strings.Contains(strings.Join(got, "\n"), `"name":"alerting"`) {
		t.Errorf("the bucket's event: %v", got)
	}
}
