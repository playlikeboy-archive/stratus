package lambda_test

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	awskinesis "github.com/aws/aws-sdk-go-v2/service/kinesis"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
)

// recorder is an RIE that records the records of each batch it gets and
// answers with what decide says.
type recorder struct {
	mu      sync.Mutex
	batches [][]map[string]any
}

func (rec *recorder) handler(decide func(records []map[string]any) string) func([]byte) (int, http.Header, string) {
	return func(payload []byte) (int, http.Header, string) {
		var event struct{ Records []map[string]any }
		_ = json.Unmarshal(payload, &event)
		rec.mu.Lock()
		rec.batches = append(rec.batches, event.Records)
		rec.mu.Unlock()
		return 200, nil, decide(event.Records)
	}
}

func (rec *recorder) records() []map[string]any {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	var out []map[string]any
	for _, b := range rec.batches {
		out = append(out, b...)
	}
	return out
}

func (rec *recorder) count() int { return len(rec.records()) }

func ok([]map[string]any) string { return `{}` }

func TestSDKQueueEventSource(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	queue, err := e.sqs.CreateQueue(ctx, &awssqs.CreateQueueInput{QueueName: aws.String("orders")})
	if err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	r := newRIE(t, rec.handler(ok))
	e.createEndpointFunction(t, "fn", r.URL)

	created, err := e.lambda.CreateEventSourceMapping(ctx, &awslambda.CreateEventSourceMappingInput{
		FunctionName: aws.String("fn"), EventSourceArn: aws.String("arn:aws:sqs:eu-central-1:000000000000:orders"), BatchSize: aws.Int32(5),
	})
	if err != nil {
		t.Fatalf("CreateEventSourceMapping: %v", err)
	}
	if aws.ToString(created.State) != "Enabled" || aws.ToInt32(created.BatchSize) != 5 ||
		aws.ToString(created.FunctionArn) != "arn:aws:lambda:eu-central-1:000000000000:function:fn" {
		t.Errorf("CreateEventSourceMapping = %+v", created)
	}
	_, err = e.lambda.CreateEventSourceMapping(ctx, &awslambda.CreateEventSourceMappingInput{
		FunctionName: aws.String("fn"), EventSourceArn: aws.String("arn:aws:sqs:eu-central-1:000000000000:orders"),
	})
	var conflict *types.ResourceConflictException
	if !errors.As(err, &conflict) {
		t.Errorf("a second mapping of the queue to the function: %v, want ResourceConflictException", err)
	}
	_, err = e.lambda.CreateEventSourceMapping(ctx, &awslambda.CreateEventSourceMappingInput{
		FunctionName: aws.String("fn"), EventSourceArn: aws.String("arn:aws:sqs:eu-central-1:000000000000:missing"),
	})
	var invalid *types.InvalidParameterValueException
	if !errors.As(err, &invalid) {
		t.Errorf("a mapping of a missing queue: %v, want InvalidParameterValueException", err)
	}

	for i := range 3 {
		if _, err := e.sqs.SendMessage(ctx, &awssqs.SendMessageInput{QueueUrl: queue.QueueUrl, MessageBody: aws.String(fmt.Sprintf("m%d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the three messages to reach the function", func() bool { return rec.count() >= 3 })
	first := rec.records()[0]
	if first["eventSource"] != "aws:sqs" || first["eventSourceARN"] != "arn:aws:sqs:eu-central-1:000000000000:orders" ||
		first["receiptHandle"] == "" || first["md5OfBody"] == "" || first["attributes"].(map[string]any)["ApproximateReceiveCount"] != "1" {
		t.Errorf("SQS record = %v", first)
	}
	eventually(t, "the handled messages to be deleted", func() bool {
		attrs, err := e.queues.Attributes("orders")
		return err == nil && attrs["ApproximateNumberOfMessages"] == "0" && attrs["ApproximateNumberOfMessagesNotVisible"] == "0"
	})

	// Disabled, the mapping reads nothing.
	if _, err := e.lambda.UpdateEventSourceMapping(ctx, &awslambda.UpdateEventSourceMappingInput{UUID: created.UUID, Enabled: aws.Bool(false)}); err != nil {
		t.Fatal(err)
	}
	got, err := e.lambda.GetEventSourceMapping(ctx, &awslambda.GetEventSourceMappingInput{UUID: created.UUID})
	if err != nil || aws.ToString(got.State) != "Disabled" {
		t.Fatalf("GetEventSourceMapping = %+v, %v", got, err)
	}
	if _, err := e.sqs.SendMessage(ctx, &awssqs.SendMessageInput{QueueUrl: queue.QueueUrl, MessageBody: aws.String("later")}); err != nil {
		t.Fatal(err)
	}
	list, err := e.lambda.ListEventSourceMappings(ctx, &awslambda.ListEventSourceMappingsInput{FunctionName: aws.String("fn")})
	if err != nil || len(list.EventSourceMappings) != 1 {
		t.Fatalf("ListEventSourceMappings = %+v, %v", list, err)
	}
	if attrs, _ := e.queues.Attributes("orders"); attrs["ApproximateNumberOfMessages"] != "1" {
		t.Errorf("a disabled mapping took the message: %v", attrs)
	}
	if _, err := e.lambda.UpdateEventSourceMapping(ctx, &awslambda.UpdateEventSourceMappingInput{UUID: created.UUID, Enabled: aws.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the message sent while disabled", func() bool { return rec.count() >= 4 })

	deleted, err := e.lambda.DeleteEventSourceMapping(ctx, &awslambda.DeleteEventSourceMappingInput{UUID: created.UUID})
	if err != nil || aws.ToString(deleted.State) != "Deleting" {
		t.Fatalf("DeleteEventSourceMapping = %+v, %v", deleted, err)
	}
	var notFound *types.ResourceNotFoundException
	if _, err := e.lambda.GetEventSourceMapping(ctx, &awslambda.GetEventSourceMappingInput{UUID: created.UUID}); !errors.As(err, &notFound) {
		t.Errorf("GetEventSourceMapping after delete: %v, want ResourceNotFoundException", err)
	}
}

func TestSDKQueueEventSourceFailuresReachTheDeadLetterQueue(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	if err := e.queues.CreateQueue("dlq", nil); err != nil {
		t.Fatal(err)
	}
	if err := e.queues.CreateQueue("jobs", map[string]string{
		"VisibilityTimeout": "1",
		"RedrivePolicy":     `{"deadLetterTargetArn":"arn:aws:sqs:eu-central-1:000000000000:dlq","maxReceiveCount":2}`,
	}); err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	r := newRIE(t, rec.handler(func(records []map[string]any) string {
		var failures []string
		for _, rcd := range records {
			if strings.HasPrefix(rcd["body"].(string), "bad") {
				failures = append(failures, fmt.Sprintf(`{"itemIdentifier":%q}`, rcd["messageId"]))
			}
		}
		return `{"batchItemFailures":[` + strings.Join(failures, ",") + `]}`
	}))
	e.createEndpointFunction(t, "fn", r.URL)
	if _, err := e.lambda.CreateEventSourceMapping(ctx, &awslambda.CreateEventSourceMappingInput{
		FunctionName: aws.String("fn"), EventSourceArn: aws.String("arn:aws:sqs:eu-central-1:000000000000:jobs"),
		FunctionResponseTypes: []types.FunctionResponseType{types.FunctionResponseTypeReportBatchItemFailures},
	}); err != nil {
		t.Fatal(err)
	}
	url := "/000000000000/jobs"
	for _, body := range []string{"good-1", "bad-1"} {
		if _, err := e.sqs.SendMessage(ctx, &awssqs.SendMessageInput{QueueUrl: aws.String(e.url + url), MessageBody: aws.String(body)}); err != nil {
			t.Fatal(err)
		}
	}
	dead := receiveMessage(t, e, "dlq")
	if dead.body != "bad-1" {
		t.Errorf("the dead-letter queue got %q, want bad-1", dead.body)
	}
	goods := 0
	for _, rcd := range rec.records() {
		if rcd["body"] == "good-1" {
			goods++
		}
	}
	if goods != 1 {
		t.Errorf("good-1 reached the function %d times, want once: a reported failure must not fail the rest", goods)
	}
}

func TestSDKFIFOQueueEventSourceKeepsGroupOrder(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	if err := e.queues.CreateQueue("orders.fifo", map[string]string{"FifoQueue": "true", "ContentBasedDeduplication": "true"}); err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	r := newRIE(t, rec.handler(ok))
	e.createEndpointFunction(t, "fn", r.URL)
	for i := range 6 {
		group := []string{"a", "b"}[i%2]
		if _, err := e.sqs.SendMessage(ctx, &awssqs.SendMessageInput{QueueUrl: aws.String(e.url + "/000000000000/orders.fifo"),
			MessageBody: aws.String(fmt.Sprintf("%s%d", group, i)), MessageGroupId: aws.String(group)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.lambda.CreateEventSourceMapping(ctx, &awslambda.CreateEventSourceMappingInput{
		FunctionName: aws.String("fn"), EventSourceArn: aws.String("arn:aws:sqs:eu-central-1:000000000000:orders.fifo"), BatchSize: aws.Int32(2),
	}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the six messages", func() bool { return rec.count() >= 6 })
	order := map[string][]string{}
	for _, rcd := range rec.records() {
		attrs := rcd["attributes"].(map[string]any)
		order[attrs["MessageGroupId"].(string)] = append(order[attrs["MessageGroupId"].(string)], rcd["body"].(string))
	}
	if strings.Join(order["a"], ",") != "a0,a2,a4" || strings.Join(order["b"], ",") != "b1,b3,b5" {
		t.Errorf("groups reached the function as %v, want each in order", order)
	}
}

func TestSDKKinesisEventSource(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	kc := awskinesis.New(awskinesis.Options{Region: identity.Region, BaseEndpoint: aws.String(e.url), Credentials: creds()})
	if _, err := kc.CreateStream(ctx, &awskinesis.CreateStreamInput{StreamName: aws.String("events"), ShardCount: aws.Int32(2)}); err != nil {
		t.Fatal(err)
	}
	put := func(pk, data string) {
		t.Helper()
		if _, err := kc.PutRecord(ctx, &awskinesis.PutRecordInput{StreamName: aws.String("events"), PartitionKey: aws.String(pk), Data: []byte(data)}); err != nil {
			t.Fatal(err)
		}
	}
	put("k1", "before")
	var failOnce sync.Once
	rec := &recorder{}
	r := newRIE(t, rec.handler(func(records []map[string]any) string {
		failed := false
		for _, rcd := range records {
			data, _ := base64.StdEncoding.DecodeString(rcd["kinesis"].(map[string]any)["data"].(string))
			if string(data) == "flaky" {
				failOnce.Do(func() { failed = true })
			}
		}
		if failed {
			return `{"errorType":"Flaky","errorMessage":"first time"}`
		}
		return `{}`
	}))
	e.createEndpointFunction(t, "fn", r.URL)
	if _, err := e.lambda.CreateEventSourceMapping(ctx, &awslambda.CreateEventSourceMappingInput{
		FunctionName: aws.String("fn"), EventSourceArn: aws.String("arn:aws:kinesis:eu-central-1:000000000000:stream/events"),
		StartingPosition: types.EventSourcePositionLatest, BatchSize: aws.Int32(10),
	}); err != nil {
		t.Fatalf("CreateEventSourceMapping: %v", err)
	}
	for i := range 5 {
		put("k1", fmt.Sprintf("r%d", i))
	}
	put("k1", "flaky")
	put("k1", "after")
	var datas []string
	// A batch is recorded before it is answered: wait for the retry of
	// the failed one and for the last record.
	eventually(t, "the records written after the mapping", func() bool {
		datas = datas[:0]
		for _, rcd := range rec.records() {
			data, _ := base64.StdEncoding.DecodeString(rcd["kinesis"].(map[string]any)["data"].(string))
			datas = append(datas, string(data))
		}
		joined := strings.Join(datas, ",")
		return strings.Count(joined, "flaky") >= 2 && strings.HasSuffix(joined, "after")
	})
	joined := strings.Join(datas, ",")
	if strings.Contains(joined, "before") {
		t.Errorf("LATEST read a record written before the mapping: %s", joined)
	}
	// The failed batch was retried until it succeeded: in order, each
	// record of it at least twice, none lost.
	if !strings.HasPrefix(joined, "r0,r1,r2,r3,r4,flaky") || !strings.HasSuffix(joined, "after") || strings.Count(joined, "flaky") != 2 {
		t.Errorf("records reached the function as %s", joined)
	}
	first := rec.records()[0]
	if first["eventSource"] != "aws:kinesis" || first["eventName"] != "aws:kinesis:record" || first["eventSourceARN"] != "arn:aws:kinesis:eu-central-1:000000000000:stream/events" ||
		!strings.HasPrefix(first["eventID"].(string), "shardId-") || first["kinesis"].(map[string]any)["partitionKey"] != "k1" {
		t.Errorf("Kinesis record = %v", first)
	}
}

func TestSDKStreamGivesUpAfterMaximumRetryAttempts(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	if err := e.queues.CreateQueue("failures", nil); err != nil {
		t.Fatal(err)
	}
	if err := e.streams.CreateStream("events", 1); err != nil {
		t.Fatal(err)
	}
	kc := awskinesis.New(awskinesis.Options{Region: identity.Region, BaseEndpoint: aws.String(e.url), Credentials: creds()})
	rec := &recorder{}
	r := newRIE(t, rec.handler(func(records []map[string]any) string {
		for _, rcd := range records {
			data, _ := base64.StdEncoding.DecodeString(rcd["kinesis"].(map[string]any)["data"].(string))
			if string(data) == "poison" {
				return `{"errorType":"Poison","errorMessage":"never"}`
			}
		}
		return `{}`
	}))
	e.createEndpointFunction(t, "fn", r.URL)
	if _, err := e.lambda.CreateEventSourceMapping(ctx, &awslambda.CreateEventSourceMappingInput{
		FunctionName: aws.String("fn"), EventSourceArn: aws.String("arn:aws:kinesis:eu-central-1:000000000000:stream/events"),
		StartingPosition: types.EventSourcePositionTrimHorizon, MaximumRetryAttempts: aws.Int32(1), BisectBatchOnFunctionError: aws.Bool(true),
		DestinationConfig: &types.DestinationConfig{OnFailure: &types.OnFailure{Destination: aws.String("arn:aws:sqs:eu-central-1:000000000000:failures")}},
	}); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{"a", "poison", "b"} {
		if _, err := kc.PutRecord(ctx, &awskinesis.PutRecordInput{StreamName: aws.String("events"), PartitionKey: aws.String("p"), Data: []byte(d)}); err != nil {
			t.Fatal(err)
		}
	}
	failure := receiveOne(t, e, "failures")
	var record struct {
		RequestContext   struct{ Condition string } `json:"requestContext"`
		KinesisBatchInfo struct {
			BatchSize int    `json:"batchSize"`
			ShardID   string `json:"shardId"`
		}
	}
	if err := json.Unmarshal([]byte(failure), &record); err != nil || record.RequestContext.Condition != "RetryAttemptsExhausted" ||
		record.KinesisBatchInfo.BatchSize != 1 || record.KinesisBatchInfo.ShardID == "" {
		t.Errorf("on-failure record = %s, %v", failure, err)
	}
	eventually(t, "the record after the poison one", func() bool {
		for _, rcd := range rec.records() {
			data, _ := base64.StdEncoding.DecodeString(rcd["kinesis"].(map[string]any)["data"].(string))
			if string(data) == "b" {
				return true
			}
		}
		return false
	})
}

func TestSDKDynamoDBEventSource(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	dc := awsddb.New(awsddb.Options{Region: identity.Region, BaseEndpoint: aws.String(e.url), Credentials: creds()})
	table, err := dc.CreateTable(ctx, &awsddb.CreateTableInput{
		TableName:            aws.String("orders"),
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
		BillingMode:          ddbtypes.BillingModePayPerRequest,
		StreamSpecification:  &ddbtypes.StreamSpecification{StreamEnabled: aws.Bool(true), StreamViewType: ddbtypes.StreamViewTypeNewAndOldImages},
	})
	if err != nil {
		t.Fatal(err)
	}
	streamARN := aws.ToString(table.TableDescription.LatestStreamArn)
	rec := &recorder{}
	r := newRIE(t, rec.handler(ok))
	e.createEndpointFunction(t, "fn", r.URL)
	if _, err := e.lambda.CreateEventSourceMapping(ctx, &awslambda.CreateEventSourceMappingInput{
		FunctionName: aws.String("fn"), EventSourceArn: aws.String(streamARN), StartingPosition: types.EventSourcePositionTrimHorizon,
	}); err != nil {
		t.Fatalf("CreateEventSourceMapping: %v", err)
	}
	item := func(status string) map[string]ddbtypes.AttributeValue {
		return map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: "o1"}, "status": &ddbtypes.AttributeValueMemberS{Value: status}}
	}
	for _, s := range []string{"new", "paid"} {
		if _, err := dc.PutItem(ctx, &awsddb.PutItemInput{TableName: aws.String("orders"), Item: item(s)}); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "both changes", func() bool { return rec.count() >= 2 })
	records := rec.records()
	if records[0]["eventName"] != "INSERT" || records[1]["eventName"] != "MODIFY" || records[0]["eventSource"] != "aws:dynamodb" ||
		records[0]["eventSourceARN"] != streamARN {
		t.Fatalf("DynamoDB records = %v", records)
	}
	image := records[1]["dynamodb"].(map[string]any)["NewImage"].(map[string]any)
	if image["status"].(map[string]any)["S"] != "paid" {
		t.Errorf("NewImage = %v", image)
	}
}
