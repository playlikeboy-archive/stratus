package stratustest_test

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/stratus-emulator/stratus/stratustest"
)

const integrationsManifest = `
sqs:
  queues:
    - name: jobs
kinesis:
  streams:
    - name: clicks
      shards: 1
s3:
  buckets:
    - name: reports
dynamodb:
  tables:
    - name: counters
      partitionKey: {name: id}
`

// runMachine creates a machine and runs one execution of it to its end.
func runMachine(t *testing.T, client *sfn.Client, name, definition, input string) *sfn.DescribeExecutionOutput {
	t.Helper()
	created, err := client.CreateStateMachine(t.Context(), &sfn.CreateStateMachineInput{
		Name: aws.String(name), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"), Definition: aws.String(definition),
	})
	if err != nil {
		t.Fatalf("CreateStateMachine %s: %v", name, err)
	}
	started, err := client.StartExecution(t.Context(), &sfn.StartExecutionInput{
		StateMachineArn: created.StateMachineArn, Input: aws.String(input),
	})
	if err != nil {
		t.Fatal(err)
	}
	return waitExecution(t, client, started.ExecutionArn)
}

func TestDynamoDBIntegrations(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(integrationsManifest))
	machines := sfnClient(srv)
	out := runMachine(t, machines, "counter", `{
	  "StartAt": "Put",
	  "States": {
	    "Put": {"Type": "Task", "Resource": "arn:aws:states:::dynamodb:putItem",
	      "Parameters": {"TableName": "counters", "Item": {"id": {"S.$": "$.id"}, "n": {"N": "1"}}},
	      "ResultPath": null, "Next": "Bump"},
	    "Bump": {"Type": "Task", "Resource": "arn:aws:states:::dynamodb:updateItem",
	      "Parameters": {"TableName": "counters", "Key": {"id": {"S.$": "$.id"}},
	        "UpdateExpression": "ADD n :one", "ExpressionAttributeValues": {":one": {"N": "41"}}, "ReturnValues": "UPDATED_NEW"},
	      "ResultSelector": {"n.$": "$.Attributes.n.N"}, "ResultPath": "$.bumped", "Next": "Get"},
	    "Get": {"Type": "Task", "Resource": "arn:aws:states:::dynamodb:getItem",
	      "Parameters": {"TableName": "counters", "Key": {"id": {"S.$": "$.id"}}},
	      "ResultSelector": {"n.$": "$.Item.n.N"}, "ResultPath": "$.got", "Next": "Guard"},
	    "Guard": {"Type": "Task", "Resource": "arn:aws:states:::dynamodb:putItem",
	      "Parameters": {"TableName": "counters", "Item": {"id": {"S.$": "$.id"}}, "ConditionExpression": "attribute_not_exists(id)"},
	      "Catch": [{"ErrorEquals": ["DynamoDB.ConditionalCheckFailedException"], "ResultPath": "$.guard", "Next": "Delete"}],
	      "Next": "Delete"},
	    "Delete": {"Type": "Task", "Resource": "arn:aws:states:::dynamodb:deleteItem",
	      "Parameters": {"TableName": "counters", "Key": {"id": {"S.$": "$.id"}}}, "ResultPath": null, "End": true}
	  }
	}`, `{"id":"c1"}`)
	if out.Status != sfntypes.ExecutionStatusSucceeded {
		t.Fatalf("status = %s (%s: %s)", out.Status, aws.ToString(out.Error), aws.ToString(out.Cause))
	}
	var got struct {
		Bumped struct{ N string }
		Got    struct{ N string }
		Guard  struct{ Error string }
	}
	if err := json.Unmarshal([]byte(aws.ToString(out.Output)), &got); err != nil {
		t.Fatal(err)
	}
	if got.Bumped.N != "42" || got.Got.N != "42" || got.Guard.Error != "DynamoDB.ConditionalCheckFailedException" {
		t.Errorf("output = %s", aws.ToString(out.Output))
	}
	tables := dynamodb.New(dynamodb.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	item, err := tables.GetItem(t.Context(), &dynamodb.GetItemInput{
		TableName: aws.String("counters"), Key: map[string]types.AttributeValue{"id": &types.AttributeValueMemberS{Value: "c1"}},
	})
	if err != nil || item.Item != nil {
		t.Errorf("the item is still there: %v, %v", item.Item, err)
	}
}

func TestAWSSDKIntegrations(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(integrationsManifest))
	machines := sfnClient(srv)
	queueURL := aws.ToString(queueURL(t, newClient(srv), "jobs"))
	out := runMachine(t, machines, "sdk", `{
	  "StartAt": "Send",
	  "States": {
	    "Send": {"Type": "Task", "Resource": "arn:aws:states:::aws-sdk:sqs:sendMessage",
	      "Parameters": {"QueueUrl.$": "$.queue", "MessageBody": "hello"}, "ResultSelector": {"id.$": "$.MessageId"},
	      "ResultPath": "$.sent", "Next": "Receive"},
	    "Receive": {"Type": "Task", "Resource": "arn:aws:states:::aws-sdk:sqs:receiveMessage",
	      "Parameters": {"QueueUrl.$": "$.queue"}, "ResultSelector": {"body.$": "$.Messages[0].Body"},
	      "ResultPath": "$.received", "Next": "Put"},
	    "Put": {"Type": "Task", "Resource": "arn:aws:states:::aws-sdk:dynamodb:putItem",
	      "Parameters": {"TableName": "counters", "Item": {"id": {"S": "k"}}, "ConditionExpression": "attribute_exists(id)"},
	      "Catch": [{"ErrorEquals": ["DynamoDb.ConditionalCheckFailedException"], "ResultPath": "$.putError", "Next": "Record"}],
	      "Next": "Record"},
	    "Record": {"Type": "Task", "Resource": "arn:aws:states:::aws-sdk:kinesis:putRecord",
	      "Parameters": {"StreamName": "clicks", "PartitionKey": "p", "Data": "aGk="},
	      "ResultSelector": {"shard.$": "$.ShardId"}, "ResultPath": "$.record", "Next": "Upload"},
	    "Upload": {"Type": "Task", "Resource": "arn:aws:states:::aws-sdk:s3:putObject",
	      "Parameters": {"Bucket": "reports", "Key": "daily/1.json", "Body.$": "$.received", "ContentType": "application/json"},
	      "ResultPath": null, "Next": "Download"},
	    "Download": {"Type": "Task", "Resource": "arn:aws:states:::aws-sdk:s3:getObject",
	      "Parameters": {"Bucket": "reports", "Key": "daily/1.json"},
	      "ResultSelector": {"body.$": "States.StringToJson($.Body)", "type.$": "$.ContentType"}, "ResultPath": "$.downloaded", "Next": "List"},
	    "List": {"Type": "Task", "Resource": "arn:aws:states:::aws-sdk:s3:listObjectsV2",
	      "Parameters": {"Bucket": "reports", "Prefix": "daily/"},
	      "ResultSelector": {"keys.$": "$.Contents[0].Key", "count.$": "$.KeyCount"}, "ResultPath": "$.listed", "Next": "Missing"},
	    "Missing": {"Type": "Task", "Resource": "arn:aws:states:::aws-sdk:s3:getObject",
	      "Parameters": {"Bucket": "reports", "Key": "nope"},
	      "Catch": [{"ErrorEquals": ["S3.NoSuchKeyException"], "ResultPath": "$.missing", "Next": "Machines"}],
	      "Next": "Machines"},
	    "Machines": {"Type": "Task", "Resource": "arn:aws:states:::aws-sdk:sfn:listStateMachines",
	      "Parameters": {}, "ResultSelector": {"name.$": "$.StateMachines[0].Name"}, "ResultPath": "$.machines", "Next": "Unknown"},
	    "Unknown": {"Type": "Task", "Resource": "arn:aws:states:::aws-sdk:sqs:getQueueUrl",
	      "Parameters": {"QueueName": "nope"},
	      "Catch": [{"ErrorEquals": ["Sqs.QueueDoesNotExistException"], "ResultPath": "$.unknown", "Next": "Done"}],
	      "Next": "Done"},
	    "Done": {"Type": "Succeed"}
	  }
	}`, `{"queue":"`+queueURL+`"}`)
	if out.Status != sfntypes.ExecutionStatusSucceeded {
		t.Fatalf("status = %s (%s: %s)", out.Status, aws.ToString(out.Error), aws.ToString(out.Cause))
	}
	output := aws.ToString(out.Output)
	for _, want := range []string{
		`"received":{"body":"hello"}`,
		`"putError":{"Cause":`, `"Error":"DynamoDb.ConditionalCheckFailedException"`,
		`"record":{"shard":"shardId-000000000000"}`,
		`"downloaded":{"body":{"body":"hello"},"type":"application/json"}`,
		`"listed":{"count":1,"keys":"daily/1.json"}`,
		`"Error":"S3.NoSuchKeyException"`,
		`"machines":{"name":"sdk"}`,
		`"Error":"Sqs.QueueDoesNotExistException"`,
	} {
		if !strings.Contains(output, want) {
			t.Errorf("output lacks %s:\n%s", want, output)
		}
	}
	streams := kinesis.New(kinesis.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	desc, err := streams.DescribeStream(t.Context(), &kinesis.DescribeStreamInput{StreamName: aws.String("clicks")})
	if err != nil {
		t.Fatal(err)
	}
	it, err := streams.GetShardIterator(t.Context(), &kinesis.GetShardIteratorInput{
		StreamName: aws.String("clicks"), ShardId: desc.StreamDescription.Shards[0].ShardId, ShardIteratorType: "TRIM_HORIZON",
	})
	if err != nil {
		t.Fatal(err)
	}
	recs, err := streams.GetRecords(t.Context(), &kinesis.GetRecordsInput{ShardIterator: it.ShardIterator})
	if err != nil || len(recs.Records) != 1 || string(recs.Records[0].Data) != "hi" {
		t.Errorf("records = %+v, %v", recs, err)
	}
	objects := s3.New(s3.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials(), UsePathStyle: true})
	obj, err := objects.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("reports"), Key: aws.String("daily/1.json")})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(obj.Body)
	if string(body) != `{"body":"hello"}` {
		t.Errorf("object = %s", body)
	}
}

func TestNestedExecutions(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(integrationsManifest))
	machines := sfnClient(srv)
	child, err := machines.CreateStateMachine(t.Context(), &sfn.CreateStateMachineInput{
		Name: aws.String("child"), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"),
		Definition: aws.String(`{"StartAt":"C","States":{"C":{"Type":"Choice","Choices":[{"And":[{"Variable":"$.fail","IsPresent":true},{"Variable":"$.fail","BooleanEquals":true}],"Next":"F"}],"Default":"P"},
		  "P":{"Type":"Pass","Parameters":{"doubled.$":"States.MathAdd($.n, $.n)"},"End":true},
		  "F":{"Type":"Fail","Error":"ChildFailed","Cause":"asked to"}}}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	out := runMachine(t, machines, "parent", `{
	  "StartAt": "Fire",
	  "States": {
	    "Fire": {"Type": "Task", "Resource": "arn:aws:states:::states:startExecution",
	      "Parameters": {"StateMachineArn.$": "$.child", "Input": {"n": 1}}, "ResultSelector": {"arn.$": "$.ExecutionArn"},
	      "ResultPath": "$.fired", "Next": "Sync"},
	    "Sync": {"Type": "Task", "Resource": "arn:aws:states:::states:startExecution.sync",
	      "Parameters": {"StateMachineArn.$": "$.child", "Input": {"n": 2}}, "ResultSelector": {"out.$": "$.Output", "status.$": "$.Status"},
	      "ResultPath": "$.sync", "Next": "Sync2"},
	    "Sync2": {"Type": "Task", "Resource": "arn:aws:states:::states:startExecution.sync:2",
	      "Parameters": {"StateMachineArn.$": "$.child", "Name": "named", "Input": {"n": 3}}, "ResultSelector": {"out.$": "$.Output.doubled"},
	      "ResultPath": "$.sync2", "Next": "Failing"},
	    "Failing": {"Type": "Task", "Resource": "arn:aws:states:::states:startExecution.sync:2",
	      "Parameters": {"StateMachineArn.$": "$.child", "Input": {"fail": true}},
	      "Catch": [{"ErrorEquals": ["States.TaskFailed"], "ResultPath": "$.failed", "Next": "Done"}], "Next": "Done"},
	    "Done": {"Type": "Succeed"}
	  }
	}`, `{"child":"`+aws.ToString(child.StateMachineArn)+`"}`)
	if out.Status != sfntypes.ExecutionStatusSucceeded {
		t.Fatalf("status = %s (%s: %s)", out.Status, aws.ToString(out.Error), aws.ToString(out.Cause))
	}
	var got struct {
		Fired  struct{ Arn string }
		Sync   struct{ Out, Status string }
		Sync2  struct{ Out int }
		Failed struct{ Error, Cause string }
	}
	if err := json.Unmarshal([]byte(aws.ToString(out.Output)), &got); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got.Fired.Arn, ":execution:child:") || got.Sync.Out != `{"doubled":4}` || got.Sync.Status != "SUCCEEDED" ||
		got.Sync2.Out != 6 || got.Failed.Error != "States.TaskFailed" || !strings.Contains(got.Failed.Cause, `"Error":"ChildFailed"`) {
		t.Errorf("output = %s", aws.ToString(out.Output))
	}
	list, err := machines.ListExecutions(t.Context(), &sfn.ListExecutionsInput{StateMachineArn: child.StateMachineArn})
	if err != nil || len(list.Executions) != 4 {
		t.Errorf("child executions = %d, %v; want 4", len(list.Executions), err)
	}
}

func TestJSONataWorkflowWithDynamoDB(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(integrationsManifest))
	out := runMachine(t, sfnClient(srv), "jsonata", `{
	  "QueryLanguage": "JSONata",
	  "StartAt": "Save",
	  "States": {
	    "Save": {"Type": "Map", "Items": "{% $states.input.ids %}", "MaxConcurrency": 2,
	      "ItemProcessor": {"StartAt": "Put", "States": {"Put": {"Type": "Task",
	        "Resource": "arn:aws:states:::dynamodb:putItem",
	        "Arguments": {"TableName": "counters", "Item": {"id": {"S": "{% $states.input %}"}, "hash": {"S": "{% $hash($states.input, 'MD5') %}"}}},
	        "End": true}}},
	      "Assign": {"saved": "{% $count($states.result) %}"}, "Output": "{% $states.input %}", "Next": "Read"},
	    "Read": {"Type": "Task", "Resource": "arn:aws:states:::aws-sdk:dynamodb:getItem",
	      "Arguments": {"TableName": "counters", "Key": {"id": {"S": "{% $states.input.ids[0] %}"}}},
	      "Output": {"saved": "{% $saved %}", "hash": "{% $states.result.Item.hash.S %}"}, "End": true}
	  }
	}`, `{"ids":["a","b","c"]}`)
	if out.Status != sfntypes.ExecutionStatusSucceeded {
		t.Fatalf("status = %s (%s: %s)", out.Status, aws.ToString(out.Error), aws.ToString(out.Cause))
	}
	if got := aws.ToString(out.Output); got != `{"hash":"0cc175b9c0f1b6a831c399e269772661","saved":3}` {
		t.Errorf("output = %s", got)
	}
}
