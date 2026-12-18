package server

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/stratus-emulator/stratus/internal/sfn"
)

func TestSDKErrorNames(t *testing.T) {
	tests := []struct{ prefix, code, want string }{
		{"DynamoDb", "ConditionalCheckFailedException", "DynamoDb.ConditionalCheckFailedException"},
		{"Sqs", "QueueDoesNotExist", "Sqs.QueueDoesNotExistException"},
		{"S3", "", "S3.S3Exception"},
	}
	for _, tt := range tests {
		var ie *sfn.IntegrationError
		if err := sdkError(tt.prefix, tt.code, "m"); !errors.As(err, &ie) || ie.Name != tt.want || ie.Cause != "m" {
			t.Errorf("sdkError(%s, %s) = %v, want %s", tt.prefix, tt.code, err, tt.want)
		}
	}
	code, msg := jsonErrorOf([]byte(`{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"gone"}`))
	if code != "QueueDoesNotExist" || msg != "gone" {
		t.Errorf("jsonErrorOf = %s, %s", code, msg)
	}
}

func TestPascalCaseKeys(t *testing.T) {
	got := string(pascalCaseKeys([]byte(`{"executions":[{"executionArn":"a","startDate":1.5}],"nextToken":"t"}`)))
	if got != `{"Executions":[{"ExecutionArn":"a","StartDate":1.5}],"NextToken":"t"}` {
		t.Errorf("got %s", got)
	}
}

func TestXMLToJSON(t *testing.T) {
	doc := `<?xml version="1.0"?><ListAllMyBucketsResult><Owner><ID>o</ID></Owner><Buckets>` +
		`<Bucket><Name>a</Name></Bucket><Bucket><Name>b</Name></Bucket></Buckets></ListAllMyBucketsResult>`
	v, err := xmlToJSON([]byte(doc), false)
	if err != nil {
		t.Fatal(err)
	}
	out, _ := json.Marshal(v)
	if string(out) != `{"Buckets":[{"Name":"a"},{"Name":"b"}],"Owner":{"ID":"o"}}` {
		t.Errorf("got %s", out)
	}
	doc = `<ListBucketResult><Name>r</Name><KeyCount>1</KeyCount><IsTruncated>false</IsTruncated>` +
		`<Contents><Key>123</Key><Size>5</Size></Contents></ListBucketResult>`
	v, err = xmlToJSON([]byte(doc), false)
	if err != nil {
		t.Fatal(err)
	}
	out, _ = json.Marshal(v)
	if string(out) != `{"Contents":[{"Key":"123","Size":5}],"IsTruncated":false,"KeyCount":1,"Name":"r"}` {
		t.Errorf("got %s", out)
	}
}
