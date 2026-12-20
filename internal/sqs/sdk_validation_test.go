package sqs_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/sqs"
)

func TestSDKSendMessageRejectsCharactersOutsideTheAllowedSet(t *testing.T) {
	c := newSDKClient(t)
	url := createQueue(t, c, "jobs", nil)

	for _, body := range []string{"bell \x07", "nul \x00", "\uFFFE", "\uFFFF"} {
		_, err := c.SendMessage(t.Context(), &awssqs.SendMessageInput{QueueUrl: url, MessageBody: aws.String(body)})
		var invalid *types.InvalidMessageContents
		if !errors.As(err, &invalid) {
			t.Fatalf("SendMessage(%q): %v, want *types.InvalidMessageContents", body, err)
		}
	}
	for _, body := range []string{"tab\t, newline\n, return\r", "zażółć \U0001F600 \uE000 \uFFFD"} {
		if _, err := c.SendMessage(t.Context(), &awssqs.SendMessageInput{QueueUrl: url, MessageBody: aws.String(body)}); err != nil {
			t.Fatalf("SendMessage(%q): %v", body, err)
		}
	}

	out, err := c.SendMessageBatch(t.Context(), &awssqs.SendMessageBatchInput{
		QueueUrl: url,
		Entries: []types.SendMessageBatchRequestEntry{
			{Id: aws.String("ok"), MessageBody: aws.String("fine")},
			{Id: aws.String("bad"), MessageBody: aws.String("escape \x1b[0m")},
		},
	})
	if err != nil {
		t.Fatalf("SendMessageBatch: %v", err)
	}
	if len(out.Successful) != 1 || len(out.Failed) != 1 {
		t.Fatalf("successful = %d, failed = %d, want 1 and 1", len(out.Successful), len(out.Failed))
	}
	if f := out.Failed[0]; aws.ToString(f.Id) != "bad" || aws.ToString(f.Code) != "InvalidMessageContents" || !f.SenderFault {
		t.Fatalf("failed entry = %+v", f)
	}
}

func TestSDKReceiptHandles(t *testing.T) {
	c := newSDKClient(t)
	jobs := createQueue(t, c, "jobs", nil)
	other := createQueue(t, c, "other", nil)
	for _, q := range []*string{jobs, other} {
		if _, err := c.SendMessage(t.Context(), &awssqs.SendMessageInput{QueueUrl: q, MessageBody: aws.String("m")}); err != nil {
			t.Fatal(err)
		}
	}
	receive := func(q *string) string {
		t.Helper()
		got, err := c.ReceiveMessage(t.Context(), &awssqs.ReceiveMessageInput{QueueUrl: q})
		if err != nil || len(got.Messages) != 1 {
			t.Fatalf("ReceiveMessage: %v, %v", got, err)
		}
		return aws.ToString(got.Messages[0].ReceiptHandle)
	}
	stale := receive(jobs)
	if _, err := c.ChangeMessageVisibility(t.Context(), &awssqs.ChangeMessageVisibilityInput{
		QueueUrl: jobs, ReceiptHandle: aws.String(stale), VisibilityTimeout: 0,
	}); err != nil {
		t.Fatal(err)
	}
	current := receive(jobs) // a new handle supersedes the first
	foreign := receive(other)

	var invalid *types.ReceiptHandleIsInvalid
	for _, handle := range []string{"made-up", foreign} {
		_, err := c.DeleteMessage(t.Context(), &awssqs.DeleteMessageInput{QueueUrl: jobs, ReceiptHandle: aws.String(handle)})
		if !errors.As(err, &invalid) {
			t.Fatalf("DeleteMessage(%q): %v, want *types.ReceiptHandleIsInvalid", handle, err)
		}
		_, err = c.ChangeMessageVisibility(t.Context(), &awssqs.ChangeMessageVisibilityInput{
			QueueUrl: jobs, ReceiptHandle: aws.String(handle), VisibilityTimeout: 10,
		})
		if !errors.As(err, &invalid) {
			t.Fatalf("ChangeMessageVisibility(%q): %v, want *types.ReceiptHandleIsInvalid", handle, err)
		}
	}
	del, err := c.DeleteMessageBatch(t.Context(), &awssqs.DeleteMessageBatchInput{
		QueueUrl: jobs,
		Entries:  []types.DeleteMessageBatchRequestEntry{{Id: aws.String("x"), ReceiptHandle: aws.String("made-up")}},
	})
	if err != nil || len(del.Failed) != 1 || aws.ToString(del.Failed[0].Code) != "ReceiptHandleIsInvalid" {
		t.Fatalf("DeleteMessageBatch: %+v, %v", del, err)
	}

	// A stale handle this queue issued is accepted and deletes nothing.
	if _, err := c.DeleteMessage(t.Context(), &awssqs.DeleteMessageInput{QueueUrl: jobs, ReceiptHandle: aws.String(stale)}); err != nil {
		t.Fatalf("DeleteMessage(stale): %v", err)
	}
	attrs, err := c.GetQueueAttributes(t.Context(), &awssqs.GetQueueAttributesInput{
		QueueUrl: jobs, AttributeNames: []types.QueueAttributeName{"ApproximateNumberOfMessagesNotVisible"},
	})
	if err != nil || attrs.Attributes["ApproximateNumberOfMessagesNotVisible"] != "1" {
		t.Fatalf("after a stale delete: %v, %v", attrs, err)
	}
	if _, err := c.DeleteMessage(t.Context(), &awssqs.DeleteMessageInput{QueueUrl: jobs, ReceiptHandle: aws.String(current)}); err != nil {
		t.Fatalf("DeleteMessage(current): %v", err)
	}
}

func TestSDKGetQueueAttributesRejectsUnknownNames(t *testing.T) {
	c := newSDKClient(t)
	url := createQueue(t, c, "jobs", nil)

	_, err := c.GetQueueAttributes(t.Context(), &awssqs.GetQueueAttributesInput{
		QueueUrl: url, AttributeNames: []types.QueueAttributeName{"VisibilityTimeout", "NoSuchAttribute"},
	})
	var invalid *types.InvalidAttributeName
	if !errors.As(err, &invalid) {
		t.Fatalf("GetQueueAttributes: %v, want *types.InvalidAttributeName", err)
	}
	// A FIFO attribute of a standard queue is a known name with no value.
	out, err := c.GetQueueAttributes(t.Context(), &awssqs.GetQueueAttributesInput{
		QueueUrl: url, AttributeNames: []types.QueueAttributeName{"VisibilityTimeout", "FifoQueue"},
	})
	if err != nil || len(out.Attributes) != 1 || out.Attributes["VisibilityTimeout"] != "30" {
		t.Fatalf("GetQueueAttributes: %v, %v", out, err)
	}
}

func TestQueryProtocolValidationErrors(t *testing.T) {
	svc := sqs.New(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}, clock.System{})
	srv := httptest.NewServer(gateway.New(svc))
	t.Cleanup(srv.Close)
	if err := svc.CreateQueue("jobs", nil); err != nil {
		t.Fatal(err)
	}
	queueURL := srv.URL + "/000000000000/jobs"

	status, body := queryCall(t, srv, "/", url.Values{"Action": {"SendMessage"}, "QueueUrl": {queueURL}, "MessageBody": {"a\x01b"}})
	wantContains(t, body, "<Code>InvalidMessageContents</Code>")
	if status != http.StatusBadRequest {
		t.Fatalf("SendMessage status = %d", status)
	}
	_, body = queryCall(t, srv, "/", url.Values{
		"Action": {"SendMessageBatch"}, "QueueUrl": {queueURL},
		"SendMessageBatchRequestEntry.1.Id": {"bad"}, "SendMessageBatchRequestEntry.1.MessageBody": {"\x02"},
	})
	wantContains(t, body, "<BatchResultErrorEntry>", "<Id>bad</Id>", "<Code>InvalidMessageContents</Code>", "<SenderFault>true</SenderFault>")

	status, body = queryCall(t, srv, "/", url.Values{"Action": {"GetQueueAttributes"}, "QueueUrl": {queueURL}, "AttributeName.1": {"Bogus"}})
	wantContains(t, body, "<Code>InvalidAttributeName</Code>")
	if status != http.StatusBadRequest {
		t.Fatalf("GetQueueAttributes status = %d", status)
	}
}
