package sqs_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/sqs"
)

func policyOf(t *testing.T, c *awssqs.Client, queueURL *string) map[string]any {
	t.Helper()
	out, err := c.GetQueueAttributes(t.Context(), &awssqs.GetQueueAttributesInput{
		QueueUrl: queueURL, AttributeNames: []types.QueueAttributeName{types.QueueAttributeNamePolicy},
	})
	if err != nil {
		t.Fatalf("GetQueueAttributes: %v", err)
	}
	raw, ok := out.Attributes["Policy"]
	if !ok {
		return nil
	}
	var policy map[string]any
	if err := json.Unmarshal([]byte(raw), &policy); err != nil {
		t.Fatalf("Policy is not JSON: %v: %s", err, raw)
	}
	return policy
}

func wantSQSCode(t *testing.T, err error, code string) {
	t.Helper()
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) || apiErr.ErrorCode() != code {
		t.Fatalf("err = %v, want %s", err, code)
	}
}

func TestSDKAddAndRemovePermission(t *testing.T) {
	c := newSDKClient(t)
	ctx := t.Context()
	queueURL := createQueue(t, c, "perm", nil)
	if p := policyOf(t, c, queueURL); p != nil {
		t.Fatalf("a new queue has the policy %v", p)
	}

	if _, err := c.AddPermission(ctx, &awssqs.AddPermissionInput{
		QueueUrl: queueURL, Label: aws.String("send"),
		AWSAccountIds: []string{"111122223333", "444455556666"}, Actions: []string{"SendMessage", "GetQueueUrl"},
	}); err != nil {
		t.Fatalf("AddPermission: %v", err)
	}
	if _, err := c.AddPermission(ctx, &awssqs.AddPermissionInput{
		QueueUrl: queueURL, Label: aws.String("all"), AWSAccountIds: []string{"111122223333"}, Actions: []string{"*"},
	}); err != nil {
		t.Fatalf("AddPermission: %v", err)
	}
	policy := policyOf(t, c, queueURL)
	statements, _ := policy["Statement"].([]any)
	if len(statements) != 2 {
		t.Fatalf("policy has %d statements: %v", len(statements), policy)
	}
	first := statements[0].(map[string]any)
	if first["Sid"] != "send" || first["Effect"] != "Allow" || first["Resource"] != "arn:aws:sqs:eu-central-1:000000000000:perm" {
		t.Errorf("first statement = %v", first)
	}
	if acts, _ := first["Action"].([]any); len(acts) != 2 || acts[0] != "SQS:SendMessage" {
		t.Errorf("actions = %v", first["Action"])
	}
	if principals := first["Principal"].(map[string]any)["AWS"].([]any); len(principals) != 2 || principals[0] != "arn:aws:iam::111122223333:root" {
		t.Errorf("principals = %v", first["Principal"])
	}
	if second := statements[1].(map[string]any); second["Action"] != "SQS:*" {
		t.Errorf("second statement = %v", second)
	}

	_, err := c.AddPermission(ctx, &awssqs.AddPermissionInput{
		QueueUrl: queueURL, Label: aws.String("send"), AWSAccountIds: []string{"111122223333"}, Actions: []string{"SendMessage"},
	})
	wantSQSCode(t, err, "InvalidParameterValue")
	_, err = c.AddPermission(ctx, &awssqs.AddPermissionInput{
		QueueUrl: queueURL, Label: aws.String("bad"), AWSAccountIds: []string{"111122223333"}, Actions: []string{"Explode"},
	})
	wantSQSCode(t, err, "InvalidParameterValue")
	_, err = c.AddPermission(ctx, &awssqs.AddPermissionInput{
		QueueUrl: queueURL, Label: aws.String("bad"), AWSAccountIds: []string{"1"}, Actions: []string{"SendMessage"},
	})
	wantSQSCode(t, err, "InvalidParameterValue")

	if _, err := c.RemovePermission(ctx, &awssqs.RemovePermissionInput{QueueUrl: queueURL, Label: aws.String("send")}); err != nil {
		t.Fatalf("RemovePermission: %v", err)
	}
	statements, _ = policyOf(t, c, queueURL)["Statement"].([]any)
	if len(statements) != 1 || statements[0].(map[string]any)["Sid"] != "all" {
		t.Fatalf("statements after removal = %v", statements)
	}
	_, err = c.RemovePermission(ctx, &awssqs.RemovePermissionInput{QueueUrl: queueURL, Label: aws.String("send")})
	wantSQSCode(t, err, "InvalidParameterValue")
	if _, err := c.RemovePermission(ctx, &awssqs.RemovePermissionInput{QueueUrl: queueURL, Label: aws.String("all")}); err != nil {
		t.Fatalf("RemovePermission: %v", err)
	}
	if p := policyOf(t, c, queueURL); p != nil {
		t.Fatalf("policy after removing every statement = %v", p)
	}

	_, err = c.AddPermission(ctx, &awssqs.AddPermissionInput{
		QueueUrl: aws.String(*queueURL + "-missing"), Label: aws.String("x"), AWSAccountIds: []string{"111122223333"}, Actions: []string{"*"},
	})
	wantSQSCode(t, err, "AWS.SimpleQueueService.NonExistentQueue")
}

func TestSDKPolicyAttributeRoundTrips(t *testing.T) {
	c := newSDKClient(t)
	ctx := t.Context()
	policy := `{"Version":"2012-10-17","Statement":[{"Sid":"mine","Effect":"Allow","Principal":"*","Action":"sqs:SendMessage","Resource":"*"}]}`
	queueURL := createQueue(t, c, "attr", map[string]string{"Policy": policy})
	out, err := c.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{
		QueueUrl: queueURL, AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameAll},
	})
	if err != nil || out.Attributes["Policy"] != policy {
		t.Fatalf("Policy after CreateQueue = %q, %v", out.Attributes["Policy"], err)
	}
	other := `{"Version":"2012-10-17","Statement":[]}`
	if _, err := c.SetQueueAttributes(ctx, &awssqs.SetQueueAttributesInput{
		QueueUrl: queueURL, Attributes: map[string]string{"Policy": other},
	}); err != nil {
		t.Fatalf("SetQueueAttributes: %v", err)
	}
	if out, _ = c.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{
		QueueUrl: queueURL, AttributeNames: []types.QueueAttributeName{types.QueueAttributeNamePolicy},
	}); out.Attributes["Policy"] != other {
		t.Fatalf("Policy after SetQueueAttributes = %q", out.Attributes["Policy"])
	}

	// A statement added next to one the user wrote keeps the user's.
	if _, err := c.SetQueueAttributes(ctx, &awssqs.SetQueueAttributesInput{
		QueueUrl: queueURL, Attributes: map[string]string{"Policy": policy},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddPermission(ctx, &awssqs.AddPermissionInput{
		QueueUrl: queueURL, Label: aws.String("extra"), AWSAccountIds: []string{"111122223333"}, Actions: []string{"ReceiveMessage"},
	}); err != nil {
		t.Fatal(err)
	}
	statements, _ := policyOf(t, c, queueURL)["Statement"].([]any)
	if len(statements) != 2 || statements[0].(map[string]any)["Sid"] != "mine" {
		t.Fatalf("statements = %v", statements)
	}
}

func TestQueryProtocolPermissions(t *testing.T) {
	srv := newQueryServer(t)
	call := func(kv ...string) (int, string) {
		form := url.Values{}
		for i := 0; i+1 < len(kv); i += 2 {
			form.Set(kv[i], kv[i+1])
		}
		return queryCall(t, srv, "/", form)
	}
	call("Action", "CreateQueue", "QueueName", "q")
	queueURL := srv.URL + "/000000000000/q"
	status, body := call("Action", "AddPermission", "QueueUrl", queueURL, "Label", "l1",
		"AWSAccountId.1", "111122223333", "AWSAccountId.2", "444455556666", "ActionName.1", "SendMessage", "ActionName.2", "ReceiveMessage")
	if status != http.StatusOK {
		t.Fatalf("AddPermission = %d %s", status, body)
	}
	wantContains(t, body, "<AddPermissionResponse", "<RequestId>")
	_, body = call("Action", "GetQueueAttributes", "QueueUrl", queueURL, "AttributeName.1", "Policy")
	wantContains(t, body, "<Name>Policy</Name>", "SQS:SendMessage", "SQS:ReceiveMessage", "444455556666")
	status, body = call("Action", "RemovePermission", "QueueUrl", queueURL, "Label", "l1")
	if status != http.StatusOK {
		t.Fatalf("RemovePermission = %d %s", status, body)
	}
	status, body = call("Action", "RemovePermission", "QueueUrl", queueURL, "Label", "l1")
	wantContains(t, body, "<Code>InvalidParameterValue</Code>", "can&#39;t find label")
	if status != http.StatusBadRequest {
		t.Fatalf("status = %d", status)
	}
}

func newQueryServer(t *testing.T) *httptest.Server {
	t.Helper()
	svc := sqs.New(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}, clock.System{})
	srv := httptest.NewServer(gateway.New(svc))
	t.Cleanup(srv.Close)
	return srv
}
