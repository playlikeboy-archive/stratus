package sns_test

import (
	"crypto"
	"crypto/rsa"
	"crypto/sha1" //nolint:gosec // checking SignatureVersion 1
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sns/types"
)

func TestSDKPublishDeliversTheEnvelopeToAQueue(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	topicARN := e.createTopic(t, "orders", nil)
	queueURL, queueARN := e.createQueue(t, "billing")
	subARN := e.subscribe(t, topicARN, "sqs", queueARN, nil)

	out, err := e.sns.Publish(ctx, &awssns.PublishInput{
		TopicArn: aws.String(topicARN), Message: aws.String(`{"id":1,"note":"<&>"}`), Subject: aws.String("New order"),
		MessageAttributes: map[string]types.MessageAttributeValue{
			"type":  {DataType: aws.String("String"), StringValue: aws.String("order_placed")},
			"total": {DataType: aws.String("Number"), StringValue: aws.String("12.5")},
			"blob":  {DataType: aws.String("Binary"), BinaryValue: []byte{1, 2, 3}},
		},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	msgs := e.receive(t, queueURL)
	if len(msgs) != 1 {
		t.Fatalf("the queue has %d messages, want 1", len(msgs))
	}
	body := aws.ToString(msgs[0].Body)
	// The fields come in SNS's order, one per line, " : " between name and value.
	order := regexp.MustCompile(`(?m)^  "(\w+)" : `).FindAllStringSubmatch(body, -1)
	var names []string
	for _, m := range order {
		names = append(names, m[1])
	}
	want := "Type MessageId TopicArn Subject Message Timestamp SignatureVersion Signature SigningCertURL UnsubscribeURL MessageAttributes"
	if strings.Join(names, " ") != want {
		t.Fatalf("envelope fields = %v, want %s\n%s", names, want, body)
	}
	if !strings.Contains(body, `"Message" : "{\"id\":1,\"note\":\"<&>\"}"`) {
		t.Errorf("the message is not kept as sent, without HTML escaping:\n%s", body)
	}
	env := envelope(t, body)
	for key, want := range map[string]any{
		"Type": "Notification", "MessageId": aws.ToString(out.MessageId), "TopicArn": topicARN,
		"Subject": "New order", "Message": `{"id":1,"note":"<&>"}`, "SignatureVersion": "1",
		"Timestamp": "2026-12-18T10:00:00.000Z",
	} {
		if env[key] != want {
			t.Errorf("%s = %v, want %v", key, env[key], want)
		}
	}
	attrs := env["MessageAttributes"].(map[string]any)
	if got := attrs["total"].(map[string]any); got["Type"] != "Number" || got["Value"] != "12.5" {
		t.Errorf("MessageAttributes.total = %v", got)
	}
	if got := attrs["blob"].(map[string]any); got["Type"] != "Binary" || got["Value"] != "AQID" {
		t.Errorf("MessageAttributes.blob = %v, want base64 AQID", got)
	}
	if len(msgs[0].MessageAttributes) != 0 {
		t.Errorf("an envelope delivery carries SQS message attributes: %v", msgs[0].MessageAttributes)
	}

	// The signature checks against the certificate at SigningCertURL.
	verifySignature(t, env)

	// The UnsubscribeURL unsubscribes, fetched without signing.
	resp, err := http.Get(env["UnsubscribeURL"].(string))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET UnsubscribeURL: %v %v", resp, err)
	}
	_ = resp.Body.Close()
	_, err = e.sns.GetSubscriptionAttributes(ctx, &awssns.GetSubscriptionAttributesInput{SubscriptionArn: aws.String(subARN)})
	var notFound *types.NotFoundException
	if !errors.As(err, &notFound) {
		t.Fatalf("GetSubscriptionAttributes after the UnsubscribeURL: %v, want NotFoundException", err)
	}
}

func verifySignature(t *testing.T, env map[string]any) {
	t.Helper()
	resp, err := http.Get(env["SigningCertURL"].(string))
	if err != nil {
		t.Fatalf("GET SigningCertURL: %v", err)
	}
	data, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	block, _ := pem.Decode(data)
	if block == nil {
		t.Fatalf("SigningCertURL serves no PEM: %q", data)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parsing the signing certificate: %v", err)
	}
	var text strings.Builder
	for _, key := range []string{"Message", "MessageId", "Subject", "Timestamp", "TopicArn", "Type"} {
		if v, ok := env[key].(string); ok {
			text.WriteString(key + "\n" + v + "\n")
		}
	}
	sig, err := base64.StdEncoding.DecodeString(env["Signature"].(string))
	if err != nil {
		t.Fatalf("Signature is not base64: %v", err)
	}
	sum := sha1.Sum([]byte(text.String())) //nolint:gosec // SignatureVersion 1
	if err := rsa.VerifyPKCS1v15(cert.PublicKey.(*rsa.PublicKey), crypto.SHA1, sum[:], sig); err != nil {
		t.Fatalf("the signature does not verify: %v", err)
	}
}

func TestSDKRawMessageDeliveryKeepsTheAttributes(t *testing.T) {
	e := newEnv(t)
	topicARN := e.createTopic(t, "orders", nil)
	queueURL, queueARN := e.createQueue(t, "raw")
	e.subscribe(t, topicARN, "sqs", queueARN, map[string]string{"RawMessageDelivery": "true"})

	if _, err := e.sns.Publish(t.Context(), &awssns.PublishInput{
		TopicArn: aws.String(topicARN), Message: aws.String("plain text"),
		MessageAttributes: map[string]types.MessageAttributeValue{
			"type": {DataType: aws.String("String"), StringValue: aws.String("order_placed")},
		},
	}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	msgs := e.receive(t, queueURL)
	if len(msgs) != 1 || aws.ToString(msgs[0].Body) != "plain text" {
		t.Fatalf("messages = %+v, want the raw message", msgs)
	}
	if a := msgs[0].MessageAttributes["type"]; aws.ToString(a.StringValue) != "order_placed" || aws.ToString(a.DataType) != "String" {
		t.Fatalf("message attribute type = %+v", a)
	}
}

func TestSDKFilterPolicies(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	topicARN := e.createTopic(t, "orders", nil)
	type sub struct {
		policy string
		scope  string
	}
	subs := map[string]sub{
		"exact":    {policy: `{"type":["order_placed"]}`},
		"numeric":  {policy: `{"total":[{"numeric":[">",10,"<=",100]}]}`},
		"prefix":   {policy: `{"region":[{"prefix":"eu-"}]}`},
		"but":      {policy: `{"type":[{"anything-but":["order_cancelled","order_refunded"]}]}`},
		"missing":  {policy: `{"coupon":[{"exists":false}]}`},
		"or":       {policy: `{"$or":[{"type":["order_cancelled"]},{"total":[{"numeric":[">=",1000]}]}]}`},
		"ignore":   {policy: `{"type":[{"equals-ignore-case":"ORDER_PLACED"}]}`},
		"suffix":   {policy: `{"region":[{"suffix":"-1"}]}`},
		"array":    {policy: `{"tags":["vip"]}`},
		"body":     {policy: `{"order":{"status":["paid"],"lines":{"sku":[{"prefix":"A-"}]}}}`, scope: "MessageBody"},
		"bodyMiss": {policy: `{"order":{"status":["refunded"]}}`, scope: "MessageBody"},
	}
	urls := map[string]string{}
	for name, s := range subs {
		url, arn := e.createQueue(t, name)
		urls[name] = url
		attrs := map[string]string{"FilterPolicy": s.policy}
		if s.scope != "" {
			attrs["FilterPolicyScope"] = s.scope
		}
		e.subscribe(t, topicARN, "sqs", arn, attrs)
	}
	_, err := e.sns.Publish(ctx, &awssns.PublishInput{
		TopicArn: aws.String(topicARN),
		Message:  aws.String(`{"order":{"status":"paid","lines":[{"sku":"B-2"},{"sku":"A-1"}]}}`),
		MessageAttributes: map[string]types.MessageAttributeValue{
			"type":   {DataType: aws.String("String"), StringValue: aws.String("order_placed")},
			"total":  {DataType: aws.String("Number"), StringValue: aws.String("42")},
			"region": {DataType: aws.String("String"), StringValue: aws.String("eu-central-1")},
			"tags":   {DataType: aws.String("String.Array"), StringValue: aws.String(`["new","vip"]`)},
		},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	want := map[string]int{
		"exact": 1, "numeric": 1, "prefix": 1, "but": 1, "missing": 1, "or": 0, "ignore": 1,
		"suffix": 1, "array": 1, "body": 1, "bodyMiss": 0,
	}
	for name, n := range want {
		if got := len(e.receive(t, urls[name])); got != n {
			t.Errorf("subscription %s (%s) got %d messages, want %d", name, subs[name].policy, got, n)
		}
	}

	// A broken policy is refused.
	_, arn := e.createQueue(t, "broken")
	_, err = e.sns.Subscribe(ctx, &awssns.SubscribeInput{
		TopicArn: aws.String(topicARN), Protocol: aws.String("sqs"), Endpoint: aws.String(arn),
		Attributes: map[string]string{"FilterPolicy": `{"total":[{"numeric":["<",5,">",1]}]}`},
	})
	var invalid *types.InvalidParameterException
	if !errors.As(err, &invalid) {
		t.Fatalf("Subscribe with a broken filter policy: %v, want InvalidParameterException", err)
	}
}

func TestSDKMessageStructureJSON(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	topicARN := e.createTopic(t, "orders", nil)
	queueURL, queueARN := e.createQueue(t, "q")
	e.subscribe(t, topicARN, "sqs", queueARN, map[string]string{"RawMessageDelivery": "true"})
	if _, err := e.sns.Publish(ctx, &awssns.PublishInput{
		TopicArn: aws.String(topicARN), MessageStructure: aws.String("json"),
		Message: aws.String(`{"default":"for everyone","sqs":"for queues"}`),
	}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if msgs := e.receive(t, queueURL); len(msgs) != 1 || aws.ToString(msgs[0].Body) != "for queues" {
		t.Fatalf("messages = %+v, want the sqs one", msgs)
	}
	_, err := e.sns.Publish(ctx, &awssns.PublishInput{
		TopicArn: aws.String(topicARN), MessageStructure: aws.String("json"), Message: aws.String(`{"sqs":"no default"}`),
	})
	var invalid *types.InvalidParameterException
	if !errors.As(err, &invalid) {
		t.Fatalf("Publish without a default: %v, want InvalidParameterException", err)
	}
}

func TestSDKPublishValidation(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	topicARN := aws.String(e.createTopic(t, "orders", nil))
	var invalid *types.InvalidParameterException
	var invalidValue *types.InvalidParameterValueException
	cases := []struct {
		name string
		in   *awssns.PublishInput
		want any
	}{
		{"empty message", &awssns.PublishInput{TopicArn: topicARN, Message: aws.String("")}, &invalid},
		{"long subject", &awssns.PublishInput{TopicArn: topicARN, Message: aws.String("x"), Subject: aws.String(strings.Repeat("s", 101))}, &invalid},
		{"too long", &awssns.PublishInput{TopicArn: topicARN, Message: aws.String(strings.Repeat("x", 256*1024+1))}, &invalid},
		{"dedup on standard", &awssns.PublishInput{TopicArn: topicARN, Message: aws.String("x"), MessageDeduplicationId: aws.String("d")}, &invalid},
		{"bad type", &awssns.PublishInput{TopicArn: topicARN, Message: aws.String("x"), MessageAttributes: map[string]types.MessageAttributeValue{
			"a": {DataType: aws.String("Text"), StringValue: aws.String("v")},
		}}, &invalidValue},
		{"bad number", &awssns.PublishInput{TopicArn: topicARN, Message: aws.String("x"), MessageAttributes: map[string]types.MessageAttributeValue{
			"a": {DataType: aws.String("Number"), StringValue: aws.String("ten")},
		}}, &invalidValue},
	}
	for _, c := range cases {
		_, err := e.sns.Publish(ctx, c.in)
		if !errors.As(err, c.want) {
			t.Errorf("%s: %v, want %T", c.name, err, c.want)
		}
	}
}

func TestSDKFIFOTopics(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	topicARN := e.createTopic(t, "ledger.fifo", map[string]string{"FifoTopic": "true"})
	queueURL, queueARN := e.createQueue(t, "ledger.fifo")
	e.subscribe(t, topicARN, "sqs", queueARN, map[string]string{"RawMessageDelivery": "true"})

	_, err := e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(topicARN), Message: aws.String("x"), MessageDeduplicationId: aws.String("d")})
	var invalid *types.InvalidParameterException
	if !errors.As(err, &invalid) {
		t.Fatalf("Publish without MessageGroupId: %v, want InvalidParameterException", err)
	}
	_, err = e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(topicARN), Message: aws.String("x"), MessageGroupId: aws.String("g")})
	if !errors.As(err, &invalid) {
		t.Fatalf("Publish without a deduplication id: %v, want InvalidParameterException", err)
	}

	publish := func(body, dedup string) *awssns.PublishOutput {
		out, err := e.sns.Publish(ctx, &awssns.PublishInput{
			TopicArn: aws.String(topicARN), Message: aws.String(body),
			MessageGroupId: aws.String("account-1"), MessageDeduplicationId: aws.String(dedup),
		})
		if err != nil {
			t.Fatalf("Publish: %v", err)
		}
		return out
	}
	first := publish("one", "d1")
	again := publish("one again", "d1")
	second := publish("two", "d2")
	if aws.ToString(again.MessageId) != aws.ToString(first.MessageId) || aws.ToString(again.SequenceNumber) != aws.ToString(first.SequenceNumber) {
		t.Fatalf("a duplicate got %v, want the first message's id and sequence number", again)
	}
	if len(aws.ToString(first.SequenceNumber)) != 20 || aws.ToString(second.SequenceNumber) <= aws.ToString(first.SequenceNumber) {
		t.Fatalf("sequence numbers %q then %q", aws.ToString(first.SequenceNumber), aws.ToString(second.SequenceNumber))
	}
	msgs := e.receive(t, queueURL)
	if len(msgs) != 2 || aws.ToString(msgs[0].Body) != "one" || aws.ToString(msgs[1].Body) != "two" {
		t.Fatalf("the FIFO queue has %d messages, want one then two, the duplicate dropped", len(msgs))
	}
	if g := msgs[0].Attributes["MessageGroupId"]; g != "" && g != "account-1" {
		t.Fatalf("MessageGroupId = %q", g)
	}

	// Content-based deduplication: the same message is a duplicate.
	cbd := e.createTopic(t, "cbd.fifo", map[string]string{"FifoTopic": "true", "ContentBasedDeduplication": "true"})
	var ids []string
	for range 2 {
		out, err := e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(cbd), Message: aws.String("same"), MessageGroupId: aws.String("g")})
		if err != nil {
			t.Fatalf("Publish: %v", err)
		}
		ids = append(ids, aws.ToString(out.MessageId))
	}
	if ids[0] != ids[1] {
		t.Fatalf("content-based deduplication gave two ids: %v", ids)
	}

	// A FIFO queue cannot subscribe to a standard topic.
	standard := e.createTopic(t, "standard", nil)
	_, err = e.sns.Subscribe(ctx, &awssns.SubscribeInput{TopicArn: aws.String(standard), Protocol: aws.String("sqs"), Endpoint: aws.String(queueARN)})
	if !errors.As(err, &invalid) {
		t.Fatalf("Subscribe of a FIFO queue to a standard topic: %v, want InvalidParameterException", err)
	}
}

func TestSDKPublishBatch(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	topicARN := e.createTopic(t, "orders", nil)
	queueURL, queueARN := e.createQueue(t, "q")
	e.subscribe(t, topicARN, "sqs", queueARN, map[string]string{"RawMessageDelivery": "true"})

	out, err := e.sns.PublishBatch(ctx, &awssns.PublishBatchInput{
		TopicArn: aws.String(topicARN),
		PublishBatchRequestEntries: []types.PublishBatchRequestEntry{
			{Id: aws.String("a"), Message: aws.String("first"), MessageAttributes: map[string]types.MessageAttributeValue{
				"k": {DataType: aws.String("String"), StringValue: aws.String("v")},
			}},
			{Id: aws.String("b"), Message: aws.String("")},
			{Id: aws.String("c"), Message: aws.String("third")},
		},
	})
	if err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}
	if len(out.Successful) != 2 || len(out.Failed) != 1 {
		t.Fatalf("successful %d, failed %d, want 2 and 1", len(out.Successful), len(out.Failed))
	}
	if f := out.Failed[0]; aws.ToString(f.Id) != "b" || aws.ToString(f.Code) != "InvalidParameter" || !f.SenderFault {
		t.Fatalf("failed entry = %+v", f)
	}
	if msgs := e.receive(t, queueURL); len(msgs) != 2 {
		t.Fatalf("the queue has %d messages, want 2", len(msgs))
	}

	entries := func(ids ...string) []types.PublishBatchRequestEntry {
		var out []types.PublishBatchRequestEntry
		for _, id := range ids {
			out = append(out, types.PublishBatchRequestEntry{Id: aws.String(id), Message: aws.String("m")})
		}
		return out
	}
	var empty *types.EmptyBatchRequestException
	var distinct *types.BatchEntryIdsNotDistinctException
	var tooMany *types.TooManyEntriesInBatchRequestException
	var badID *types.InvalidBatchEntryIdException
	for _, c := range []struct {
		entries []types.PublishBatchRequestEntry
		want    any
	}{
		{[]types.PublishBatchRequestEntry{}, &empty},
		{entries("x", "x"), &distinct},
		{entries("1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"), &tooMany},
		{entries("bad id"), &badID},
	} {
		_, err := e.sns.PublishBatch(ctx, &awssns.PublishBatchInput{TopicArn: aws.String(topicARN), PublishBatchRequestEntries: c.entries})
		if !errors.As(err, c.want) {
			t.Errorf("PublishBatch(%d entries): %v, want %T", len(c.entries), err, c.want)
		}
	}
}
