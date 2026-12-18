package sns_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sns/types"
)

func TestSDKCreateTopicIsIdempotentAndChecksAttributes(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	arn := e.createTopic(t, "orders", map[string]string{"DisplayName": "Orders"})
	if want := "arn:aws:sns:eu-central-1:000000000000:orders"; arn != want {
		t.Fatalf("TopicArn = %q, want %q", arn, want)
	}
	if again := e.createTopic(t, "orders", map[string]string{"DisplayName": "Orders"}); again != arn {
		t.Fatalf("CreateTopic again = %q, want %q", again, arn)
	}
	_, err := e.sns.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("orders"), Attributes: map[string]string{"DisplayName": "Other"}})
	var invalid *types.InvalidParameterException
	if !errors.As(err, &invalid) {
		t.Fatalf("CreateTopic with other attributes: %v, want InvalidParameterException", err)
	}
	for name, attrs := range map[string]map[string]string{
		"has space":   nil,
		"orders.fifo": nil,                               // a .fifo name needs FifoTopic
		"plain":       {"FifoTopic": "true"},             // FifoTopic needs a .fifo name
		"withattr":    {"Unknown": "x"},                  // not an attribute
		"standard":    {"ContentBasedDeduplication": ""}, // FIFO only
	} {
		_, err := e.sns.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String(name), Attributes: attrs})
		if !errors.As(err, &invalid) {
			t.Errorf("CreateTopic(%q, %v): %v, want InvalidParameterException", name, attrs, err)
		}
	}
}

func TestSDKTopicAttributes(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	arn := e.createTopic(t, "events.fifo", map[string]string{"FifoTopic": "true", "ContentBasedDeduplication": "true"})
	out, err := e.sns.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(arn)})
	if err != nil {
		t.Fatalf("GetTopicAttributes: %v", err)
	}
	for key, want := range map[string]string{
		"TopicArn": arn, "Owner": "000000000000", "FifoTopic": "true", "ContentBasedDeduplication": "true",
		"SubscriptionsConfirmed": "0", "SubscriptionsPending": "0", "SubscriptionsDeleted": "0", "DisplayName": "",
	} {
		if got, ok := out.Attributes[key]; !ok || got != want {
			t.Errorf("attribute %s = %q (present %v), want %q", key, got, ok, want)
		}
	}
	var policy map[string]any
	if err := json.Unmarshal([]byte(out.Attributes["Policy"]), &policy); err != nil || policy["Version"] != "2008-10-17" {
		t.Errorf("Policy = %s, want the default policy", out.Attributes["Policy"])
	}

	if _, err := e.sns.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
		TopicArn: aws.String(arn), AttributeName: aws.String("DisplayName"), AttributeValue: aws.String("Events"),
	}); err != nil {
		t.Fatalf("SetTopicAttributes: %v", err)
	}
	out, _ = e.sns.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(arn)})
	if out.Attributes["DisplayName"] != "Events" {
		t.Fatalf("DisplayName = %q after SetTopicAttributes", out.Attributes["DisplayName"])
	}
	_, err = e.sns.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
		TopicArn: aws.String(arn), AttributeName: aws.String("FifoTopic"), AttributeValue: aws.String("false"),
	})
	var invalid *types.InvalidParameterException
	if !errors.As(err, &invalid) {
		t.Fatalf("SetTopicAttributes(FifoTopic): %v, want InvalidParameterException", err)
	}
	_, err = e.sns.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(arn + "-missing")})
	var notFound *types.NotFoundException
	if !errors.As(err, &notFound) {
		t.Fatalf("GetTopicAttributes of a missing topic: %v, want NotFoundException", err)
	}
}

func TestSDKListAndDeleteTopics(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	for i := range 105 {
		e.createTopic(t, fmt.Sprintf("topic-%03d", i), nil)
	}
	var all []string
	pages := 0
	paginator := awssns.NewListTopicsPaginator(e.sns, &awssns.ListTopicsInput{})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		pages++
		for _, topic := range page.Topics {
			all = append(all, aws.ToString(topic.TopicArn))
		}
	}
	if len(all) != 105 || pages != 2 {
		t.Fatalf("ListTopics: %d topics in %d pages, want 105 in 2", len(all), pages)
	}

	arn := all[0]
	if _, err := e.sns.DeleteTopic(ctx, &awssns.DeleteTopicInput{TopicArn: aws.String(arn)}); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}
	if _, err := e.sns.DeleteTopic(ctx, &awssns.DeleteTopicInput{TopicArn: aws.String(arn)}); err != nil {
		t.Fatalf("DeleteTopic of a deleted topic: %v, want success", err)
	}
	_, err := e.sns.Publish(ctx, &awssns.PublishInput{TopicArn: aws.String(arn), Message: aws.String("x")})
	var notFound *types.NotFoundException
	if !errors.As(err, &notFound) {
		t.Fatalf("Publish to a deleted topic: %v, want NotFoundException", err)
	}
}

func TestSDKTags(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	out, err := e.sns.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name: aws.String("tagged"), Tags: []types.Tag{{Key: aws.String("team"), Value: aws.String("billing")}},
	})
	if err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	arn := out.TopicArn
	if _, err := e.sns.TagResource(ctx, &awssns.TagResourceInput{ResourceArn: arn, Tags: []types.Tag{
		{Key: aws.String("env"), Value: aws.String("dev")}, {Key: aws.String("team"), Value: aws.String("ledger")},
	}}); err != nil {
		t.Fatalf("TagResource: %v", err)
	}
	if _, err := e.sns.UntagResource(ctx, &awssns.UntagResourceInput{ResourceArn: arn, TagKeys: []string{"env"}}); err != nil {
		t.Fatalf("UntagResource: %v", err)
	}
	tags, err := e.sns.ListTagsForResource(ctx, &awssns.ListTagsForResourceInput{ResourceArn: arn})
	if err != nil {
		t.Fatalf("ListTagsForResource: %v", err)
	}
	if len(tags.Tags) != 1 || aws.ToString(tags.Tags[0].Key) != "team" || aws.ToString(tags.Tags[0].Value) != "ledger" {
		t.Fatalf("tags = %+v, want team=ledger", tags.Tags)
	}

	_, err = e.sns.ListTagsForResource(ctx, &awssns.ListTagsForResourceInput{ResourceArn: aws.String(identityARN("missing"))})
	var notFound *types.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		t.Fatalf("ListTagsForResource of a missing topic: %v, want ResourceNotFoundException", err)
	}
	many := make([]types.Tag, 51)
	for i := range many {
		many[i] = types.Tag{Key: aws.String(fmt.Sprint("k", i)), Value: aws.String("v")}
	}
	_, err = e.sns.TagResource(ctx, &awssns.TagResourceInput{ResourceArn: arn, Tags: many})
	var limit *types.TagLimitExceededException
	if !errors.As(err, &limit) {
		t.Fatalf("TagResource with 51 tags: %v, want TagLimitExceededException", err)
	}
}

func identityARN(topic string) string { return identity.ARN("sns", topic) }
