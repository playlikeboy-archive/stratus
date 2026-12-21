package events_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsevents "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	"github.com/aws/smithy-go"

	"github.com/stratus-emulator/stratus/internal/events"
)

func TestSDKEventBuses(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()

	created, err := e.eb.CreateEventBus(ctx, &awsevents.CreateEventBusInput{
		Name: aws.String("orders"), Description: aws.String("order events"),
		Tags: []types.Tag{{Key: aws.String("team"), Value: aws.String("shop")}},
	})
	if err != nil {
		t.Fatalf("CreateEventBus: %v", err)
	}
	if want := "arn:aws:events:eu-central-1:000000000000:event-bus/orders"; aws.ToString(created.EventBusArn) != want {
		t.Fatalf("EventBusArn = %s, want %s", aws.ToString(created.EventBusArn), want)
	}
	_, err = e.eb.CreateEventBus(ctx, &awsevents.CreateEventBusInput{Name: aws.String("orders")})
	var exists *types.ResourceAlreadyExistsException
	if !errors.As(err, &exists) {
		t.Fatalf("CreateEventBus twice: %v, want ResourceAlreadyExistsException", err)
	}
	_, err = e.eb.CreateEventBus(ctx, &awsevents.CreateEventBusInput{Name: aws.String("default")})
	if !isValidation(err) {
		t.Fatalf("CreateEventBus(default): %v, want ValidationException", err)
	}

	desc, err := e.eb.DescribeEventBus(ctx, &awsevents.DescribeEventBusInput{Name: aws.String("arn:aws:events:eu-central-1:000000000000:event-bus/orders")})
	if err != nil {
		t.Fatalf("DescribeEventBus by ARN: %v", err)
	}
	if aws.ToString(desc.Name) != "orders" || aws.ToString(desc.Description) != "order events" || desc.CreationTime == nil {
		t.Fatalf("DescribeEventBus = %+v", desc)
	}
	def, err := e.eb.DescribeEventBus(ctx, &awsevents.DescribeEventBusInput{})
	if err != nil || aws.ToString(def.Name) != "default" {
		t.Fatalf("DescribeEventBus(default) = %+v, %v", def, err)
	}
	_, err = e.eb.DescribeEventBus(ctx, &awsevents.DescribeEventBusInput{Name: aws.String("nope")})
	var notFound *types.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		t.Fatalf("DescribeEventBus(nope): %v, want ResourceNotFoundException", err)
	}

	for _, name := range []string{"audit", "billing"} {
		if _, err := e.eb.CreateEventBus(ctx, &awsevents.CreateEventBusInput{Name: aws.String(name)}); err != nil {
			t.Fatal(err)
		}
	}
	var names []string
	var token *string
	for {
		out, err := e.eb.ListEventBuses(ctx, &awsevents.ListEventBusesInput{Limit: aws.Int32(2), NextToken: token})
		if err != nil {
			t.Fatalf("ListEventBuses: %v", err)
		}
		for _, b := range out.EventBuses {
			names = append(names, aws.ToString(b.Name))
		}
		if token = out.NextToken; token == nil {
			break
		}
	}
	if got := strings.Join(names, ","); got != "audit,billing,default,orders" {
		t.Fatalf("ListEventBuses = %s", got)
	}
	prefixed, err := e.eb.ListEventBuses(ctx, &awsevents.ListEventBusesInput{NamePrefix: aws.String("or")})
	if err != nil || len(prefixed.EventBuses) != 1 {
		t.Fatalf("ListEventBuses(or) = %+v, %v", prefixed, err)
	}

	// Permissions are stored in the bus's policy.
	if _, err := e.eb.PutPermission(ctx, &awsevents.PutPermissionInput{
		EventBusName: aws.String("orders"), Action: aws.String("events:PutEvents"),
		Principal: aws.String("111122223333"), StatementId: aws.String("partner"),
	}); err != nil {
		t.Fatalf("PutPermission: %v", err)
	}
	desc, _ = e.eb.DescribeEventBus(ctx, &awsevents.DescribeEventBusInput{Name: aws.String("orders")})
	var policy struct {
		Statement []struct {
			Sid       string
			Principal map[string]string
			Resource  string
		}
	}
	if err := json.Unmarshal([]byte(aws.ToString(desc.Policy)), &policy); err != nil || len(policy.Statement) != 1 ||
		policy.Statement[0].Sid != "partner" || policy.Statement[0].Principal["AWS"] != "arn:aws:iam::111122223333:root" ||
		policy.Statement[0].Resource != aws.ToString(created.EventBusArn) {
		t.Fatalf("Policy = %s (%v)", aws.ToString(desc.Policy), err)
	}
	_, err = e.eb.RemovePermission(ctx, &awsevents.RemovePermissionInput{EventBusName: aws.String("orders"), StatementId: aws.String("nope")})
	if !errors.As(err, &notFound) {
		t.Fatalf("RemovePermission(nope): %v, want ResourceNotFoundException", err)
	}
	if _, err := e.eb.RemovePermission(ctx, &awsevents.RemovePermissionInput{EventBusName: aws.String("orders"), StatementId: aws.String("partner")}); err != nil {
		t.Fatalf("RemovePermission: %v", err)
	}
	desc, _ = e.eb.DescribeEventBus(ctx, &awsevents.DescribeEventBusInput{Name: aws.String("orders")})
	if desc.Policy != nil {
		t.Fatalf("Policy after RemovePermission = %s", aws.ToString(desc.Policy))
	}

	tags, err := e.eb.ListTagsForResource(ctx, &awsevents.ListTagsForResourceInput{ResourceARN: created.EventBusArn})
	if err != nil || len(tags.Tags) != 1 || aws.ToString(tags.Tags[0].Key) != "team" {
		t.Fatalf("ListTagsForResource = %+v, %v", tags, err)
	}

	if _, err := e.eb.DeleteEventBus(ctx, &awsevents.DeleteEventBusInput{Name: aws.String("default")}); !isValidation(err) {
		t.Fatalf("DeleteEventBus(default): %v, want ValidationException", err)
	}
	if _, err := e.eb.DeleteEventBus(ctx, &awsevents.DeleteEventBusInput{Name: aws.String("orders")}); err != nil {
		t.Fatalf("DeleteEventBus: %v", err)
	}
	if _, err := e.eb.DescribeEventBus(ctx, &awsevents.DescribeEventBusInput{Name: aws.String("orders")}); !errors.As(err, &notFound) {
		t.Fatalf("DescribeEventBus after delete: %v", err)
	}
}

func TestSDKRules(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()

	arn := e.putRule(t, &awsevents.PutRuleInput{
		Name: aws.String("placed"), EventPattern: aws.String(`{"source":["shop"],"detail-type":["OrderPlaced"]}`),
		Description: aws.String("orders"), Tags: []types.Tag{{Key: aws.String("k"), Value: aws.String("v")}},
	})
	if want := "arn:aws:events:eu-central-1:000000000000:rule/placed"; arn != want {
		t.Fatalf("RuleArn = %s, want %s", arn, want)
	}
	if _, err := e.eb.CreateEventBus(ctx, &awsevents.CreateEventBusInput{Name: aws.String("orders")}); err != nil {
		t.Fatal(err)
	}
	busRule := e.putRule(t, &awsevents.PutRuleInput{Name: aws.String("placed"), EventBusName: aws.String("orders"), EventPattern: aws.String(`{"source":["shop"]}`)})
	if want := "arn:aws:events:eu-central-1:000000000000:rule/orders/placed"; busRule != want {
		t.Fatalf("RuleArn on a bus = %s, want %s", busRule, want)
	}

	got, err := e.eb.DescribeRule(ctx, &awsevents.DescribeRuleInput{Name: aws.String("placed")})
	if err != nil {
		t.Fatalf("DescribeRule: %v", err)
	}
	if got.State != types.RuleStateEnabled || aws.ToString(got.EventBusName) != "default" || aws.ToString(got.Description) != "orders" ||
		aws.ToString(got.EventPattern) != `{"source":["shop"],"detail-type":["OrderPlaced"]}` || aws.ToString(got.CreatedBy) != "000000000000" {
		t.Fatalf("DescribeRule = %+v", got)
	}

	var invalidPattern *types.InvalidEventPatternException
	_, err = e.eb.PutRule(ctx, &awsevents.PutRuleInput{Name: aws.String("bad"), EventPattern: aws.String(`{"source":"shop"}`)})
	if !errors.As(err, &invalidPattern) {
		t.Fatalf("PutRule with an invalid pattern: %v, want InvalidEventPatternException", err)
	}
	for _, in := range []*awsevents.PutRuleInput{
		{Name: aws.String("none")},
		{Name: aws.String("bad-rate"), ScheduleExpression: aws.String("rate(1 minutes)")},
		{Name: aws.String("bus-schedule"), EventBusName: aws.String("orders"), ScheduleExpression: aws.String("rate(5 minutes)")},
		{Name: aws.String("bad name!"), EventPattern: aws.String(`{"source":["x"]}`)},
	} {
		if _, err := e.eb.PutRule(ctx, in); !isValidation(err) {
			t.Errorf("PutRule(%s): %v, want ValidationException", aws.ToString(in.Name), err)
		}
	}

	if _, err := e.eb.DisableRule(ctx, &awsevents.DisableRuleInput{Name: aws.String("placed")}); err != nil {
		t.Fatalf("DisableRule: %v", err)
	}
	got, _ = e.eb.DescribeRule(ctx, &awsevents.DescribeRuleInput{Name: aws.String("placed")})
	if got.State != types.RuleStateDisabled {
		t.Fatalf("State after DisableRule = %s", got.State)
	}
	if _, err := e.eb.EnableRule(ctx, &awsevents.EnableRuleInput{Name: aws.String("placed")}); err != nil {
		t.Fatalf("EnableRule: %v", err)
	}
	var notFound *types.ResourceNotFoundException
	if _, err := e.eb.EnableRule(ctx, &awsevents.EnableRuleInput{Name: aws.String("nope")}); !errors.As(err, &notFound) {
		t.Fatalf("EnableRule(nope): %v, want ResourceNotFoundException", err)
	}

	for i := range 5 {
		e.putRule(t, &awsevents.PutRuleInput{Name: aws.String(fmt.Sprintf("audit-%d", i)), ScheduleExpression: aws.String("rate(1 hour)")})
	}
	var names []string
	var token *string
	for {
		out, err := e.eb.ListRules(ctx, &awsevents.ListRulesInput{NamePrefix: aws.String("audit-"), Limit: aws.Int32(2), NextToken: token})
		if err != nil {
			t.Fatalf("ListRules: %v", err)
		}
		for _, r := range out.Rules {
			names = append(names, aws.ToString(r.Name))
		}
		if token = out.NextToken; token == nil {
			break
		}
	}
	if strings.Join(names, ",") != "audit-0,audit-1,audit-2,audit-3,audit-4" {
		t.Fatalf("ListRules = %v", names)
	}
	onBus, err := e.eb.ListRules(ctx, &awsevents.ListRulesInput{EventBusName: aws.String("orders")})
	if err != nil || len(onBus.Rules) != 1 || aws.ToString(onBus.Rules[0].Arn) != busRule {
		t.Fatalf("ListRules(orders) = %+v, %v", onBus, err)
	}

	// A rule with targets cannot be deleted.
	queue := e.createQueue(t, "billing", nil)
	e.putTargets(t, "", "placed", types.Target{Id: aws.String("billing"), Arn: aws.String(queue)})
	if _, err := e.eb.DeleteRule(ctx, &awsevents.DeleteRuleInput{Name: aws.String("placed")}); !isValidation(err) {
		t.Fatalf("DeleteRule with targets: %v, want ValidationException", err)
	}
	byTarget, err := e.eb.ListRuleNamesByTarget(ctx, &awsevents.ListRuleNamesByTargetInput{TargetArn: aws.String(queue)})
	if err != nil || len(byTarget.RuleNames) != 1 || byTarget.RuleNames[0] != "placed" {
		t.Fatalf("ListRuleNamesByTarget = %+v, %v", byTarget, err)
	}
	if _, err := e.eb.RemoveTargets(ctx, &awsevents.RemoveTargetsInput{Rule: aws.String("placed"), Ids: []string{"billing"}}); err != nil {
		t.Fatalf("RemoveTargets: %v", err)
	}
	if _, err := e.eb.DeleteRule(ctx, &awsevents.DeleteRuleInput{Name: aws.String("placed")}); err != nil {
		t.Fatalf("DeleteRule: %v", err)
	}
	if _, err := e.eb.DescribeRule(ctx, &awsevents.DescribeRuleInput{Name: aws.String("placed")}); !errors.As(err, &notFound) {
		t.Fatalf("DescribeRule after delete: %v", err)
	}

	// Tags of rules.
	if _, err := e.eb.TagResource(ctx, &awsevents.TagResourceInput{ResourceARN: aws.String(busRule), Tags: []types.Tag{{Key: aws.String("a"), Value: aws.String("1")}, {Key: aws.String("b"), Value: aws.String("2")}}}); err != nil {
		t.Fatalf("TagResource: %v", err)
	}
	if _, err := e.eb.UntagResource(ctx, &awsevents.UntagResourceInput{ResourceARN: aws.String(busRule), TagKeys: []string{"a"}}); err != nil {
		t.Fatalf("UntagResource: %v", err)
	}
	tags, err := e.eb.ListTagsForResource(ctx, &awsevents.ListTagsForResourceInput{ResourceARN: aws.String(busRule)})
	if err != nil || len(tags.Tags) != 1 || aws.ToString(tags.Tags[0].Key) != "b" {
		t.Fatalf("ListTagsForResource = %+v, %v", tags, err)
	}
	if _, err := e.eb.ListTagsForResource(ctx, &awsevents.ListTagsForResourceInput{ResourceARN: aws.String("arn:aws:events:eu-central-1:000000000000:rule/nope")}); !errors.As(err, &notFound) {
		t.Fatalf("ListTagsForResource(nope): %v", err)
	}
}

func TestSDKTestEventPattern(t *testing.T) {
	e := newEnv(t)
	event := `{"id":"1","account":"000000000000","source":"shop","time":"2026-12-18T10:00:00Z","region":"eu-central-1","resources":[],"detail-type":"OrderPlaced","detail":{"total":120}}`
	for pattern, want := range map[string]bool{
		`{"source":["shop"],"detail":{"total":[{"numeric":[">",100]}]}}`: true,
		`{"source":["shop"],"detail":{"total":[{"numeric":["<",100]}]}}`: false,
	} {
		out, err := e.eb.TestEventPattern(t.Context(), &awsevents.TestEventPatternInput{Event: aws.String(event), EventPattern: aws.String(pattern)})
		if err != nil {
			t.Fatalf("TestEventPattern: %v", err)
		}
		if out.Result != want {
			t.Errorf("TestEventPattern(%s) = %v, want %v", pattern, out.Result, want)
		}
	}
	_, err := e.eb.TestEventPattern(t.Context(), &awsevents.TestEventPatternInput{Event: aws.String(event), EventPattern: aws.String(`{"source":[{"wildcard":"a**"}]}`)})
	var invalid *types.InvalidEventPatternException
	if !errors.As(err, &invalid) {
		t.Fatalf("TestEventPattern(invalid): %v", err)
	}
	_, err = e.eb.TestEventPattern(t.Context(), &awsevents.TestEventPatternInput{Event: aws.String(`{"source":"shop"}`), EventPattern: aws.String(`{"source":["shop"]}`)})
	if !isValidation(err) {
		t.Fatalf("TestEventPattern(incomplete event): %v", err)
	}
}

func TestSDKPutEventsToQueue(t *testing.T) {
	e := newEnv(t)
	queue := e.createQueue(t, "billing", nil)
	e.putRule(t, &awsevents.PutRuleInput{Name: aws.String("placed"), EventPattern: aws.String(`{"source":["shop"],"detail-type":["OrderPlaced"]}`)})
	e.putTargets(t, "", "placed", types.Target{Id: aws.String("billing"), Arn: aws.String(queue)})

	at := time.Date(2026, 12, 18, 9, 30, 15, 0, time.UTC)
	id := e.putEvent(t, types.PutEventsRequestEntry{
		Source: aws.String("shop"), DetailType: aws.String("OrderPlaced"), Detail: aws.String(`{"order": "o-1", "total": 12.5}`),
		Resources: []string{"arn:aws:shop:::order/o-1"}, Time: &at,
	})
	e.putEvent(t, types.PutEventsRequestEntry{Source: aws.String("shop"), DetailType: aws.String("OrderCancelled"), Detail: aws.String(`{}`)})

	msgs := e.receive(t, "billing")
	if len(msgs) != 1 {
		t.Fatalf("billing has %d messages, want 1", len(msgs))
	}
	want := `{"version":"0","id":"` + id + `","detail-type":"OrderPlaced","source":"shop","account":"000000000000",` +
		`"time":"2026-12-18T09:30:15Z","region":"eu-central-1","resources":["arn:aws:shop:::order/o-1"],"detail":{"order":"o-1","total":12.5}}`
	if msgs[0].Body != want {
		t.Fatalf("message body\n got %s\nwant %s", msgs[0].Body, want)
	}

	// A disabled rule delivers nothing.
	if _, err := e.eb.DisableRule(t.Context(), &awsevents.DisableRuleInput{Name: aws.String("placed")}); err != nil {
		t.Fatal(err)
	}
	e.putEvent(t, types.PutEventsRequestEntry{Source: aws.String("shop"), DetailType: aws.String("OrderPlaced"), Detail: aws.String(`{}`)})
	if msgs := e.receive(t, "billing"); len(msgs) != 0 {
		t.Fatalf("a disabled rule delivered %d messages", len(msgs))
	}
}

func TestSDKPutEventsEntryErrors(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	out, err := e.eb.PutEvents(ctx, &awsevents.PutEventsInput{Entries: []types.PutEventsRequestEntry{
		{Source: aws.String("shop"), DetailType: aws.String("A"), Detail: aws.String(`{}`)},
		{Source: aws.String("shop"), DetailType: aws.String("A"), Detail: aws.String(`not json`)},
		{Source: aws.String("shop"), DetailType: aws.String("A"), Detail: aws.String(`[1]`)},
		{DetailType: aws.String("A"), Detail: aws.String(`{}`)},
		{Source: aws.String("aws.s3"), DetailType: aws.String("A"), Detail: aws.String(`{}`)},
		{Source: aws.String("shop"), DetailType: aws.String("A"), Detail: aws.String(`{}`), EventBusName: aws.String("nope")},
	}})
	if err != nil {
		t.Fatalf("PutEvents: %v", err)
	}
	if out.FailedEntryCount != 5 {
		t.Fatalf("FailedEntryCount = %d, want 5", out.FailedEntryCount)
	}
	codes := make([]string, len(out.Entries))
	for i, r := range out.Entries {
		codes[i] = aws.ToString(r.ErrorCode)
	}
	if got := strings.Join(codes, ","); got != ",MalformedDetail,MalformedDetail,InvalidArgument,NotAuthorizedForSourceException,ResourceNotFoundException" {
		t.Fatalf("error codes = %s", got)
	}
	if out.Entries[0].EventId == nil {
		t.Fatalf("the valid entry has no EventId")
	}

	many := make([]types.PutEventsRequestEntry, 11)
	for i := range many {
		many[i] = types.PutEventsRequestEntry{Source: aws.String("shop"), DetailType: aws.String("A"), Detail: aws.String(`{}`)}
	}
	if _, err := e.eb.PutEvents(ctx, &awsevents.PutEventsInput{Entries: many}); !isValidation(err) {
		t.Fatalf("PutEvents with 11 entries: %v, want ValidationException", err)
	}
	// The entries must total less than 1 MB (1,048,576 bytes): the Source,
	// DetailType, Detail and Resources in UTF-8 bytes, and 14 bytes for a Time
	// only when one is given.
	detail := func(n int) string { return `{"x":"` + strings.Repeat("é", (n-8)/2) + `"}` } // n bytes, n even
	entry := func(d string, at *time.Time) types.PutEventsRequestEntry {
		return types.PutEventsRequestEntry{Source: aws.String("shop"), DetailType: aws.String("A"), Detail: aws.String(d), Time: at}
	}
	const limit = 1 << 20
	room := limit - 1 - len("shop") - len("A") // the largest detail that fits
	if room%2 != 0 {
		room--
	}
	if out, err := e.eb.PutEvents(ctx, &awsevents.PutEventsInput{Entries: []types.PutEventsRequestEntry{entry(detail(room), nil)}}); err != nil || out.FailedEntryCount != 0 {
		t.Fatalf("PutEvents just under 1 MB (300 KiB over the old 256 KiB): %+v, %v", out, err)
	}
	now := time.Now()
	if _, err := e.eb.PutEvents(ctx, &awsevents.PutEventsInput{Entries: []types.PutEventsRequestEntry{entry(detail(room), &now)}}); !isValidation(err) {
		t.Fatalf("PutEvents at 1 MB with the 14 bytes of a Time: %v, want ValidationException", err)
	}
	half := detail(limit / 2)
	if _, err := e.eb.PutEvents(ctx, &awsevents.PutEventsInput{Entries: []types.PutEventsRequestEntry{entry(half, nil), entry(half, nil)}}); !isValidation(err) {
		t.Fatalf("PutEvents with two entries over 1 MB together: %v, want ValidationException", err)
	}
}

func TestSDKInputAndTransformer(t *testing.T) {
	e := newEnv(t)
	for _, q := range []string{"whole", "constant", "path", "transformed"} {
		e.createQueue(t, q, nil)
	}
	e.putRule(t, &awsevents.PutRuleInput{Name: aws.String("r"), EventPattern: aws.String(`{"source":["shop"]}`)})
	e.putTargets(t, "", "r",
		types.Target{Id: aws.String("whole"), Arn: aws.String(identity.ARN("sqs", "whole"))},
		types.Target{Id: aws.String("constant"), Arn: aws.String(identity.ARN("sqs", "constant")), Input: aws.String(`{"fixed":true}`)},
		types.Target{Id: aws.String("path"), Arn: aws.String(identity.ARN("sqs", "path")), InputPath: aws.String("$.detail")},
		types.Target{Id: aws.String("transformed"), Arn: aws.String(identity.ARN("sqs", "transformed")), InputTransformer: &types.InputTransformer{
			InputPathsMap: map[string]string{"order": "$.detail.order", "total": "$.detail.total"},
			InputTemplate: aws.String(`{"text": "order <order> of <total>", "total": <total>, "rule": <aws.events.rule-name>}`),
		}},
	)
	e.putEvent(t, types.PutEventsRequestEntry{Source: aws.String("shop"), DetailType: aws.String("OrderPlaced"), Detail: aws.String(`{"order":"o-1","total":12}`)})

	want := map[string]string{
		"constant":    `{"fixed":true}`,
		"path":        `{"order":"o-1","total":12}`,
		"transformed": `{"text": "order o-1 of 12", "total": 12, "rule": "r"}`,
	}
	for q, body := range want {
		msgs := e.receive(t, q)
		if len(msgs) != 1 || msgs[0].Body != body {
			t.Errorf("%s got %+v, want body %s", q, msgs, body)
		}
	}
	if msgs := e.receive(t, "whole"); len(msgs) != 1 || !strings.Contains(msgs[0].Body, `"detail-type":"OrderPlaced"`) {
		t.Errorf("whole got %+v", msgs)
	}

	targets, err := e.eb.ListTargetsByRule(t.Context(), &awsevents.ListTargetsByRuleInput{Rule: aws.String("r")})
	if err != nil || len(targets.Targets) != 4 {
		t.Fatalf("ListTargetsByRule = %+v, %v", targets, err)
	}
	if tr := targets.Targets[3].InputTransformer; tr == nil || tr.InputPathsMap["order"] != "$.detail.order" {
		t.Fatalf("ListTargetsByRule lost the transformer: %+v", targets.Targets[3])
	}
	page, err := e.eb.ListTargetsByRule(t.Context(), &awsevents.ListTargetsByRuleInput{Rule: aws.String("r"), Limit: aws.Int32(3)})
	if err != nil || len(page.Targets) != 3 || page.NextToken == nil {
		t.Fatalf("ListTargetsByRule(limit 3) = %+v, %v", page, err)
	}

	for _, bad := range []types.Target{
		{Id: aws.String("x"), Arn: aws.String(identity.ARN("sqs", "whole")), Input: aws.String("{"), InputPath: aws.String("$")},
		{Id: aws.String("x"), Arn: aws.String(identity.ARN("sqs", "whole")), Input: aws.String("not json")},
		{Id: aws.String("x"), Arn: aws.String(identity.ARN("sqs", "whole")), InputPath: aws.String("detail")},
		{Id: aws.String("x"), Arn: aws.String(identity.ARN("sqs", "q.fifo"))},
		{Id: aws.String("bad id!"), Arn: aws.String(identity.ARN("sqs", "whole"))},
	} {
		if _, err := e.eb.PutTargets(t.Context(), &awsevents.PutTargetsInput{Rule: aws.String("r"), Targets: []types.Target{bad}}); !isValidation(err) {
			t.Errorf("PutTargets(%+v): %v, want ValidationException", bad, err)
		}
	}
	var limit *types.LimitExceededException
	_, err = e.eb.PutTargets(t.Context(), &awsevents.PutTargetsInput{Rule: aws.String("r"), Targets: []types.Target{
		{Id: aws.String("five"), Arn: aws.String(identity.ARN("sqs", "whole"))},
		{Id: aws.String("six"), Arn: aws.String(identity.ARN("sqs", "whole"))},
	}})
	if !errors.As(err, &limit) {
		t.Fatalf("a sixth target: %v, want LimitExceededException", err)
	}
}

func TestSDKFIFOAndDeadLetter(t *testing.T) {
	e := newEnv(t)
	fifo := e.createQueue(t, "orders.fifo", map[string]string{"FifoQueue": "true"})
	dlq := e.createQueue(t, "dlq", nil)
	e.putRule(t, &awsevents.PutRuleInput{Name: aws.String("r"), EventPattern: aws.String(`{"source":["shop"]}`)})
	e.putTargets(t, "", "r",
		types.Target{Id: aws.String("fifo"), Arn: aws.String(fifo), SqsParameters: &types.SqsParameters{MessageGroupId: aws.String("g1")}},
		types.Target{Id: aws.String("gone"), Arn: aws.String(identity.ARN("sqs", "gone")),
			DeadLetterConfig: &types.DeadLetterConfig{Arn: aws.String(dlq)},
			RetryPolicy:      &types.RetryPolicy{MaximumRetryAttempts: aws.Int32(3)}},
	)
	id := e.putEvent(t, types.PutEventsRequestEntry{Source: aws.String("shop"), DetailType: aws.String("A"), Detail: aws.String(`{}`)})

	msgs := e.receive(t, "orders.fifo")
	if len(msgs) != 1 || msgs[0].GroupID != "g1" || msgs[0].DeduplicationID != id {
		t.Fatalf("orders.fifo got %+v", msgs)
	}
	dead := e.receive(t, "dlq")
	if len(dead) != 1 || !strings.Contains(dead[0].Body, id) {
		t.Fatalf("dlq got %+v", dead)
	}
	attr := func(name string) string { return aws.ToString(dead[0].Attributes[name].StringValue) }
	if attr("RULE_ARN") != identity.ARN("events", "rule/r") || attr("TARGET_ARN") != identity.ARN("sqs", "gone") ||
		attr("ERROR_CODE") != "AWS.SimpleQueueService.NonExistentQueue" && attr("ERROR_CODE") != "QueueDoesNotExist" {
		t.Fatalf("dlq attributes = RULE_ARN %s, TARGET_ARN %s, ERROR_CODE %s", attr("RULE_ARN"), attr("TARGET_ARN"), attr("ERROR_CODE"))
	}
}

func TestSDKBusToBus(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createQueue(t, "audit", nil)
	if _, err := e.eb.CreateEventBus(ctx, &awsevents.CreateEventBusInput{Name: aws.String("audit")}); err != nil {
		t.Fatal(err)
	}
	e.putRule(t, &awsevents.PutRuleInput{Name: aws.String("forward"), EventPattern: aws.String(`{"source":["shop"]}`)})
	e.putTargets(t, "", "forward", types.Target{Id: aws.String("bus"), Arn: aws.String(identity.ARN("events", "event-bus/audit"))})
	e.putRule(t, &awsevents.PutRuleInput{Name: aws.String("all"), EventBusName: aws.String("audit"), EventPattern: aws.String(`{"source":[{"prefix":""}]}`)})
	e.putTargets(t, "audit", "all",
		types.Target{Id: aws.String("q"), Arn: aws.String(identity.ARN("sqs", "audit"))},
		// Back to the default bus: the event does not go round again.
		types.Target{Id: aws.String("back"), Arn: aws.String(identity.ARN("events", "event-bus/default"))},
	)
	id := e.putEvent(t, types.PutEventsRequestEntry{Source: aws.String("shop"), DetailType: aws.String("A"), Detail: aws.String(`{}`)})
	msgs := e.receive(t, "audit")
	if len(msgs) != 1 || !strings.Contains(msgs[0].Body, `"id":"`+id+`"`) {
		t.Fatalf("audit got %+v", msgs)
	}
}

func TestSDKBusToBusDiamond(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()

	busB, err := e.eb.CreateEventBus(ctx, &awsevents.CreateEventBusInput{Name: aws.String("bus-b")})
	if err != nil {
		t.Fatal(err)
	}
	busC, err := e.eb.CreateEventBus(ctx, &awsevents.CreateEventBusInput{Name: aws.String("bus-c")})
	if err != nil {
		t.Fatal(err)
	}
	qARN := e.createQueue(t, "c-q", nil)

	pattern := aws.String(`{"source":["app"]}`)
	// "to-b" sorts before "to-c", so bus-b -> bus-c visits bus-c before the direct rule runs.
	e.putRule(t, &awsevents.PutRuleInput{Name: aws.String("to-b"), EventPattern: pattern})
	e.putTargets(t, "", "to-b", types.Target{Id: aws.String("b"), Arn: busB.EventBusArn})

	e.putRule(t, &awsevents.PutRuleInput{Name: aws.String("to-c"), EventPattern: pattern})
	e.putTargets(t, "", "to-c", types.Target{Id: aws.String("c"), Arn: busC.EventBusArn})

	e.putRule(t, &awsevents.PutRuleInput{Name: aws.String("b-to-c"), EventBusName: aws.String("bus-b"), EventPattern: pattern})
	e.putTargets(t, "bus-b", "b-to-c", types.Target{Id: aws.String("c"), Arn: busC.EventBusArn})

	e.putRule(t, &awsevents.PutRuleInput{Name: aws.String("c-to-q"), EventBusName: aws.String("bus-c"), EventPattern: pattern})
	e.putTargets(t, "bus-c", "c-to-q",
		types.Target{Id: aws.String("q"), Arn: aws.String(qARN)},
		types.Target{Id: aws.String("back"), Arn: aws.String(identity.ARN("events", "event-bus/default"))},
	)

	id := e.putEvent(t, types.PutEventsRequestEntry{
		Source: aws.String("app"), DetailType: aws.String("Ping"), Detail: aws.String(`{}`),
	})

	msgs := e.receive(t, "c-q")
	if len(msgs) != 2 {
		t.Fatalf("c-q received %d deliveries, want 2 (default->bus-b->bus-c and default->bus-c)", len(msgs))
	}
	for i, m := range msgs {
		if !strings.Contains(m.Body, `"id":"`+id+`"`) {
			t.Fatalf("delivery %d missing event id %q: %s", i, id, m.Body)
		}
	}
}

func TestSDKScheduledRules(t *testing.T) {
	e := newEnv(t)
	queue := e.createQueue(t, "ticks", nil)
	arn := e.putRule(t, &awsevents.PutRuleInput{Name: aws.String("tick"), ScheduleExpression: aws.String("rate(5 minutes)")})
	e.putTargets(t, "", "tick", types.Target{Id: aws.String("q"), Arn: aws.String(queue)})

	if n := e.svc.RunDueSchedules(); n != 0 {
		t.Fatalf("RunDueSchedules before the time = %d", n)
	}
	e.clock.Advance(5 * time.Minute)
	if n := e.svc.RunDueSchedules(); n != 1 {
		t.Fatalf("RunDueSchedules at the time = %d, want 1", n)
	}
	msgs := e.receive(t, "ticks")
	if len(msgs) != 1 {
		t.Fatalf("ticks has %d messages", len(msgs))
	}
	var ev struct {
		Source     string          `json:"source"`
		DetailType string          `json:"detail-type"`
		Time       string          `json:"time"`
		Resources  []string        `json:"resources"`
		Detail     json.RawMessage `json:"detail"`
	}
	if err := json.Unmarshal([]byte(msgs[0].Body), &ev); err != nil {
		t.Fatal(err)
	}
	if ev.Source != "aws.events" || ev.DetailType != "Scheduled Event" || ev.Time != "2026-12-18T10:05:00Z" ||
		len(ev.Resources) != 1 || ev.Resources[0] != arn || string(ev.Detail) != "{}" {
		t.Fatalf("scheduled event = %s", msgs[0].Body)
	}
	// Missed times are not caught up: one fire, then the next after now.
	e.clock.Advance(17 * time.Minute)
	if n := e.svc.RunDueSchedules(); n != 1 {
		t.Fatalf("RunDueSchedules after missed times = %d, want 1", n)
	}
	if next := e.svc.NextFire("tick"); !next.Equal(time.Date(2026, 12, 18, 10, 25, 0, 0, time.UTC)) {
		t.Fatalf("NextFire = %v", next)
	}
	e.receive(t, "ticks")

	// FireSchedules fires every enabled scheduled rule at once.
	if n := e.svc.FireSchedules(); n != 1 {
		t.Fatalf("FireSchedules = %d, want 1", n)
	}
	if msgs := e.receive(t, "ticks"); len(msgs) != 1 {
		t.Fatalf("FireSchedules delivered %d messages", len(msgs))
	}
	if _, err := e.eb.DisableRule(t.Context(), &awsevents.DisableRuleInput{Name: aws.String("tick")}); err != nil {
		t.Fatal(err)
	}
	if n := e.svc.FireSchedules(); n != 0 {
		t.Fatalf("FireSchedules with the rule disabled = %d", n)
	}
}

func TestSDKUnsupportedOperation(t *testing.T) {
	e := newEnv(t)
	_, err := e.eb.CreateArchive(t.Context(), &awsevents.CreateArchiveInput{ArchiveName: aws.String("a"), EventSourceArn: aws.String(identity.ARN("events", "event-bus/default"))})
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "UnsupportedOperation" || !strings.Contains(apiErr.ErrorMessage(), "CreateArchive") {
		t.Fatalf("CreateArchive: %v", err)
	}
}

func TestGoPutEvents(t *testing.T) {
	e := newEnv(t)
	queue := e.createQueue(t, "s3", nil)
	e.putRule(t, &awsevents.PutRuleInput{Name: aws.String("s3"), EventPattern: aws.String(`{"source":["aws.s3"]}`)})
	e.putTargets(t, "", "s3", types.Target{Id: aws.String("q"), Arn: aws.String(queue)})
	// In-process publishers may use the sources of AWS services.
	res, err := e.svc.PutEvents([]events.Entry{{Source: "aws.s3", DetailType: "Object Created", Detail: `{"bucket":{"name":"b"}}`}})
	if err != nil || res.FailedEntryCount != 0 {
		t.Fatalf("PutEvents = %+v, %v", res, err)
	}
	if msgs := e.receive(t, "s3"); len(msgs) != 1 {
		t.Fatalf("s3 queue has %d messages", len(msgs))
	}
}

// isValidation reports whether err is a ValidationException, which the
// EventBridge SDK does not model as a type: AWS sends it all the same.
func isValidation(err error) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == "ValidationException"
}
