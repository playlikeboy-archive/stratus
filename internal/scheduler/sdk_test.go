package scheduler_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsscheduler "github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/scheduler/types"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/events"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/scheduler"
	"github.com/stratus-emulator/stratus/internal/sqs"
)

var identity = awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}

const role = "arn:aws:iam::000000000000:role/scheduler"

type env struct {
	clock  *clock.Fake
	svc    *scheduler.Service
	bus    *events.Service
	queues *sqs.Service
	client *awsscheduler.Client
}

func newEnv(t *testing.T) *env {
	t.Helper()
	c := clock.NewFake(time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC))
	queues := sqs.New(identity, c)
	bus := events.New(identity, c)
	bus.RegisterTarget("sqs", func(_ context.Context, d events.Delivery) error {
		name := d.TargetARN[strings.LastIndex(d.TargetARN, ":")+1:]
		in := sqs.SendInput{Body: d.Input}
		if len(d.Attributes) > 0 {
			in.Attributes = map[string]sqs.MessageAttribute{}
			for k, v := range d.Attributes {
				in.Attributes[k] = sqs.MessageAttribute{DataType: "String", StringValue: aws.String(v)}
			}
		}
		if strings.HasSuffix(name, ".fifo") {
			in.GroupID, in.DeduplicationID = d.MessageGroupID, d.EventID
		}
		_, err := queues.Send(name, in)
		return err
	})
	svc := scheduler.New(identity, c, bus)
	srv := httptest.NewServer(gateway.New(queues, bus, svc))
	t.Cleanup(srv.Close)
	creds := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
	})
	return &env{
		clock: c, svc: svc, bus: bus, queues: queues,
		client: awsscheduler.New(awsscheduler.Options{Region: identity.Region, BaseEndpoint: aws.String(srv.URL), Credentials: creds}),
	}
}

func (e *env) queue(t *testing.T, name string) string {
	t.Helper()
	if err := e.queues.CreateQueue(name, nil); err != nil {
		t.Fatalf("CreateQueue(%q): %v", name, err)
	}
	return identity.ARN("sqs", name)
}

func (e *env) receive(t *testing.T, name string) []sqs.Received {
	t.Helper()
	msgs, err := e.queues.Receive(t.Context(), name, sqs.ReceiveInput{Max: 10, Wait: aws.Duration(0)})
	if err != nil {
		t.Fatalf("Receive(%q): %v", name, err)
	}
	for _, m := range msgs {
		if err := e.queues.Delete(name, m.Receipt); err != nil {
			t.Fatalf("Delete(%q): %v", name, err)
		}
	}
	return msgs
}

func off() *types.FlexibleTimeWindow {
	return &types.FlexibleTimeWindow{Mode: types.FlexibleTimeWindowModeOff}
}

func errorCode(err error) string {
	var apiErr interface{ ErrorCode() string }
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode()
	}
	return ""
}

func TestScheduleCRUD(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	target := &types.Target{Arn: aws.String(e.queue(t, "q")), RoleArn: aws.String(role), Input: aws.String(`{"a":1}`)}
	start := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	out, err := e.client.CreateSchedule(ctx, &awsscheduler.CreateScheduleInput{
		Name: aws.String("nightly"), ScheduleExpression: aws.String("cron(0 2 * * ? *)"),
		ScheduleExpressionTimezone: aws.String("Europe/Warsaw"), FlexibleTimeWindow: off(), Target: target,
		Description: aws.String("every night"), StartDate: aws.Time(start),
	})
	if err != nil {
		t.Fatalf("CreateSchedule: %v", err)
	}
	if want := identity.ARN("scheduler", "schedule/default/nightly"); aws.ToString(out.ScheduleArn) != want {
		t.Errorf("ScheduleArn = %s, want %s", aws.ToString(out.ScheduleArn), want)
	}
	_, err = e.client.CreateSchedule(ctx, &awsscheduler.CreateScheduleInput{
		Name: aws.String("nightly"), ScheduleExpression: aws.String("rate(1 hour)"), FlexibleTimeWindow: off(), Target: target,
	})
	var conflict *types.ConflictException
	if !errors.As(err, &conflict) {
		t.Errorf("CreateSchedule twice: err = %v, want ConflictException", err)
	}
	got, err := e.client.GetSchedule(ctx, &awsscheduler.GetScheduleInput{Name: aws.String("nightly")})
	if err != nil {
		t.Fatalf("GetSchedule: %v", err)
	}
	if aws.ToString(got.GroupName) != "default" || got.State != types.ScheduleStateEnabled ||
		aws.ToString(got.ScheduleExpressionTimezone) != "Europe/Warsaw" || aws.ToString(got.Description) != "every night" ||
		!aws.ToTime(got.StartDate).Equal(start) || aws.ToString(got.Target.Input) != `{"a":1}` ||
		got.ActionAfterCompletion != types.ActionAfterCompletionNone || got.CreationDate == nil {
		t.Errorf("GetSchedule = %+v", got)
	}

	_, err = e.client.UpdateSchedule(ctx, &awsscheduler.UpdateScheduleInput{
		Name: aws.String("nightly"), ScheduleExpression: aws.String("rate(5 minutes)"), FlexibleTimeWindow: off(),
		Target: target, State: types.ScheduleStateDisabled,
	})
	if err != nil {
		t.Fatalf("UpdateSchedule: %v", err)
	}
	list, err := e.client.ListSchedules(ctx, &awsscheduler.ListSchedulesInput{State: types.ScheduleStateDisabled})
	if err != nil {
		t.Fatalf("ListSchedules: %v", err)
	}
	if len(list.Schedules) != 1 || aws.ToString(list.Schedules[0].Name) != "nightly" ||
		aws.ToString(list.Schedules[0].Target.Arn) != aws.ToString(target.Arn) {
		t.Errorf("ListSchedules = %+v", list.Schedules)
	}
	if _, err := e.client.DeleteSchedule(ctx, &awsscheduler.DeleteScheduleInput{Name: aws.String("nightly")}); err != nil {
		t.Fatalf("DeleteSchedule: %v", err)
	}
	_, err = e.client.GetSchedule(ctx, &awsscheduler.GetScheduleInput{Name: aws.String("nightly")})
	var notFound *types.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		t.Errorf("GetSchedule after delete: err = %v, want ResourceNotFoundException", err)
	}
}

func TestScheduleValidation(t *testing.T) {
	e := newEnv(t)
	target := &types.Target{Arn: aws.String(e.queue(t, "q")), RoleArn: aws.String(role)}
	for _, in := range []*awsscheduler.CreateScheduleInput{
		{Name: aws.String("a"), ScheduleExpression: aws.String("every day"), FlexibleTimeWindow: off(), Target: target},
		{Name: aws.String("b"), ScheduleExpression: aws.String("rate(1 hour)"), FlexibleTimeWindow: off(), Target: target, ScheduleExpressionTimezone: aws.String("Mars/Olympus")},
		{Name: aws.String("c"), ScheduleExpression: aws.String("rate(1 hour)"), FlexibleTimeWindow: &types.FlexibleTimeWindow{Mode: types.FlexibleTimeWindowModeFlexible}, Target: target},
		{Name: aws.String("d"), ScheduleExpression: aws.String("rate(1 hour)"), FlexibleTimeWindow: off(), Target: target, GroupName: aws.String("missing")},
	} {
		_, err := e.client.CreateSchedule(t.Context(), in)
		want := "ValidationException"
		if aws.ToString(in.GroupName) == "missing" {
			want = "ResourceNotFoundException"
		}
		if code := errorCode(err); code != want {
			t.Errorf("CreateSchedule(%s): err = %v, want %s", aws.ToString(in.Name), err, want)
		}
	}
}

func TestGroupsAndTags(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	created, err := e.client.CreateScheduleGroup(ctx, &awsscheduler.CreateScheduleGroupInput{
		Name: aws.String("jobs"), Tags: []types.Tag{{Key: aws.String("team"), Value: aws.String("ops")}},
	})
	if err != nil {
		t.Fatalf("CreateScheduleGroup: %v", err)
	}
	arn := aws.ToString(created.ScheduleGroupArn)
	if arn != identity.ARN("scheduler", "schedule-group/jobs") {
		t.Errorf("ScheduleGroupArn = %s", arn)
	}
	target := &types.Target{Arn: aws.String(e.queue(t, "q")), RoleArn: aws.String(role)}
	for _, name := range []string{"one", "two", "three"} {
		if _, err := e.client.CreateSchedule(ctx, &awsscheduler.CreateScheduleInput{
			Name: aws.String(name), GroupName: aws.String("jobs"), ScheduleExpression: aws.String("rate(1 day)"),
			FlexibleTimeWindow: off(), Target: target,
		}); err != nil {
			t.Fatalf("CreateSchedule(%s): %v", name, err)
		}
	}
	var names []string
	pages := awsscheduler.NewListSchedulesPaginator(e.client, &awsscheduler.ListSchedulesInput{
		GroupName: aws.String("jobs"), MaxResults: aws.Int32(2),
	})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			t.Fatalf("ListSchedules: %v", err)
		}
		for _, s := range page.Schedules {
			names = append(names, aws.ToString(s.Name))
		}
	}
	if strings.Join(names, ",") != "one,three,two" {
		t.Errorf("ListSchedules in pages = %v", names)
	}
	groups, err := e.client.ListScheduleGroups(ctx, &awsscheduler.ListScheduleGroupsInput{})
	if err != nil || len(groups.ScheduleGroups) != 2 {
		t.Fatalf("ListScheduleGroups = %+v, %v", groups, err)
	}
	if _, err := e.client.TagResource(ctx, &awsscheduler.TagResourceInput{
		ResourceArn: aws.String(arn), Tags: []types.Tag{{Key: aws.String("env"), Value: aws.String("dev")}},
	}); err != nil {
		t.Fatalf("TagResource: %v", err)
	}
	if _, err := e.client.UntagResource(ctx, &awsscheduler.UntagResourceInput{ResourceArn: aws.String(arn), TagKeys: []string{"team"}}); err != nil {
		t.Fatalf("UntagResource: %v", err)
	}
	tags, err := e.client.ListTagsForResource(ctx, &awsscheduler.ListTagsForResourceInput{ResourceArn: aws.String(arn)})
	if err != nil || len(tags.Tags) != 1 || aws.ToString(tags.Tags[0].Key) != "env" {
		t.Errorf("ListTagsForResource = %+v, %v", tags, err)
	}
	if _, err := e.client.DeleteScheduleGroup(ctx, &awsscheduler.DeleteScheduleGroupInput{Name: aws.String("jobs")}); err != nil {
		t.Fatalf("DeleteScheduleGroup: %v", err)
	}
	_, err = e.client.GetSchedule(ctx, &awsscheduler.GetScheduleInput{Name: aws.String("one"), GroupName: aws.String("jobs")})
	if code := errorCode(err); code != "ResourceNotFoundException" {
		t.Errorf("GetSchedule in a deleted group: err = %v", err)
	}
	_, err = e.client.DeleteScheduleGroup(ctx, &awsscheduler.DeleteScheduleGroupInput{Name: aws.String("default")})
	if code := errorCode(err); code != "ValidationException" {
		t.Errorf("DeleteScheduleGroup(default): err = %v, want ValidationException", err)
	}
}

func TestSchedulesFire(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	q := e.queue(t, "ticks")
	if _, err := e.client.CreateSchedule(ctx, &awsscheduler.CreateScheduleInput{
		Name: aws.String("every-5"), ScheduleExpression: aws.String("rate(5 minutes)"), FlexibleTimeWindow: off(),
		Target: &types.Target{Arn: aws.String(q), RoleArn: aws.String(role), Input: aws.String(`{"arn":"<aws.scheduler.schedule-arn>"}`)},
	}); err != nil {
		t.Fatalf("CreateSchedule: %v", err)
	}
	if _, err := e.client.CreateSchedule(ctx, &awsscheduler.CreateScheduleInput{
		Name: aws.String("once"), ScheduleExpression: aws.String("at(2026-12-18T10:30:00)"), FlexibleTimeWindow: off(),
		ActionAfterCompletion: types.ActionAfterCompletionDelete,
		Target:                &types.Target{Arn: aws.String(q), RoleArn: aws.String(role), Input: aws.String("once")},
	}); err != nil {
		t.Fatalf("CreateSchedule(at): %v", err)
	}
	// A rate schedule without a StartDate starts at once.
	if n := e.svc.RunDueSchedules(); n != 1 {
		t.Errorf("RunDueSchedules at creation = %d, want 1 (the rate schedule)", n)
	}
	if n := e.svc.RunDueSchedules(); n != 0 {
		t.Errorf("RunDueSchedules again = %d, want 0", n)
	}
	e.clock.Advance(5 * time.Minute)
	if n := e.svc.RunDueSchedules(); n != 1 {
		t.Errorf("RunDueSchedules after 5 minutes = %d, want 1", n)
	}
	msgs := e.receive(t, "ticks")
	if len(msgs) != 2 {
		t.Fatalf("messages = %+v, want 2", msgs)
	}
	msgs = msgs[1:]
	if len(msgs) != 1 || msgs[0].Body != `{"arn":"`+identity.ARN("scheduler", "schedule/default/every-5")+`"}` {
		t.Fatalf("messages = %+v", msgs)
	}
	e.clock.Advance(30 * time.Minute)
	if n := e.svc.RunDueSchedules(); n != 2 {
		t.Errorf("RunDueSchedules after 35 minutes = %d, want 2 (missed times are not caught up)", n)
	}
	if got := len(e.receive(t, "ticks")); got != 2 {
		t.Errorf("%d messages, want 2", got)
	}
	_, err := e.client.GetSchedule(ctx, &awsscheduler.GetScheduleInput{Name: aws.String("once")})
	if code := errorCode(err); code != "ResourceNotFoundException" {
		t.Errorf("an at() schedule with ActionAfterCompletion DELETE is kept after firing: %v", err)
	}
	if n := e.svc.FireSchedules(); n != 1 {
		t.Errorf("FireSchedules = %d, want 1", n)
	}
}

func TestBusUniversalAndDeadLetterTargets(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.queue(t, "from-bus")
	e.queue(t, "universal")
	dlq := e.queue(t, "dlq")
	if _, err := e.bus.PutRule(events.RuleSpec{Name: "all", EventPattern: `{"source":["jobs"]}`}); err != nil {
		t.Fatalf("PutRule: %v", err)
	}
	if failed, err := e.bus.PutTargets("", "all", []events.Target{{ID: "q", Arn: identity.ARN("sqs", "from-bus")}}); err != nil || len(failed) != 0 {
		t.Fatalf("PutTargets: %+v, %v", failed, err)
	}
	for _, in := range []*awsscheduler.CreateScheduleInput{
		{Name: aws.String("bus"), Target: &types.Target{
			Arn: aws.String(e.bus.BusARN("default")), RoleArn: aws.String(role), Input: aws.String(`{"n":1}`),
			EventBridgeParameters: &types.EventBridgeParameters{Source: aws.String("jobs"), DetailType: aws.String("Tick")},
		}},
		{Name: aws.String("sdk"), Target: &types.Target{
			Arn: aws.String("arn:aws:scheduler:::aws-sdk:sqs:sendMessage"), RoleArn: aws.String(role),
			Input: aws.String(`{"QueueUrl":"http://localhost:4566/000000000000/universal","MessageBody":"hello"}`),
		}},
		{Name: aws.String("broken"), Target: &types.Target{
			Arn: aws.String(identity.ARN("sqs", "missing")), RoleArn: aws.String(role), Input: aws.String(`{"x":1}`),
			DeadLetterConfig: &types.DeadLetterConfig{Arn: aws.String(dlq)},
		}},
	} {
		in.ScheduleExpression, in.FlexibleTimeWindow = aws.String("rate(1 hour)"), off()
		if _, err := e.client.CreateSchedule(ctx, in); err != nil {
			t.Fatalf("CreateSchedule(%s): %v", aws.ToString(in.Name), err)
		}
	}
	if n := e.svc.FireSchedules(); n != 3 {
		t.Fatalf("FireSchedules = %d, want 3", n)
	}
	msgs := e.receive(t, "from-bus")
	if len(msgs) != 1 {
		t.Fatalf("from-bus has %d messages", len(msgs))
	}
	var event struct {
		Source     string          `json:"source"`
		DetailType string          `json:"detail-type"`
		Detail     json.RawMessage `json:"detail"`
	}
	if err := json.Unmarshal([]byte(msgs[0].Body), &event); err != nil || event.Source != "jobs" ||
		event.DetailType != "Tick" || string(event.Detail) != `{"n":1}` {
		t.Errorf("event = %s (%v)", msgs[0].Body, err)
	}
	if msgs := e.receive(t, "universal"); len(msgs) != 1 || msgs[0].Body != "hello" {
		t.Errorf("universal = %+v", msgs)
	}
	dead := e.receive(t, "dlq")
	if len(dead) != 1 || dead[0].Body != `{"x":1}` {
		t.Fatalf("dlq = %+v", dead)
	}
	if got := dead[0].Attributes["ERROR_CODE"]; got.StringValue == nil || *got.StringValue == "" {
		t.Errorf("dead letter attributes = %+v", dead[0].Attributes)
	}
}

func TestSnapshotRestore(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	if _, err := e.client.CreateScheduleGroup(ctx, &awsscheduler.CreateScheduleGroupInput{Name: aws.String("jobs")}); err != nil {
		t.Fatalf("CreateScheduleGroup: %v", err)
	}
	if _, err := e.client.CreateSchedule(ctx, &awsscheduler.CreateScheduleInput{
		Name: aws.String("hourly"), GroupName: aws.String("jobs"), ScheduleExpression: aws.String("rate(1 hour)"),
		FlexibleTimeWindow: off(), Target: &types.Target{Arn: aws.String(e.queue(t, "q")), RoleArn: aws.String(role)},
	}); err != nil {
		t.Fatalf("CreateSchedule: %v", err)
	}
	data, err := e.svc.Snapshot(nil)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	e.svc.Reset()
	if err := e.svc.Restore(data, nil); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	info, err := e.svc.GetSchedule("hourly", "jobs")
	if err != nil || info.Spec.ScheduleExpression != "rate(1 hour)" || !info.NextFire.Equal(e.clock.Now()) {
		t.Errorf("GetSchedule after restore = %+v, %v", info, err)
	}
	if err := e.svc.Restore(data, func(string) bool { return false }); err != nil {
		t.Fatalf("Restore keeping nothing: %v", err)
	}
	if groups := e.svc.ListScheduleGroups(""); len(groups) != 1 || groups[0].Name != "default" {
		t.Errorf("groups after restoring nothing = %+v", groups)
	}
}

func TestUnknownOperation(t *testing.T) {
	e := newEnv(t)
	_, err := e.client.ListSchedules(t.Context(), &awsscheduler.ListSchedulesInput{MaxResults: aws.Int32(500)})
	if code := errorCode(err); code != "ValidationException" {
		t.Errorf("ListSchedules(MaxResults 500): err = %v, want ValidationException", err)
	}
}

func TestRateScheduleStartsAtStartDate(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	q := e.queue(t, "rate")
	target := &types.Target{Arn: aws.String(q), RoleArn: aws.String(role)}
	now := e.clock.Now()
	for name, start := range map[string]time.Time{
		"future": now.Add(30 * time.Minute),
		"past":   now.Add(-50 * time.Minute), // occurrences at -50, -30, -10, +10 minutes
	} {
		if _, err := e.client.CreateSchedule(ctx, &awsscheduler.CreateScheduleInput{
			Name: aws.String(name), ScheduleExpression: aws.String("rate(20 minutes)"), FlexibleTimeWindow: off(),
			StartDate: aws.Time(start), Target: target,
		}); err != nil {
			t.Fatalf("CreateSchedule(%s): %v", name, err)
		}
	}
	for name, want := range map[string]time.Time{"future": now.Add(30 * time.Minute), "past": now.Add(10 * time.Minute)} {
		info, err := e.svc.GetSchedule(name, "")
		if err != nil || !info.NextFire.Equal(want) {
			t.Errorf("%s: NextFire = %v, %v, want %v", name, info.NextFire, err, want)
		}
	}
	if n := e.svc.RunDueSchedules(); n != 0 {
		t.Errorf("RunDueSchedules now = %d, want 0", n)
	}
	e.clock.Advance(30 * time.Minute)
	if n := e.svc.RunDueSchedules(); n != 2 {
		t.Errorf("RunDueSchedules at the StartDate = %d, want 2", n)
	}
	if info, _ := e.svc.GetSchedule("future", ""); !info.NextFire.Equal(now.Add(50 * time.Minute)) {
		t.Errorf("future: NextFire after the first = %v", info.NextFire)
	}
}

func TestTargetValidation(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	q := e.queue(t, "valid")
	fn := identity.ARN("lambda", "function:f")
	sm := identity.ARN("states", "stateMachine:m")
	bus := identity.ARN("events", "event-bus/default")
	stream := identity.ARN("kinesis", "stream/s")
	ebp := func(source, detailType string) *types.EventBridgeParameters {
		return &types.EventBridgeParameters{Source: aws.String(source), DetailType: aws.String(detailType)}
	}
	n := 0
	create := func(target *types.Target) error {
		n++
		_, err := e.client.CreateSchedule(ctx, &awsscheduler.CreateScheduleInput{
			Name: aws.String(fmt.Sprintf("s%d", n)), ScheduleExpression: aws.String("rate(1 hour)"), FlexibleTimeWindow: off(), Target: target,
		})
		return err
	}
	for name, target := range map[string]*types.Target{
		"retry age 59":           {Arn: aws.String(q), RoleArn: aws.String(role), RetryPolicy: &types.RetryPolicy{MaximumEventAgeInSeconds: aws.Int32(59)}},
		"retry age 86401":        {Arn: aws.String(q), RoleArn: aws.String(role), RetryPolicy: &types.RetryPolicy{MaximumEventAgeInSeconds: aws.Int32(86401)}},
		"retry attempts 186":     {Arn: aws.String(q), RoleArn: aws.String(role), RetryPolicy: &types.RetryPolicy{MaximumRetryAttempts: aws.Int32(186)}},
		"role not a role":        {Arn: aws.String(q), RoleArn: aws.String(identity.ARN("iam", "user/u"))},
		"role short account":     {Arn: aws.String(q), RoleArn: aws.String("arn:aws:iam::123:role/r")},
		"source aws.":            {Arn: aws.String(bus), RoleArn: aws.String(role), EventBridgeParameters: ebp("aws.events", "t")},
		"source bad first char":  {Arn: aws.String(bus), RoleArn: aws.String(role), EventBridgeParameters: ebp("#src", "t")},
		"source too long":        {Arn: aws.String(bus), RoleArn: aws.String(role), EventBridgeParameters: ebp(strings.Repeat("s", 257), "t")},
		"detail type too long":   {Arn: aws.String(bus), RoleArn: aws.String(role), EventBridgeParameters: ebp("app", strings.Repeat("t", 129))},
		"partition key too long": {Arn: aws.String(stream), RoleArn: aws.String(role), KinesisParameters: &types.KinesisParameters{PartitionKey: aws.String(strings.Repeat("k", 257))}},
		"lambda input not JSON":  {Arn: aws.String(fn), RoleArn: aws.String(role), Input: aws.String("hello")},
		"sfn input not JSON":     {Arn: aws.String(sm), RoleArn: aws.String(role), Input: aws.String("{")},
		"bus input not JSON":     {Arn: aws.String(bus), RoleArn: aws.String(role), Input: aws.String("x"), EventBridgeParameters: ebp("app", "t")},
	} {
		if err := create(target); errorCode(err) != "ValidationException" {
			t.Errorf("%s: err = %v, want ValidationException", name, err)
		}
	}
	for name, target := range map[string]*types.Target{
		"retry bounds":     {Arn: aws.String(q), RoleArn: aws.String(role), RetryPolicy: &types.RetryPolicy{MaximumEventAgeInSeconds: aws.Int32(60), MaximumRetryAttempts: aws.Int32(0)}},
		"retry max":        {Arn: aws.String(q), RoleArn: aws.String(role), RetryPolicy: &types.RetryPolicy{MaximumEventAgeInSeconds: aws.Int32(86400), MaximumRetryAttempts: aws.Int32(185)}},
		"role with path":   {Arn: aws.String(q), RoleArn: aws.String("arn:aws:iam::123456789012:role/service-role/my.role")},
		"source app":       {Arn: aws.String(bus), RoleArn: aws.String(role), EventBridgeParameters: ebp("com.example.app", "t")},
		"source jsonpath":  {Arn: aws.String(bus), RoleArn: aws.String(role), EventBridgeParameters: ebp("$.detail.items[0]", "t")},
		"sqs input text":   {Arn: aws.String(q), RoleArn: aws.String(role), Input: aws.String("plain text")},
		"lambda JSON":      {Arn: aws.String(fn), RoleArn: aws.String(role), Input: aws.String(`{"Payload": "x"}`)},
		"partition key ok": {Arn: aws.String(stream), RoleArn: aws.String(role), KinesisParameters: &types.KinesisParameters{PartitionKey: aws.String("k")}},
	} {
		if err := create(target); err != nil {
			t.Errorf("%s: err = %v, want success", name, err)
		}
	}
	// UpdateSchedule checks the target as well.
	if _, err := e.client.CreateSchedule(ctx, &awsscheduler.CreateScheduleInput{
		Name: aws.String("upd"), ScheduleExpression: aws.String("rate(1 hour)"), FlexibleTimeWindow: off(),
		Target: &types.Target{Arn: aws.String(fn), RoleArn: aws.String(role)},
	}); err != nil {
		t.Fatal(err)
	}
	_, err := e.client.UpdateSchedule(ctx, &awsscheduler.UpdateScheduleInput{
		Name: aws.String("upd"), ScheduleExpression: aws.String("rate(1 hour)"), FlexibleTimeWindow: off(),
		Target: &types.Target{Arn: aws.String(fn), RoleArn: aws.String(role), Input: aws.String("nope")},
	})
	if errorCode(err) != "ValidationException" {
		t.Errorf("UpdateSchedule with a bad input: err = %v, want ValidationException", err)
	}
}
