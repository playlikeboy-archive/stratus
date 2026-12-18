package stratustest_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedulertypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/stratus-emulator/stratus/stratustest"
)

func TestSDKSchedulerInvokesItsTargets(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(`
sqs:
  queues:
    - name: reminders
`))
	ctx := t.Context()
	client := scheduler.New(scheduler.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	queues := newClient(srv)
	url, err := queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("reminders")})
	if err != nil {
		t.Fatalf("GetQueueUrl: %v", err)
	}
	queueARN := "arn:aws:sqs:" + stratustest.Region + ":" + stratustest.Account + ":reminders"
	if _, err := client.CreateScheduleGroup(ctx, &scheduler.CreateScheduleGroupInput{Name: aws.String("app")}); err != nil {
		t.Fatalf("CreateScheduleGroup: %v", err)
	}
	for _, in := range []*scheduler.CreateScheduleInput{
		{Name: aws.String("daily"), Target: &schedulertypes.Target{
			Arn: aws.String(queueARN), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"), Input: aws.String("daily"),
		}},
		{Name: aws.String("sdk"), Target: &schedulertypes.Target{
			Arn: aws.String("arn:aws:scheduler:::aws-sdk:sqs:sendMessage"), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"),
			Input: aws.String(`{"QueueUrl":"` + aws.ToString(url.QueueUrl) + `","MessageBody":"universal"}`),
		}},
	} {
		in.GroupName = aws.String("app")
		in.ScheduleExpression = aws.String("rate(1 day)")
		in.FlexibleTimeWindow = &schedulertypes.FlexibleTimeWindow{Mode: schedulertypes.FlexibleTimeWindowModeOff}
		if _, err := client.CreateSchedule(ctx, in); err != nil {
			t.Fatalf("CreateSchedule(%s): %v", aws.ToString(in.Name), err)
		}
	}
	if n := srv.FireSchedules(); n != 2 {
		t.Fatalf("FireSchedules = %d, want 2", n)
	}
	got := map[string]bool{}
	for _, body := range receiveAll(t, queues, "reminders") {
		got[body] = true
	}
	if len(got) != 2 || !got["daily"] || !got["universal"] {
		t.Errorf("reminders got %v", got)
	}

	srv.Reset()
	list, err := client.ListSchedules(ctx, &scheduler.ListSchedulesInput{})
	if err != nil || len(list.Schedules) != 0 {
		t.Errorf("ListSchedules after a reset = %+v, %v", list, err)
	}
}
