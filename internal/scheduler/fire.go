package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/events"
)

// invocation is one firing of a schedule, prepared under the lock and
// carried out once it is released.
type invocation struct {
	arn, group  string
	target      Target
	scheduledAt time.Time
}

// RunDueSchedules fires each enabled schedule whose time has come, once,
// and moves it to its next time after now: missed times are not caught up.
// An at() schedule fires once, and is deleted if its ActionAfterCompletion
// is DELETE. It returns how many schedules fired.
func (s *Service) RunDueSchedules() int {
	now := s.clock.Now()
	return s.fire(func(sc *schedule) (time.Time, bool) {
		if sc.next.IsZero() || sc.next.After(now) {
			return time.Time{}, false
		}
		return sc.next, true
	}, now)
}

// FireSchedules fires every enabled schedule now, whether its time has come
// or not; an at() schedule that has fired already is left alone. It returns
// how many fired.
func (s *Service) FireSchedules() int {
	now := s.clock.Now()
	return s.fire(func(sc *schedule) (time.Time, bool) {
		return now, sc.spec.State == stateEnabled && !sc.done
	}, now)
}

func (s *Service) fire(due func(*schedule) (time.Time, bool), now time.Time) int {
	s.mu.Lock()
	var calls []invocation
	for _, g := range sortedGroups(s.groups) {
		for _, sc := range sortedSchedules(g.entries) {
			at, ok := due(sc)
			if !ok {
				continue
			}
			calls = append(calls, invocation{arn: sc.arn, group: sc.group, target: sc.spec.Target, scheduledAt: at})
			if sc.parsed == nil {
				sc.done, sc.next = true, time.Time{}
				if sc.spec.ActionAfterCompletion == actionDelete {
					delete(g.entries, sc.name)
				}
				continue
			}
			if !sc.next.IsZero() && !sc.next.After(now) {
				for sc.next = sc.parsed.Next(sc.next); !sc.next.IsZero() && !sc.next.After(now); {
					sc.next = sc.parsed.Next(sc.next)
				}
				if sc.spec.EndDate != nil && sc.next.After(*sc.spec.EndDate) {
					sc.next = time.Time{}
				}
			}
		}
	}
	s.mu.Unlock()
	for _, c := range calls {
		s.invoke(c)
	}
	return len(calls)
}

// invoke calls a schedule's target, and sends the invocation to its
// dead-letter queue when the call fails.
func (s *Service) invoke(c invocation) {
	executionID := awsapi.NewID()
	input := c.target.Input
	for k, v := range map[string]string{
		"<aws.scheduler.schedule-arn>":   c.arn,
		"<aws.scheduler.scheduled-time>": c.scheduledAt.UTC().Format(time.RFC3339),
		"<aws.scheduler.execution-id>":   executionID,
		"<aws.scheduler.attempt-number>": "1",
	} {
		input = strings.ReplaceAll(input, k, v)
	}
	err := s.call(c.target, input, executionID)
	if err == nil || c.target.DeadLetterConfig == nil || c.target.DeadLetterConfig.Arn == "" {
		return
	}
	code, message := "InternalFailure", err.Error()
	var apiErr *awsapi.Error
	if errors.As(err, &apiErr) {
		code, message = apiErr.Code, apiErr.Message
	}
	body, _ := json.Marshal(map[string]string{"input": input}) // a map of strings always marshals
	if input != "" && json.Valid([]byte(input)) {
		body = []byte(input)
	}
	_, _ = s.bus.Deliver(context.Background(), events.Delivery{
		TargetARN: c.target.DeadLetterConfig.Arn, Input: string(body), EventID: executionID,
		Attributes: map[string]string{
			"X-Amz-Scheduler-Attempt":      "1",
			"X-Amz-Scheduler-Schedule-Arn": c.arn,
			"X-Amz-Scheduler-Group":        c.group,
			"EXECUTION_ID":                 executionID,
			"TARGET_ARN":                   c.target.Arn,
			"ERROR_CODE":                   code,
			"ERROR_MESSAGE":                message,
		},
	})
}

const universalPrefix = "arn:aws:scheduler:::aws-sdk:"

// call invokes a target: a universal target (aws-sdk), a bus, or a
// templated target delivered through EventBridge's registry.
func (s *Service) call(t Target, input, executionID string) error {
	if strings.HasPrefix(t.Arn, universalPrefix) {
		return s.callUniversal(strings.TrimPrefix(t.Arn, universalPrefix), input, executionID)
	}
	if events.IsBusARN(t.Arn) {
		res, err := s.bus.PutEvents([]events.Entry{{
			Source: t.EventBridgeParameters.Source, DetailType: t.EventBridgeParameters.DetailType,
			Detail: input, EventBusName: t.Arn,
		}})
		if err == nil && res.FailedEntryCount > 0 {
			err = &awsapi.Error{Code: res.Entries[0].ErrorCode, Message: res.Entries[0].ErrorMessage}
		}
		return err
	}
	d := events.Delivery{TargetARN: t.Arn, RoleARN: t.RoleArn, Input: input, EventID: executionID, PartitionKey: executionID}
	if t.SqsParameters != nil {
		d.MessageGroupID = t.SqsParameters.MessageGroupID
	}
	if t.KinesisParameters != nil && t.KinesisParameters.PartitionKey != "" {
		d.PartitionKey = t.KinesisParameters.PartitionKey
	}
	_, err := s.bus.Deliver(context.Background(), d)
	return err
}

// callUniversal runs the universal targets the emulator knows:
// sqs:sendMessage, sns:publish and sfn:startExecution. Other actions are
// accepted and not run.
func (s *Service) callUniversal(action, input, executionID string) error {
	var params map[string]json.RawMessage
	if err := json.Unmarshal([]byte(input), &params); err != nil {
		return errValidation("The input of a universal target must be the action's parameters as a JSON object.")
	}
	text := func(key string) string {
		var v string
		if raw, ok := params[key]; ok {
			if json.Unmarshal(raw, &v) != nil {
				v = string(raw)
			}
		}
		return v
	}
	var d events.Delivery
	switch strings.ToLower(action) {
	case "sqs:sendmessage":
		name := ""
		if u, err := url.Parse(text("QueueUrl")); err == nil {
			name = path.Base(u.Path)
		}
		d = events.Delivery{TargetARN: s.identity.ARN("sqs", name), Input: text("MessageBody"), MessageGroupID: text("MessageGroupId"), EventID: executionID}
		if dedup := text("MessageDeduplicationId"); dedup != "" {
			d.EventID = dedup
		}
	case "sns:publish":
		d = events.Delivery{TargetARN: text("TopicArn"), Input: text("Message"), EventID: executionID}
	case "sfn:startexecution":
		d = events.Delivery{TargetARN: text("StateMachineArn"), Input: text("Input"), EventID: executionID}
		if d.Input == "" {
			d.Input = "{}"
		}
	default:
		return nil
	}
	_, err := s.bus.Deliver(context.Background(), d)
	return err
}
