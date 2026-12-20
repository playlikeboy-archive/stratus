package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/events"
	"github.com/stratus-emulator/stratus/internal/sfn"
	"github.com/stratus-emulator/stratus/internal/sns"
	"github.com/stratus-emulator/stratus/internal/sqs"
)

const eventsPutEventsResource = "arn:aws:states:::events:putEvents"

// wireEvents connects the account's EventBridge to the services it delivers
// to and that put events on it: its SQS, SNS, Kinesis and Step Functions
// targets, Step Functions' execution status changes and the Step Functions
// events:putEvents integration. A target is in the rule's account, or in the
// account its ARN names. S3's EventBridge notifications are wired once, for
// every account, by wireBuckets.
func wireEvents(a *account) {
	bus, machines := a.targets.EventBridge, a.targets.SFN
	bus.RegisterTarget("sqs", eventsToQueue(a))
	bus.RegisterTarget("sns", eventsToTopic(a))
	bus.RegisterTarget("kinesis", eventsToStream(a))
	bus.RegisterTarget("states", eventsToStateMachine(a))
	machines.SetStatusObserver(executionStatusToEvents(bus))
	machines.RegisterIntegration(eventsPutEventsResource, eventsPutEvents(bus))
}

func lastARNPart(arn string) string { return arn[strings.LastIndex(arn, ":")+1:] }

// eventsToQueue sends an event to a queue; a FIFO queue gets the target's
// message group and the event's id as the deduplication id.
func eventsToQueue(a *account) events.TargetFunc {
	return func(_ context.Context, d events.Delivery) error {
		name := lastARNPart(d.TargetARN)
		in := sqs.SendInput{Body: d.Input}
		if len(d.Attributes) > 0 {
			in.Attributes = make(map[string]sqs.MessageAttribute, len(d.Attributes))
			for k, v := range d.Attributes {
				in.Attributes[k] = sqs.MessageAttribute{DataType: "String", StringValue: &v}
			}
		}
		if strings.HasSuffix(name, ".fifo") {
			in.GroupID, in.DeduplicationID = d.MessageGroupID, d.EventID
		}
		_, err := a.peer(d.TargetARN).targets.SQS.Send(name, in)
		return err
	}
}

// eventsToTopic publishes an event to a topic.
func eventsToTopic(a *account) events.TargetFunc {
	return func(_ context.Context, d events.Delivery) error {
		_, err := a.peer(d.TargetARN).targets.SNS.Publish(d.TargetARN, sns.PublishInput{Message: d.Input})
		return err
	}
}

// eventsToStream writes an event to a stream, under the target's partition key.
func eventsToStream(a *account) events.TargetFunc {
	return func(_ context.Context, d events.Delivery) error {
		_, _, err := a.peer(d.TargetARN).targets.Kinesis.PutRecord(d.TargetARN, d.PartitionKey, []byte(d.Input))
		return err
	}
}

// eventsToStateMachine starts an execution with the event as its input.
func eventsToStateMachine(a *account) events.TargetFunc {
	return func(_ context.Context, d events.Delivery) error {
		_, err := a.peer(d.TargetARN).targets.SFN.StartExecution(d.TargetARN, "", d.Input)
		return err
	}
}

// executionStatusToEvents puts Step Functions' "Execution Status Change"
// events on the default bus.
func executionStatusToEvents(bus *events.Service) func(sfn.ExecutionStatusChange) {
	return func(c sfn.ExecutionStatusChange) {
		millis := func(t time.Time) any {
			if t.IsZero() {
				return nil
			}
			return t.UnixMilli()
		}
		text := func(s string) any {
			if s == "" {
				return nil
			}
			return s
		}
		detail := map[string]any{
			"executionArn": c.ExecutionARN, "stateMachineArn": c.StateMachineARN, "name": c.Name,
			"status": c.Status, "startDate": millis(c.StartDate), "stopDate": millis(c.StopDate),
			"input": c.Input, "output": text(c.Output), "inputDetails": map[string]bool{"included": true},
			"outputDetails": nil, "error": text(c.Error), "cause": text(c.Cause),
		}
		if c.Output != "" {
			detail["outputDetails"] = map[string]bool{"included": true}
		}
		body, err := json.Marshal(detail)
		if err != nil {
			return
		}
		_, _ = bus.PutEvents([]events.Entry{{
			Source: "aws.states", DetailType: "Step Functions Execution Status Change",
			Detail: string(body), Resources: []string{c.ExecutionARN},
		}})
	}
}

// eventsPutEvents is the Step Functions integration that puts events on a
// bus of this emulator. A Detail may be a JSON object instead of a string.
// An entry that fails fails the task with EventBridge.FailedEntry, as Step
// Functions does.
func eventsPutEvents(bus *events.Service) sfn.Integration {
	return func(_ context.Context, parameters json.RawMessage) (json.RawMessage, error) {
		var in struct {
			Entries []struct {
				Source       string
				DetailType   string
				Detail       json.RawMessage
				Resources    []string
				EventBusName string
			}
		}
		if err := json.Unmarshal(parameters, &in); err != nil {
			return nil, &sfn.IntegrationError{Name: "EventBridge.ValidationException", Cause: err.Error()}
		}
		entries := make([]events.Entry, len(in.Entries))
		for i, e := range in.Entries {
			entries[i] = events.Entry{
				Source: e.Source, DetailType: e.DetailType, Detail: messageBody(e.Detail),
				Resources: e.Resources, EventBusName: e.EventBusName,
			}
			if len(e.Detail) == 0 {
				entries[i].Detail = ""
			}
		}
		res, err := bus.PutEvents(entries)
		if err != nil {
			var apiErr *awsapi.Error
			if errors.As(err, &apiErr) {
				return nil, &sfn.IntegrationError{Name: "EventBridge." + apiErr.Code, Cause: apiErr.Message}
			}
			return nil, err
		}
		type entry struct {
			EventID      string `json:"EventId,omitempty"`
			ErrorCode    string `json:"ErrorCode,omitempty"`
			ErrorMessage string `json:"ErrorMessage,omitempty"`
		}
		out := struct {
			Entries          []entry `json:"Entries"`
			FailedEntryCount int     `json:"FailedEntryCount"`
		}{Entries: make([]entry, len(res.Entries)), FailedEntryCount: res.FailedEntryCount}
		for i, r := range res.Entries {
			out.Entries[i] = entry(r)
		}
		body, err := json.Marshal(out)
		if err != nil {
			return nil, err
		}
		if res.FailedEntryCount > 0 {
			return nil, &sfn.IntegrationError{Name: "EventBridge.FailedEntry", Cause: string(body)}
		}
		return body, nil
	}
}

// runSchedulesEvery fires the scheduled rules whose time has come every
// interval, in every account, until Close.
func (s *Server) runSchedulesEvery(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.closed:
			return
		case <-ticker.C:
			for _, a := range s.allAccounts() {
				a.targets.EventBridge.RunDueSchedules()
				a.schedules.RunDueSchedules()
			}
		}
	}
}

// FireSchedules fires every enabled EventBridge scheduled rule and
// EventBridge Scheduler schedule now, in every account, whether its time has
// come or not (an at() schedule that fired already excepted), and returns
// how many fired.
func (s *Server) FireSchedules() int {
	n := 0
	for _, a := range s.allAccounts() {
		n += a.targets.EventBridge.FireSchedules() + a.schedules.FireSchedules()
	}
	return n
}

// handleFireSchedules fires every enabled scheduled rule, or only the one
// named by ?rule=, of the default account or the one ?account= names.
func (s *Server) handleFireSchedules(w http.ResponseWriter, r *http.Request) {
	if name := r.URL.Query().Get("rule"); name != "" {
		fired := 0
		a := s.account
		if id := r.URL.Query().Get("account"); id != "" {
			a = s.lookup(id)
		}
		if a != nil && a.targets.EventBridge.FireRule(name) {
			fired = 1
		}
		awsapi.WriteJSON(w, "application/json", http.StatusOK, map[string]int{"fired": fired})
		return
	}
	awsapi.WriteJSON(w, "application/json", http.StatusOK, map[string]int{"fired": s.FireSchedules()})
}
