package sfn

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// The Step Functions integration that starts an execution of another state
// machine of this emulator: request-response, .sync (the output as a
// string) and .sync:2 (the output as JSON). .waitForTaskToken goes through
// the request-response integration like every other one.
const startExecutionResource = "arn:aws:states:::states:startExecution"

func (s *Service) registerOwnIntegrations() {
	s.integrations[startExecutionResource] = s.startExecutionTask(syncNone)
	s.integrations[startExecutionResource+".sync"] = s.startExecutionTask(syncString)
	s.integrations[startExecutionResource+".sync:2"] = s.startExecutionTask(syncJSON)
}

type syncMode int

const (
	syncNone   syncMode = iota // return as soon as the execution started
	syncString                 // wait, and report the output as a JSON string
	syncJSON                   // wait, and report the output as JSON
)

type startExecutionParams struct {
	StateMachineArn string //nolint:revive // the wire name
	Name            string
	Input           json.RawMessage
}

func (s *Service) startExecutionTask(mode syncMode) Integration {
	return func(ctx context.Context, parameters json.RawMessage) (json.RawMessage, error) {
		var p startExecutionParams
		if err := json.Unmarshal(parameters, &p); err != nil {
			return nil, &IntegrationError{Name: "StepFunctions.ValidationException", Cause: err.Error()}
		}
		input := "{}"
		if trimmed := strings.TrimSpace(string(p.Input)); trimmed != "" && trimmed != "null" {
			// A JSON string is the input's text; any other value is the input.
			var text string
			if json.Unmarshal(p.Input, &text) == nil {
				input = text
			} else {
				input = trimmed
			}
		}
		e, err := s.startExecution(p.StateMachineArn, p.Name, input)
		if err != nil {
			return nil, stepFunctionsError(err)
		}
		started, err := json.Marshal(map[string]any{"ExecutionArn": e.arn, "StartDate": e.started.UnixMilli()})
		if err != nil || mode == syncNone {
			return started, err
		}
		TaskSubmitted(ctx, started)
		return s.awaitExecution(ctx, e, mode)
	}
}

// awaitExecution waits for the execution to end. If the waiting task is
// stopped first, the execution is stopped too, as Step Functions does for a
// .sync task.
func (s *Service) awaitExecution(ctx context.Context, e *execution, mode syncMode) (json.RawMessage, error) {
	select {
	case <-e.done:
	case <-ctx.Done():
		s.mu.Lock()
		e.abortLocked("States.Aborted", "The execution that started it was stopped.")
		s.mu.Unlock()
		return nil, ctx.Err()
	}
	s.mu.Lock()
	v := e.viewLocked()
	s.mu.Unlock()
	out := describeSync(v, mode)
	body, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	if v.status != statusSucceeded {
		return nil, &IntegrationError{Name: errTaskFailed, Cause: string(body)}
	}
	return body, nil
}

// describeSync is what a .sync task returns: DescribeExecution in PascalCase,
// with the dates in milliseconds.
func describeSync(v execView, mode syncMode) map[string]any {
	out := map[string]any{
		"ExecutionArn": v.arn, "StateMachineArn": v.machineARN, "Name": v.name, "Status": v.status,
		"StartDate": v.started.UnixMilli(), "StopDate": v.stopped.UnixMilli(),
		"Input": v.input, "InputDetails": map[string]any{"Included": true},
	}
	if mode == syncJSON {
		if in, err := decodeJSON(v.input); err == nil {
			out["Input"] = in
		}
	}
	if v.status == statusSucceeded {
		out["Output"] = v.output
		out["OutputDetails"] = map[string]any{"Included": true}
		if mode == syncJSON {
			if o, err := decodeJSON(v.output); err == nil {
				out["Output"] = o
			}
		}
	}
	if v.errName != "" {
		out["Error"] = v.errName
	}
	if v.cause != "" {
		out["Cause"] = v.cause
	}
	return out
}

// stepFunctionsError names an error of the StartExecution call as the
// optimized integration does: "StepFunctions.<Exception>".
func stepFunctionsError(err error) error {
	code := "StepFunctions"
	var ae *awsapi.Error
	if errors.As(err, &ae) {
		code = ae.Code
	}
	if !strings.HasSuffix(code, "Exception") {
		code += "Exception"
	}
	msg := err.Error()
	if ae != nil {
		msg = ae.Message
	}
	return &IntegrationError{Name: "StepFunctions." + code, Cause: msg}
}
