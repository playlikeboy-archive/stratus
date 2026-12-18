package sfn

import (
	"context"
	"strings"
)

type createActivityInput struct {
	Name string
	Tags []tag
}

func activityView(a activity) map[string]any {
	return map[string]any{"activityArn": a.arn, "name": a.name, "creationDate": epoch(a.created)}
}

func (s *Service) opCreateActivity(in createActivityInput) (any, error) {
	if in.Name == "" {
		return nil, apiError("MissingRequiredParameter", "name is required.")
	}
	if len(in.Tags) > maxTags {
		return nil, errTooManyTags(s.ActivityARN(in.Name))
	}
	a, err := s.createActivity(in.Name, in.Tags)
	if err != nil {
		return nil, err
	}
	return map[string]any{"activityArn": a.arn, "creationDate": epoch(a.created)}, nil
}

type activityInput struct {
	ActivityArn string //nolint:revive // the wire name
	WorkerName  string
}

func (s *Service) opDeleteActivity(in activityInput) (any, error) {
	return empty{}, s.deleteActivity(in.ActivityArn)
}

func (s *Service) opDescribeActivity(in activityInput) (any, error) {
	a, err := s.describeActivity(in.ActivityArn)
	if err != nil {
		return nil, err
	}
	return activityView(a), nil
}

func (s *Service) opListActivities(in listInput) (any, error) {
	items, next, err := page(s.listActivities(), in.MaxResults, in.NextToken)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, len(items))
	for i, a := range items {
		out[i] = activityView(a)
	}
	return withToken(map[string]any{"activities": out}, next), nil
}

func (s *Service) opGetActivityTask(ctx context.Context, in activityInput) (any, error) {
	if len(in.WorkerName) > 80 {
		return nil, errValidation("workerName must have at most 80 characters")
	}
	token, input, err := s.getActivityTask(ctx, in.ActivityArn, in.WorkerName)
	if err != nil {
		return nil, err
	}
	if token == "" {
		return empty{}, nil
	}
	return map[string]any{"taskToken": token, "input": input}, nil
}

type tagResourceInput struct {
	ResourceArn string //nolint:revive // the wire name
	Tags        []tag
	TagKeys     []string
}

func (s *Service) opTagResource(in tagResourceInput) (any, error) {
	return empty{}, s.tagResource(in.ResourceArn, in.Tags)
}

func (s *Service) opUntagResource(in tagResourceInput) (any, error) {
	return empty{}, s.untagResource(in.ResourceArn, in.TagKeys)
}

func (s *Service) opListTagsForResource(in tagResourceInput) (any, error) {
	tags, err := s.listTags(in.ResourceArn)
	if err != nil {
		return nil, err
	}
	return map[string]any{"tags": tags}, nil
}

func (s *Service) opStartSyncExecution(ctx context.Context, in startExecutionInput) (any, error) {
	v, err := s.startSyncExecution(ctx, in.StateMachineArn, in.Name, in.Input)
	if err != nil {
		return nil, err
	}
	out := map[string]any{
		"executionArn": v.arn, "stateMachineArn": v.machineARN, "name": v.name, "status": v.status,
		"startDate": epoch(v.started), "stopDate": epoch(v.stopped),
		"input": v.input, "inputDetails": map[string]any{"included": true},
		"billingDetails": map[string]any{"billedDurationInMilliseconds": max(v.stopped.Sub(v.started).Milliseconds(), 100),
			"billedMemoryUsedInMB": 64},
	}
	if v.status == statusSucceeded {
		out["output"] = v.output
		out["outputDetails"] = map[string]any{"included": true}
	}
	if v.errName != "" {
		out["error"] = v.errName
	}
	if v.cause != "" {
		out["cause"] = v.cause
	}
	return out, nil
}

type validateInput struct {
	Definition string
	Type       string
	Severity   string
	MaxResults int
}

// opValidateDefinition checks a definition as CreateStateMachine would,
// against the integrations registered now. It reports the first problem.
func (s *Service) opValidateDefinition(in validateInput) (any, error) {
	if in.Definition == "" {
		return nil, apiError("MissingRequiredParameter", "definition is required.")
	}
	if in.Type != "" && in.Type != typeStandard && in.Type != typeExpress {
		return nil, errValidation("Value '" + in.Type + "' at 'type' failed to satisfy constraint: it must be STANDARD or EXPRESS")
	}
	if _, err := s.compile(in.Definition); err != nil {
		msg := strings.TrimPrefix(err.Error(), "InvalidDefinition: Invalid State Machine Definition: ")
		return map[string]any{"result": "FAIL", "truncated": false, "diagnostics": []map[string]any{{
			"severity": "ERROR", "code": "SCHEMA_VALIDATION_FAILED", "message": msg,
		}}}, nil
	}
	return map[string]any{"result": "OK", "truncated": false, "diagnostics": []any{}}, nil
}
