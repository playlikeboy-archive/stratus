package events

import (
	"encoding/json"
	"strings"
)

// Target is a rule's target in its wire form. The parameters of target types
// the emulator does not deliver to are stored and returned as they were sent.
type Target struct {
	ID                string             `json:"Id"`
	Arn               string             `json:"Arn"`
	RoleArn           string             `json:"RoleArn,omitempty"`
	Input             string             `json:"Input,omitempty"`
	InputPath         string             `json:"InputPath,omitempty"`
	InputTransformer  *InputTransformer  `json:"InputTransformer,omitempty"`
	SqsParameters     *SqsParameters     `json:"SqsParameters,omitempty"`
	KinesisParameters *KinesisParameters `json:"KinesisParameters,omitempty"`
	DeadLetterConfig  *DeadLetterConfig  `json:"DeadLetterConfig,omitempty"`
	// RetryPolicy is stored and returned; delivery is never retried.
	RetryPolicy *RetryPolicy `json:"RetryPolicy,omitempty"`

	EcsParameters               json.RawMessage `json:"EcsParameters,omitempty"`
	BatchParameters             json.RawMessage `json:"BatchParameters,omitempty"`
	HttpParameters              json.RawMessage `json:"HttpParameters,omitempty"` //nolint:revive // the wire name
	RunCommandParameters        json.RawMessage `json:"RunCommandParameters,omitempty"`
	RedshiftDataParameters      json.RawMessage `json:"RedshiftDataParameters,omitempty"`
	SageMakerPipelineParameters json.RawMessage `json:"SageMakerPipelineParameters,omitempty"`
	AppSyncParameters           json.RawMessage `json:"AppSyncParameters,omitempty"`
}

// SqsParameters is the message group of a FIFO queue target.
type SqsParameters struct {
	MessageGroupID string `json:"MessageGroupId,omitempty"`
}

// KinesisParameters names the partition key of a stream target.
type KinesisParameters struct {
	PartitionKeyPath string `json:"PartitionKeyPath"`
}

// DeadLetterConfig names the SQS queue an event goes to when its delivery fails.
type DeadLetterConfig struct {
	Arn string `json:"Arn,omitempty"`
}

// RetryPolicy is stored, not applied.
type RetryPolicy struct {
	MaximumRetryAttempts     *int `json:"MaximumRetryAttempts,omitempty"`
	MaximumEventAgeInSeconds *int `json:"MaximumEventAgeInSeconds,omitempty"`
}

// FailedTarget is a target PutTargets or RemoveTargets could not handle.
type FailedTarget struct {
	TargetID     string `json:"TargetId"`
	ErrorCode    string `json:"ErrorCode"`
	ErrorMessage string `json:"ErrorMessage"`
}

// validate checks one target as PutTargets does.
func (t Target) validate() error {
	if !validTargetID.MatchString(t.ID) {
		return errValidation("1 validation error detected: Value '" + t.ID + "' at 'targets.member.id' failed to satisfy constraint: Member must satisfy regular expression pattern: [\\.\\-_A-Za-z0-9]+")
	}
	if t.Arn == "" || len(t.Arn) > 1600 {
		return errValidation("1 validation error detected: Value at 'targets.member.arn' failed to satisfy constraint: Member must have length between 1 and 1600")
	}
	service, resource := arnParts(t.Arn)
	if service == "" {
		return errValidation("Parameter " + t.Arn + " is not valid. Reason: Provided Arn is not in correct format.")
	}
	set := 0
	for _, given := range []bool{t.Input != "", t.InputPath != "", t.InputTransformer != nil} {
		if given {
			set++
		}
	}
	if set > 1 {
		return errValidation("Only one of Input, InputPath, or InputTransformer must be provided for target " + t.ID + ".")
	}
	if t.Input != "" && !json.Valid([]byte(t.Input)) {
		return errValidation("Parameter Input is not valid. Reason: Input is not valid JSON for target " + t.ID + ".")
	}
	if t.InputPath != "" {
		if _, ok := parsePath(t.InputPath); !ok {
			return errValidation("Parameter InputPath is not valid. Reason: InputPath is not a valid JSON path for target " + t.ID + ".")
		}
	}
	if t.InputTransformer != nil {
		if err := t.InputTransformer.validate(); err != nil {
			return err
		}
	}
	if service == "sqs" && strings.HasSuffix(resource, ".fifo") && (t.SqsParameters == nil || t.SqsParameters.MessageGroupID == "") {
		return errValidation("Parameter(s) SqsParameters must be specified for target: " + t.ID + ".")
	}
	if t.SqsParameters != nil && service != "sqs" {
		return errValidation("Parameter(s) SqsParameters not valid for target: " + t.ID + ".")
	}
	if t.KinesisParameters != nil {
		if service != "kinesis" {
			return errValidation("Parameter(s) KinesisParameters not valid for target: " + t.ID + ".")
		}
		if _, ok := parsePath(t.KinesisParameters.PartitionKeyPath); !ok {
			return errValidation("Parameter PartitionKeyPath is not valid for target: " + t.ID + ".")
		}
	}
	if t.DeadLetterConfig != nil && t.DeadLetterConfig.Arn != "" {
		if dlq, _ := arnParts(t.DeadLetterConfig.Arn); dlq != "sqs" {
			return errValidation("Parameter DeadLetterConfig is not valid. Reason: the dead-letter queue must be an SQS queue ARN.")
		}
	}
	if p := t.RetryPolicy; p != nil {
		if p.MaximumRetryAttempts != nil && (*p.MaximumRetryAttempts < 0 || *p.MaximumRetryAttempts > 185) {
			return errValidation("1 validation error detected: Value at 'targets.member.retryPolicy.maximumRetryAttempts' failed to satisfy constraint: Member must have value between 0 and 185")
		}
		if p.MaximumEventAgeInSeconds != nil && (*p.MaximumEventAgeInSeconds < 60 || *p.MaximumEventAgeInSeconds > 86400) {
			return errValidation("1 validation error detected: Value at 'targets.member.retryPolicy.maximumEventAgeInSeconds' failed to satisfy constraint: Member must have value between 60 and 86400")
		}
	}
	return nil
}

// PutTargets adds targets to a rule, or replaces those of the same ids.
func (s *Service) PutTargets(busRef, ruleName string, targets []Target) ([]FailedTarget, error) {
	if len(targets) == 0 || len(targets) > 10 {
		return nil, errValidation("1 validation error detected: Value at 'targets' failed to satisfy constraint: Member must have length between 1 and 10")
	}
	seen := map[string]bool{}
	for _, t := range targets {
		if err := t.validate(); err != nil {
			return nil, err
		}
		if seen[t.ID] {
			return nil, errValidation("The same target id is given twice: " + t.ID + ".")
		}
		seen[t.ID] = true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, r, err := s.ruleLocked(busRef, ruleName)
	if err != nil {
		return nil, err
	}
	next := append([]Target(nil), r.targets...)
	for _, t := range targets {
		replaced := false
		for i := range next {
			if next[i].ID == t.ID {
				next[i], replaced = t, true
				break
			}
		}
		if !replaced {
			next = append(next, t)
		}
	}
	if len(next) > maxTargetsPerRule {
		return nil, errLimitExceeded("The requested resource exceeds the maximum number allowed.")
	}
	r.targets = next
	return []FailedTarget{}, nil
}

// RemoveTargets removes targets of a rule by id; an id the rule does not
// have is ignored.
func (s *Service) RemoveTargets(busRef, ruleName string, ids []string) ([]FailedTarget, error) {
	if len(ids) == 0 || len(ids) > 100 {
		return nil, errValidation("1 validation error detected: Value at 'ids' failed to satisfy constraint: Member must have length between 1 and 100")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, r, err := s.ruleLocked(busRef, ruleName)
	if err != nil {
		return nil, err
	}
	drop := map[string]bool{}
	for _, id := range ids {
		drop[id] = true
	}
	kept := r.targets[:0:0]
	for _, t := range r.targets {
		if !drop[t.ID] {
			kept = append(kept, t)
		}
	}
	r.targets = kept
	return []FailedTarget{}, nil
}

// Targets returns the targets of a rule.
func (s *Service) Targets(busRef, ruleName string) ([]Target, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, r, err := s.ruleLocked(busRef, ruleName)
	if err != nil {
		return nil, err
	}
	return append([]Target(nil), r.targets...), nil
}

// ruleNamesByTarget lists the rules of a bus with a target of this ARN.
func (s *Service) ruleNamesByTarget(busRef, targetARN string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.busLocked(busRef)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, r := range sortedRules(b.rules) {
		for _, t := range r.targets {
			if t.Arn == targetARN {
				names = append(names, r.name)
				break
			}
		}
	}
	return names, nil
}
