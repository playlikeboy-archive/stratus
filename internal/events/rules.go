package events

import (
	"maps"
	"strings"
	"time"
)

// RuleSpec is what PutRule sets on a rule.
type RuleSpec struct {
	Name               string
	EventBusName       string // a name or an ARN; empty is the default bus
	EventPattern       string
	ScheduleExpression string
	// State is ENABLED (the default), DISABLED or
	// ENABLED_WITH_ALL_CLOUDTRAIL_MANAGEMENT_EVENTS.
	State       string
	Description string
	RoleArn     string
	// Tags are set when the rule is created; PutRule on an existing rule
	// leaves its tags alone, as EventBridge does.
	Tags map[string]string
}

// RuleInfo describes a rule, as DescribeRule does.
type RuleInfo struct {
	Name               string
	Arn                string
	EventBusName       string
	EventPattern       string
	ScheduleExpression string
	State              string
	Description        string
	RoleArn            string
	ManagedBy          string
	CreatedBy          string
}

// PutRule creates a rule or updates the rule of that name, and returns its ARN.
func (s *Service) PutRule(spec RuleSpec) (string, error) {
	if !validRuleName.MatchString(spec.Name) {
		return "", errValidation("1 validation error detected: Value '" + spec.Name + "' at 'name' failed to satisfy constraint: Member must satisfy regular expression pattern: [\\.\\-_A-Za-z0-9]+")
	}
	if spec.EventPattern == "" && spec.ScheduleExpression == "" {
		return "", errValidation("Parameter(s) EventPattern or ScheduleExpression must be specified.")
	}
	state := spec.State
	switch state {
	case "":
		state = stateEnabled
	case stateEnabled, stateDisabled, stateEnabledCloudTrail:
	default:
		return "", errValidation("1 validation error detected: Value '" + state + "' at 'state' failed to satisfy constraint: Member must satisfy enum value set: [ENABLED, DISABLED, ENABLED_WITH_ALL_CLOUDTRAIL_MANAGEMENT_EVENTS]")
	}
	if len(spec.Description) > 512 {
		return "", errValidation("1 validation error detected: Value at 'description' failed to satisfy constraint: Member must have length less than or equal to 512")
	}
	var compiled *pattern
	if spec.EventPattern != "" {
		if len(spec.EventPattern) > 4096 {
			return "", errValidation("1 validation error detected: Value at 'eventPattern' failed to satisfy constraint: Member must have length less than or equal to 4096")
		}
		p, err := compilePattern(spec.EventPattern)
		if err != nil {
			return "", err
		}
		compiled = p
	}
	var sched schedule
	if spec.ScheduleExpression != "" {
		parsed, err := parseRuleSchedule(spec.ScheduleExpression)
		if err != nil {
			return "", err
		}
		sched = parsed
	}
	if err := checkTags(spec.Tags); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.busLocked(spec.EventBusName)
	if err != nil {
		return "", err
	}
	if sched != nil && b.name != DefaultBus {
		return "", errValidation("ScheduleExpression is supported only on the default event bus.")
	}
	r, exists := b.rules[spec.Name]
	if !exists {
		r = &rule{name: spec.Name, arn: s.RuleARN(b.name, spec.Name), bus: b.name, tags: maps.Clone(spec.Tags)}
		if r.tags == nil {
			r.tags = map[string]string{}
		}
		b.rules[spec.Name] = r
	}
	rescheduled := !exists || r.schedule != spec.ScheduleExpression || r.enabled() != (state != stateDisabled)
	r.description, r.pattern, r.compiled = spec.Description, spec.EventPattern, compiled
	r.schedule, r.sched, r.state, r.roleARN = spec.ScheduleExpression, sched, state, spec.RoleArn
	if rescheduled {
		r.next = nextFire(r, s.clock.Now())
	}
	return r.arn, nil
}

// nextFire is when a scheduled rule fires first from now on: a rate's
// period after now, or the next time of a cron expression.
func nextFire(r *rule, now time.Time) time.Time {
	if r.sched == nil || !r.enabled() {
		return time.Time{}
	}
	return r.sched.next(now)
}

// DescribeRule describes a rule.
func (s *Service) DescribeRule(busRef, name string) (RuleInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, r, err := s.ruleLocked(busRef, name)
	if err != nil {
		return RuleInfo{}, err
	}
	return s.ruleInfo(r), nil
}

func (s *Service) ruleInfo(r *rule) RuleInfo {
	return RuleInfo{
		Name: r.name, Arn: r.arn, EventBusName: r.bus, EventPattern: r.pattern, ScheduleExpression: r.schedule,
		State: r.state, Description: r.description, RoleArn: r.roleARN, ManagedBy: r.managedBy,
		CreatedBy: s.identity.Account,
	}
}

// DeleteRule deletes a rule. A rule that still has targets is refused, as
// EventBridge does: they must be removed first. Deleting a rule that does
// not exist succeeds.
func (s *Service) DeleteRule(busRef, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.busLocked(busRef)
	if err != nil {
		return err
	}
	r, ok := b.rules[name]
	if !ok {
		return nil
	}
	if len(r.targets) > 0 {
		return errValidation("Rule can't be deleted since it has targets.")
	}
	delete(b.rules, name)
	return nil
}

// ListRules lists the rules of a bus whose names start with prefix.
func (s *Service) ListRules(busRef, prefix string) ([]RuleInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.busLocked(busRef)
	if err != nil {
		return nil, err
	}
	var out []RuleInfo
	for _, r := range sortedRules(b.rules) {
		if strings.HasPrefix(r.name, prefix) {
			out = append(out, s.ruleInfo(r))
		}
	}
	return out, nil
}

// SetRuleState enables or disables a rule.
func (s *Service) SetRuleState(busRef, name string, enabled bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, r, err := s.ruleLocked(busRef, name)
	if err != nil {
		return err
	}
	state := stateDisabled
	if enabled {
		state = stateEnabled
		if r.state == stateEnabledCloudTrail {
			state = r.state
		}
	}
	was := r.enabled()
	r.state = state
	if was != enabled {
		r.next = nextFire(r, s.clock.Now())
	}
	return nil
}

// TestEventPattern reports whether an event matches a pattern.
func (s *Service) TestEventPattern(eventJSON, patternJSON string) (bool, error) {
	p, err := compilePattern(patternJSON)
	if err != nil {
		return false, err
	}
	ev, err := decodeJSON([]byte(eventJSON))
	obj, isObject := ev.(map[string]any)
	if err != nil || !isObject {
		return false, errValidation("Parameter Event is not valid.")
	}
	for _, field := range []string{"id", "account", "source", "time", "region", "detail-type"} {
		if _, ok := obj[field]; !ok {
			return false, errValidation("Parameter Event is not valid. Reason: Provided Event is missing required field " + field + ".")
		}
	}
	if r, ok := obj["resources"]; ok {
		if _, isList := r.([]any); !isList {
			return false, errValidation("Parameter Event is not valid. Reason: resources must be an array.")
		}
	}
	return p.matches(ev), nil
}
