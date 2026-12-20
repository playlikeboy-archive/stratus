package events

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"
)

// BusInfo describes a bus, as DescribeEventBus does.
type BusInfo struct {
	Name        string
	Arn         string
	Description string
	Policy      string
	Created     time.Time
	Modified    time.Time
}

// CreateEventBus creates a bus and returns its ARN.
func (s *Service) CreateEventBus(name, description string, tags map[string]string) (string, error) {
	if !validBusName.MatchString(name) {
		return "", errValidation("1 validation error detected: Value '" + name + "' at 'name' failed to satisfy constraint: Member must satisfy regular expression pattern: [/\\.\\-_A-Za-z0-9]+")
	}
	if name == DefaultBus {
		return "", errValidation("Event bus name must not be default.")
	}
	if strings.HasPrefix(name, "aws.") {
		return "", errValidation("Partner event buses are not emulated: an event bus name must not start with aws.")
	}
	if len(description) > 512 {
		return "", errValidation("1 validation error detected: Value at 'description' failed to satisfy constraint: Member must have length less than or equal to 512")
	}
	if err := checkTags(tags); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.buses[name]; ok {
		return "", errAlreadyExists("Event bus " + name + " already exists.")
	}
	b := s.newBus(name, s.clock.Now())
	b.description = description
	maps.Copy(b.tags, tags)
	s.buses[name] = b
	return b.arn, nil
}

// UpdateEventBus changes a bus's description.
func (s *Service) UpdateEventBus(ref, description string) (BusInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.busLocked(ref)
	if err != nil {
		return BusInfo{}, err
	}
	b.description = description
	b.modified = s.clock.Now()
	return b.info(), nil
}

// DeleteEventBus deletes a bus with its rules. The default bus cannot be
// deleted; a bus that does not exist is deleted without an error.
func (s *Service) DeleteEventBus(name string) error {
	if name == DefaultBus {
		return errValidation("Cannot delete event bus default.")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.buses, name)
	return nil
}

// DescribeEventBus describes a bus.
func (s *Service) DescribeEventBus(ref string) (BusInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.busLocked(ref)
	if err != nil {
		return BusInfo{}, err
	}
	return b.info(), nil
}

func (b *bus) info() BusInfo {
	return BusInfo{
		Name: b.name, Arn: b.arn, Description: b.description, Policy: b.policy.text(),
		Created: b.created, Modified: b.modified,
	}
}

// ListEventBuses lists the buses whose names start with prefix.
func (s *Service) ListEventBuses(prefix string) []BusInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []BusInfo
	for _, b := range sortedBuses(s.buses) {
		if strings.HasPrefix(b.name, prefix) {
			out = append(out, b.info())
		}
	}
	return out
}

// policy is a bus's resource policy, which PutPermission and
// RemovePermission edit. It is stored and returned, and
// evaluated only with IAM enforcement on.
type policy struct {
	Version   string      `json:"Version"`
	Statement []statement `json:"Statement"`
}

type statement struct {
	Sid       string          `json:"Sid"`
	Effect    string          `json:"Effect"`
	Principal json.RawMessage `json:"Principal"`
	Action    json.RawMessage `json:"Action"`
	Resource  json.RawMessage `json:"Resource"`
	Condition json.RawMessage `json:"Condition,omitempty"`
}

func (p *policy) text() string {
	if p == nil || len(p.Statement) == 0 {
		return ""
	}
	out, _ := marshal(p) // plain structs always marshal
	return string(out)
}

// PermissionInput is what PutPermission takes: a whole Policy, or a
// statement to add of Action, Principal, StatementId and Condition.
type PermissionInput struct {
	EventBusName string
	Action       string
	Principal    string
	StatementID  string
	Condition    json.RawMessage
	Policy       string
}

const maxPolicyLength = 10240

// PutPermission adds a statement to a bus's policy, or replaces the policy.
func (s *Service) PutPermission(in PermissionInput) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.busLocked(in.EventBusName)
	if err != nil {
		return err
	}
	if in.Policy != "" {
		if len(in.Policy) > maxPolicyLength {
			return errPolicyLength()
		}
		var p policy
		if err := json.Unmarshal([]byte(in.Policy), &p); err != nil {
			return errValidation("Parameter Policy is not valid. Reason: " + err.Error())
		}
		b.policy = &p
		b.modified = s.clock.Now()
		return nil
	}
	switch {
	case in.Action != "events:PutEvents":
		return errValidation("Provided value in parameter 'action' is not supported.")
	case !validStatement.MatchString(in.StatementID):
		return errValidation("1 validation error detected: Value at 'statementId' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9-_]+")
	case !validPrincipal.MatchString(in.Principal):
		return errValidation("1 validation error detected: Value at 'principal' failed to satisfy constraint: Member must satisfy regular expression pattern: (\\d{12}|\\*)")
	}
	principal := `"*"`
	if in.Principal != "*" {
		principal = `{"AWS":"arn:aws:iam::` + in.Principal + `:root"}`
	}
	st := statement{
		Sid: in.StatementID, Effect: "Allow", Principal: json.RawMessage(principal),
		Action: json.RawMessage(`"events:PutEvents"`), Resource: quoteJSON(b.arn), Condition: in.Condition,
	}
	p := policy{Version: "2012-10-17"}
	if b.policy != nil {
		p.Statement = slices.DeleteFunc(slices.Clone(b.policy.Statement), func(x statement) bool { return x.Sid == in.StatementID })
	}
	p.Statement = append(p.Statement, st)
	if len(p.text()) > maxPolicyLength {
		return errPolicyLength()
	}
	b.policy = &p
	b.modified = s.clock.Now()
	return nil
}

// RemovePermission removes a statement of a bus's policy, or every one.
func (s *Service) RemovePermission(busRef, statementID string, all bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.busLocked(busRef)
	if err != nil {
		return err
	}
	if all {
		b.policy = nil
		b.modified = s.clock.Now()
		return nil
	}
	if b.policy == nil || !slices.ContainsFunc(b.policy.Statement, func(x statement) bool { return x.Sid == statementID }) {
		return errNotFound("Statement with the provided id does not exist.")
	}
	b.policy.Statement = slices.DeleteFunc(b.policy.Statement, func(x statement) bool { return x.Sid == statementID })
	b.modified = s.clock.Now()
	return nil
}

const (
	maxTags     = 50
	maxTagKey   = 128
	maxTagValue = 256
)

func checkTags(tags map[string]string) error {
	if len(tags) > maxTags {
		return errLimitExceeded("Request would exceed the maximum number of tags allowed for this resource.")
	}
	for key, value := range tags {
		if key == "" || len(key) > maxTagKey || strings.HasPrefix(strings.ToLower(key), "aws:") {
			return errValidation("Invalid tag key: a tag key is 1 to 128 characters and does not start with aws:")
		}
		if len(value) > maxTagValue {
			return errValidation("Invalid tag value: a tag value is at most 256 characters")
		}
	}
	return nil
}

// taggedLocked finds the tags of the bus or rule an ARN names.
func (s *Service) taggedLocked(arn string) (*map[string]string, error) {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[2] != "events" {
		return nil, errValidation("Parameter ResourceARN is not valid.")
	}
	notFound := errNotFound("Resource " + arn + " does not exist.")
	if parts[3] != s.identity.Region || parts[4] != s.identity.Account {
		return nil, notFound
	}
	resource := parts[5]
	switch {
	case strings.HasPrefix(resource, "event-bus/"):
		if b, ok := s.buses[strings.TrimPrefix(resource, "event-bus/")]; ok {
			return &b.tags, nil
		}
	case strings.HasPrefix(resource, "rule/"):
		path := strings.TrimPrefix(resource, "rule/")
		busName, name := DefaultBus, path
		if i := strings.LastIndexByte(path, '/'); i >= 0 {
			busName, name = path[:i], path[i+1:]
		}
		if b, ok := s.buses[busName]; ok {
			if r, ok := b.rules[name]; ok {
				return &r.tags, nil
			}
		}
	}
	return nil, notFound
}

// TagResource adds tags to a bus or a rule.
func (s *Service) TagResource(arn string, tags map[string]string) error {
	if err := checkTags(tags); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.taggedLocked(arn)
	if err != nil {
		return err
	}
	next := maps.Clone(*t)
	maps.Copy(next, tags)
	if len(next) > maxTags {
		return errLimitExceeded("Request would exceed the maximum number of tags allowed for this resource.")
	}
	*t = next
	return nil
}

// UntagResource removes tags from a bus or a rule.
func (s *Service) UntagResource(arn string, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.taggedLocked(arn)
	if err != nil {
		return err
	}
	for _, k := range keys {
		delete(*t, k)
	}
	return nil
}

// Tags returns the tags of a bus or a rule.
func (s *Service) Tags(arn string) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.taggedLocked(arn)
	if err != nil {
		return nil, err
	}
	return maps.Clone(*t), nil
}
