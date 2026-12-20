package events

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

const (
	contentType = "application/x-amz-json-1.1"
	// maxRequestBytes bounds a request body. It is above the 1 MB that
	// PutEvents entries may total, so that a request near that limit, with
	// its JSON quoting, reaches the size check that answers as EventBridge.
	maxRequestBytes = 8 << 20
	defaultPageSize = 100
)

type operation func(s *Service, body []byte) (any, error)

var operations = map[string]operation{
	"CreateEventBus":        op((*Service).createEventBusOp),
	"UpdateEventBus":        op((*Service).updateEventBusOp),
	"DeleteEventBus":        op((*Service).deleteEventBusOp),
	"DescribeEventBus":      op((*Service).describeEventBusOp),
	"ListEventBuses":        op((*Service).listEventBusesOp),
	"PutPermission":         op((*Service).putPermissionOp),
	"RemovePermission":      op((*Service).removePermissionOp),
	"PutRule":               op((*Service).putRuleOp),
	"DescribeRule":          op((*Service).describeRuleOp),
	"DeleteRule":            op((*Service).deleteRuleOp),
	"ListRules":             op((*Service).listRulesOp),
	"EnableRule":            op((*Service).enableRuleOp),
	"DisableRule":           op((*Service).disableRuleOp),
	"ListRuleNamesByTarget": op((*Service).listRuleNamesByTargetOp),
	"PutTargets":            op((*Service).putTargetsOp),
	"RemoveTargets":         op((*Service).removeTargetsOp),
	"ListTargetsByRule":     op((*Service).listTargetsByRuleOp),
	"TagResource":           op((*Service).tagResourceOp),
	"UntagResource":         op((*Service).untagResourceOp),
	"ListTagsForResource":   op((*Service).listTagsForResourceOp),
	"TestEventPattern":      op((*Service).testEventPatternOp),
	"PutEvents":             op((*Service).putEventsOp),
}

// op adapts a typed operation: it decodes the request body into In.
func op[In any](fn func(*Service, In) (any, error)) operation {
	return func(s *Service, body []byte) (any, error) {
		var in In
		if len(body) > 0 {
			if err := json.Unmarshal(body, &in); err != nil {
				return nil, errSerialization("The request body is not valid JSON for this operation: " + err.Error())
			}
		}
		return fn(s, in)
	}
}

func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	out, err := s.serve(w, r)
	if err != nil {
		var apiErr *awsapi.Error
		if !errors.As(err, &apiErr) {
			apiErr = &awsapi.Error{Status: http.StatusInternalServerError, Code: "InternalException", Message: err.Error()}
		}
		awsapi.WriteJSON(w, contentType, apiErr.Status, map[string]string{"__type": apiErr.Code, "message": apiErr.Message})
		return
	}
	awsapi.WriteJSON(w, contentType, http.StatusOK, out)
}

func (s *Service) serve(w http.ResponseWriter, r *http.Request) (any, error) {
	target := r.Header.Get("X-Amz-Target")
	if target == "" {
		return nil, errValidation("stratus speaks only the EventBridge JSON protocol: the request has no X-Amz-Target header.")
	}
	name := strings.TrimPrefix(target, s.TargetPrefix())
	handle, ok := operations[name]
	if !ok {
		return nil, errUnsupported(name)
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBytes))
	if err != nil {
		return nil, errValidation("The request body could not be read or is too large.")
	}
	if s.authz != nil {
		if err := s.authorize(r, name, body); err != nil {
			return nil, err
		}
	}
	if s.faults != nil {
		if err := s.fault(r, name, body); err != nil {
			return nil, err
		}
	}
	return handle(s, body)
}

type empty struct{}

// epoch renders a time as the epoch seconds the JSON protocol uses.
func epoch(t time.Time) float64 { return float64(t.UnixMilli()) / 1000 }

// page returns the items from the token's position, at most limit of them,
// and the token of the next page.
func page[T any](items []T, token string, limit *int) ([]T, *string, error) {
	n := defaultPageSize
	if limit != nil {
		if *limit < 1 || *limit > 100 {
			return nil, nil, errValidation("1 validation error detected: Value at 'limit' failed to satisfy constraint: Member must have value between 1 and 100")
		}
		n = *limit
	}
	start := 0
	if token != "" {
		raw, err := base64.RawURLEncoding.DecodeString(token)
		if err != nil {
			return nil, nil, errValidation("The NextToken is not valid.")
		}
		if err := json.Unmarshal(raw, &start); err != nil || start < 0 || start > len(items) {
			return nil, nil, errValidation("The NextToken is not valid.")
		}
	}
	end := min(start+n, len(items))
	var next *string
	if end < len(items) {
		raw, _ := json.Marshal(end)
		t := base64.RawURLEncoding.EncodeToString(raw)
		next = &t
	}
	return items[start:end], next, nil
}

type tag struct {
	Key   string `json:"Key"`
	Value string `json:"Value"`
}

func tagMap(tags []tag) map[string]string {
	if tags == nil {
		return nil
	}
	out := make(map[string]string, len(tags))
	for _, t := range tags {
		out[t.Key] = t.Value
	}
	return out
}

// --- buses

type busOutput struct {
	Name             string   `json:"Name"`
	Arn              string   `json:"Arn"`
	Description      string   `json:"Description,omitempty"`
	Policy           string   `json:"Policy,omitempty"`
	CreationTime     *float64 `json:"CreationTime,omitempty"`
	LastModifiedTime *float64 `json:"LastModifiedTime,omitempty"`
}

func busWire(b BusInfo) busOutput {
	created, modified := epoch(b.Created), epoch(b.Modified)
	return busOutput{Name: b.Name, Arn: b.Arn, Description: b.Description, Policy: b.Policy, CreationTime: &created, LastModifiedTime: &modified}
}

func (s *Service) createEventBusOp(in struct {
	Name            string
	Description     string
	EventSourceName string
	Tags            []tag
}) (any, error) {
	if in.EventSourceName != "" {
		return nil, errUnsupported("CreateEventBus with an EventSourceName (partner event buses)")
	}
	arn, err := s.CreateEventBus(in.Name, in.Description, tagMap(in.Tags))
	if err != nil {
		return nil, err
	}
	return map[string]string{"EventBusArn": arn, "Description": in.Description}, nil
}

func (s *Service) updateEventBusOp(in struct {
	Name        string
	Description string
}) (any, error) {
	b, err := s.UpdateEventBus(in.Name, in.Description)
	if err != nil {
		return nil, err
	}
	return map[string]string{"Name": b.Name, "Arn": b.Arn, "Description": b.Description}, nil
}

func (s *Service) deleteEventBusOp(in struct{ Name string }) (any, error) {
	return empty{}, s.DeleteEventBus(in.Name)
}

func (s *Service) describeEventBusOp(in struct{ Name string }) (any, error) {
	b, err := s.DescribeEventBus(in.Name)
	if err != nil {
		return nil, err
	}
	return busWire(b), nil
}

func (s *Service) listEventBusesOp(in struct {
	NamePrefix string
	NextToken  string
	Limit      *int
}) (any, error) {
	buses, next, err := page(s.ListEventBuses(in.NamePrefix), in.NextToken, in.Limit)
	if err != nil {
		return nil, err
	}
	out := make([]busOutput, len(buses))
	for i, b := range buses {
		out[i] = busWire(b)
	}
	return struct {
		EventBuses []busOutput `json:"EventBuses"`
		NextToken  *string     `json:"NextToken,omitempty"`
	}{out, next}, nil
}

func (s *Service) putPermissionOp(in struct {
	EventBusName string
	Action       string
	Principal    string
	StatementID  string `json:"StatementId"`
	Condition    json.RawMessage
	Policy       string
}) (any, error) {
	return empty{}, s.PutPermission(PermissionInput{
		EventBusName: in.EventBusName, Action: in.Action, Principal: in.Principal,
		StatementID: in.StatementID, Condition: in.Condition, Policy: in.Policy,
	})
}

func (s *Service) removePermissionOp(in struct {
	EventBusName         string
	StatementID          string `json:"StatementId"`
	RemoveAllPermissions bool
}) (any, error) {
	return empty{}, s.RemovePermission(in.EventBusName, in.StatementID, in.RemoveAllPermissions)
}

// --- rules

type ruleOutput struct {
	Name               string `json:"Name"`
	Arn                string `json:"Arn"`
	EventPattern       string `json:"EventPattern,omitempty"`
	ScheduleExpression string `json:"ScheduleExpression,omitempty"`
	State              string `json:"State"`
	Description        string `json:"Description,omitempty"`
	RoleArn            string `json:"RoleArn,omitempty"`
	ManagedBy          string `json:"ManagedBy,omitempty"`
	EventBusName       string `json:"EventBusName"`
	CreatedBy          string `json:"CreatedBy,omitempty"`
}

func ruleWire(r RuleInfo) ruleOutput {
	return ruleOutput{
		Name: r.Name, Arn: r.Arn, EventPattern: r.EventPattern, ScheduleExpression: r.ScheduleExpression,
		State: r.State, Description: r.Description, RoleArn: r.RoleArn, ManagedBy: r.ManagedBy,
		EventBusName: r.EventBusName, CreatedBy: r.CreatedBy,
	}
}

func (s *Service) putRuleOp(in struct {
	Name               string
	EventPattern       string
	ScheduleExpression string
	State              string
	Description        string
	RoleArn            string
	Tags               []tag
	EventBusName       string
}) (any, error) {
	arn, err := s.PutRule(RuleSpec{
		Name: in.Name, EventBusName: in.EventBusName, EventPattern: in.EventPattern,
		ScheduleExpression: in.ScheduleExpression, State: in.State, Description: in.Description,
		RoleArn: in.RoleArn, Tags: tagMap(in.Tags),
	})
	if err != nil {
		return nil, err
	}
	return map[string]string{"RuleArn": arn}, nil
}

type ruleRef struct {
	Name         string
	EventBusName string
}

func (s *Service) describeRuleOp(in ruleRef) (any, error) {
	r, err := s.DescribeRule(in.EventBusName, in.Name)
	if err != nil {
		return nil, err
	}
	return ruleWire(r), nil
}

func (s *Service) deleteRuleOp(in struct {
	Name         string
	EventBusName string
	Force        bool
}) (any, error) {
	return empty{}, s.DeleteRule(in.EventBusName, in.Name)
}

func (s *Service) listRulesOp(in struct {
	NamePrefix   string
	EventBusName string
	NextToken    string
	Limit        *int
}) (any, error) {
	rules, err := s.ListRules(in.EventBusName, in.NamePrefix)
	if err != nil {
		return nil, err
	}
	rules, next, err := page(rules, in.NextToken, in.Limit)
	if err != nil {
		return nil, err
	}
	out := make([]ruleOutput, len(rules))
	for i, r := range rules {
		out[i] = ruleWire(r)
	}
	return struct {
		Rules     []ruleOutput `json:"Rules"`
		NextToken *string      `json:"NextToken,omitempty"`
	}{out, next}, nil
}

func (s *Service) enableRuleOp(in ruleRef) (any, error) {
	return empty{}, s.SetRuleState(in.EventBusName, in.Name, true)
}

func (s *Service) disableRuleOp(in ruleRef) (any, error) {
	return empty{}, s.SetRuleState(in.EventBusName, in.Name, false)
}

func (s *Service) listRuleNamesByTargetOp(in struct {
	TargetArn    string
	EventBusName string
	NextToken    string
	Limit        *int
}) (any, error) {
	if in.TargetArn == "" {
		return nil, errValidation("1 validation error detected: Value null at 'targetArn' failed to satisfy constraint: Member must not be null")
	}
	names, err := s.ruleNamesByTarget(in.EventBusName, in.TargetArn)
	if err != nil {
		return nil, err
	}
	names, next, err := page(names, in.NextToken, in.Limit)
	if err != nil {
		return nil, err
	}
	if names == nil {
		names = []string{}
	}
	return struct {
		RuleNames []string `json:"RuleNames"`
		NextToken *string  `json:"NextToken,omitempty"`
	}{names, next}, nil
}

func (s *Service) testEventPatternOp(in struct {
	EventPattern string
	Event        string
}) (any, error) {
	ok, err := s.TestEventPattern(in.Event, in.EventPattern)
	if err != nil {
		return nil, err
	}
	return map[string]bool{"Result": ok}, nil
}

// --- targets

type targetsResult struct {
	FailedEntryCount int            `json:"FailedEntryCount"`
	FailedEntries    []FailedTarget `json:"FailedEntries"`
}

func (s *Service) putTargetsOp(in struct {
	Rule         string
	EventBusName string
	Targets      []Target
}) (any, error) {
	failed, err := s.PutTargets(in.EventBusName, in.Rule, in.Targets)
	if err != nil {
		return nil, err
	}
	return targetsResult{len(failed), failed}, nil
}

func (s *Service) removeTargetsOp(in struct {
	Rule         string
	EventBusName string
	Ids          []string //nolint:revive // the wire name
	Force        bool
}) (any, error) {
	failed, err := s.RemoveTargets(in.EventBusName, in.Rule, in.Ids)
	if err != nil {
		return nil, err
	}
	return targetsResult{len(failed), failed}, nil
}

func (s *Service) listTargetsByRuleOp(in struct {
	Rule         string
	EventBusName string
	NextToken    string
	Limit        *int
}) (any, error) {
	targets, err := s.Targets(in.EventBusName, in.Rule)
	if err != nil {
		return nil, err
	}
	targets, next, err := page(targets, in.NextToken, in.Limit)
	if err != nil {
		return nil, err
	}
	if targets == nil {
		targets = []Target{}
	}
	return struct {
		Targets   []Target `json:"Targets"`
		NextToken *string  `json:"NextToken,omitempty"`
	}{targets, next}, nil
}

// --- tags

func (s *Service) tagResourceOp(in struct {
	ResourceARN string
	Tags        []tag
}) (any, error) {
	return empty{}, s.TagResource(in.ResourceARN, tagMap(in.Tags))
}

func (s *Service) untagResourceOp(in struct {
	ResourceARN string
	TagKeys     []string
}) (any, error) {
	return empty{}, s.UntagResource(in.ResourceARN, in.TagKeys)
}

func (s *Service) listTagsForResourceOp(in struct{ ResourceARN string }) (any, error) {
	tags, err := s.Tags(in.ResourceARN)
	if err != nil {
		return nil, err
	}
	out := make([]tag, 0, len(tags))
	for k, v := range tags {
		out = append(out, tag{k, v})
	}
	sortTags(out)
	return map[string][]tag{"Tags": out}, nil
}

func sortTags(tags []tag) {
	for i := 1; i < len(tags); i++ {
		for j := i; j > 0 && tags[j].Key < tags[j-1].Key; j-- {
			tags[j], tags[j-1] = tags[j-1], tags[j]
		}
	}
}

// --- events

type putEventsEntry struct {
	Source       string
	DetailType   string
	Detail       string
	Resources    []string
	EventBusName string
	Time         *float64
	TraceHeader  string
}

type putEventsResultEntry struct {
	EventID      string `json:"EventId,omitempty"`
	ErrorCode    string `json:"ErrorCode,omitempty"`
	ErrorMessage string `json:"ErrorMessage,omitempty"`
}

func (s *Service) putEventsOp(in struct {
	Entries    []putEventsEntry
	EndpointID string `json:"EndpointId"`
}) (any, error) {
	if in.EndpointID != "" {
		return nil, errUnsupported("PutEvents with an EndpointId (global endpoints)")
	}
	entries := make([]Entry, len(in.Entries))
	for i, e := range in.Entries {
		entries[i] = Entry{Source: e.Source, DetailType: e.DetailType, Detail: e.Detail, Resources: e.Resources, EventBusName: e.EventBusName}
		if e.Time != nil {
			entries[i].Time = time.UnixMilli(int64(*e.Time * 1000))
		}
	}
	res, err := s.putEvents(entries, false)
	if err != nil {
		return nil, err
	}
	out := make([]putEventsResultEntry, len(res.Entries))
	for i, e := range res.Entries {
		out[i] = putEventsResultEntry(e)
	}
	return struct {
		FailedEntryCount int                    `json:"FailedEntryCount"`
		Entries          []putEventsResultEntry `json:"Entries"`
	}{res.FailedEntryCount, out}, nil
}
