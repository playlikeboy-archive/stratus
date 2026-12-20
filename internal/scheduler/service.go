// Package scheduler emulates Amazon EventBridge Scheduler: schedule groups
// and schedules with at(), rate() and cron() expressions whose targets are
// invoked through EventBridge's target registry. Schedules fire only when
// asked, as EventBridge's scheduled rules do.
package scheduler

import (
	"encoding/json"
	"maps"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	_ "time/tzdata" // ScheduleExpressionTimezone names a zone even where the system has none

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/events"
)

// DefaultGroup is the schedule group every account has.
const DefaultGroup = "default"

const (
	stateEnabled  = "ENABLED"
	stateDisabled = "DISABLED"
	actionNone    = "NONE"
	actionDelete  = "DELETE"
	atLayout      = "2006-01-02T15:04:05"
)

var (
	validName = regexp.MustCompile(`^[0-9a-zA-Z-_.]{1,64}$`)
	atExpr    = regexp.MustCompile(`^at\((\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})\)$`)
)

// Target is a schedule's target in its wire form.
type Target struct {
	Arn                         string                 `json:"Arn"`
	RoleArn                     string                 `json:"RoleArn"`
	Input                       string                 `json:"Input,omitempty"`
	DeadLetterConfig            *DeadLetterConfig      `json:"DeadLetterConfig,omitempty"`
	RetryPolicy                 *RetryPolicy           `json:"RetryPolicy,omitempty"`
	SqsParameters               *SqsParameters         `json:"SqsParameters,omitempty"`
	KinesisParameters           *KinesisParameters     `json:"KinesisParameters,omitempty"`
	EventBridgeParameters       *EventBridgeParameters `json:"EventBridgeParameters,omitempty"`
	EcsParameters               json.RawMessage        `json:"EcsParameters,omitempty"`
	SageMakerPipelineParameters json.RawMessage        `json:"SageMakerPipelineParameters,omitempty"`
}

// DeadLetterConfig names the SQS queue an invocation goes to when it fails.
type DeadLetterConfig struct {
	Arn string `json:"Arn,omitempty"`
}

// RetryPolicy is stored, not applied.
type RetryPolicy struct {
	MaximumEventAgeInSeconds *int `json:"MaximumEventAgeInSeconds,omitempty"`
	MaximumRetryAttempts     *int `json:"MaximumRetryAttempts,omitempty"`
}

// SqsParameters is the message group of a FIFO queue target.
type SqsParameters struct {
	MessageGroupID string `json:"MessageGroupId,omitempty"`
}

// KinesisParameters is the partition key of a stream target.
type KinesisParameters struct {
	PartitionKey string `json:"PartitionKey"`
}

// EventBridgeParameters are the detail type and source of an event put on a
// bus target.
type EventBridgeParameters struct {
	DetailType string `json:"DetailType"`
	Source     string `json:"Source"`
}

// FlexibleTimeWindow is stored; the emulator fires at the scheduled time.
type FlexibleTimeWindow struct {
	Mode                   string `json:"Mode"`
	MaximumWindowInMinutes *int   `json:"MaximumWindowInMinutes,omitempty"`
}

// Service holds the schedule groups and schedules of one emulator.
type Service struct {
	identity awsapi.Identity
	clock    clock.Clock
	// authz is set when IAM enforcement is on; nil checks nothing.
	authz awsapi.Authorizer
	// faults is set when faults can be injected; nil injects none.
	faults awsapi.FaultInjector
	bus    *events.Service

	mu     sync.Mutex
	groups map[string]*group
}

type group struct {
	name     string
	arn      string
	created  time.Time
	modified time.Time
	tags     map[string]string
	entries  map[string]*schedule
}

type schedule struct {
	name, group, arn string
	spec             Spec
	parsed           events.Schedule // nil for at()
	at               time.Time       // at(): when it fires
	created          time.Time
	modified         time.Time
	next             time.Time // zero: it fires no more
	done             bool      // an at() schedule that fired
}

// Spec is what CreateSchedule and UpdateSchedule set.
type Spec struct {
	Description                string             `json:"Description,omitempty"`
	ScheduleExpression         string             `json:"ScheduleExpression"`
	ScheduleExpressionTimezone string             `json:"ScheduleExpressionTimezone,omitempty"`
	StartDate                  *time.Time         `json:"StartDate,omitempty"`
	EndDate                    *time.Time         `json:"EndDate,omitempty"`
	State                      string             `json:"State"`
	FlexibleTimeWindow         FlexibleTimeWindow `json:"FlexibleTimeWindow"`
	Target                     Target             `json:"Target"`
	ActionAfterCompletion      string             `json:"ActionAfterCompletion"`
	KmsKeyArn                  string             `json:"KmsKeyArn,omitempty"`
}

// New returns a Scheduler that invokes its targets through bus.
func New(identity awsapi.Identity, c clock.Clock, bus *events.Service) *Service {
	s := &Service{identity: identity, clock: c, bus: bus}
	s.groups = s.initialGroups()
	return s
}

func (s *Service) initialGroups() map[string]*group {
	return map[string]*group{DefaultGroup: s.newGroup(DefaultGroup, s.clock.Now())}
}

func (s *Service) newGroup(name string, now time.Time) *group {
	return &group{
		name: name, arn: s.identity.ARN("scheduler", "schedule-group/"+name),
		created: now, modified: now, tags: map[string]string{}, entries: map[string]*schedule{},
	}
}

func (s *Service) Name() string         { return "scheduler" }
func (s *Service) TargetPrefix() string { return "" }

// Reset drops every schedule and group but an empty default group.
func (s *Service) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.groups = s.initialGroups()
}

func (s *Service) scheduleARN(groupName, name string) string {
	return s.identity.ARN("scheduler", "schedule/"+groupName+"/"+name)
}

func groupOf(name string) string {
	if name == "" {
		return DefaultGroup
	}
	return name
}

// compile validates a spec and parses its expression.
func compile(spec *Spec) (events.Schedule, time.Time, error) {
	switch spec.State {
	case "":
		spec.State = stateEnabled
	case stateEnabled, stateDisabled:
	default:
		return nil, time.Time{}, errValidation("State must be ENABLED or DISABLED.")
	}
	switch spec.ActionAfterCompletion {
	case "":
		spec.ActionAfterCompletion = actionNone
	case actionNone, actionDelete:
	default:
		return nil, time.Time{}, errValidation("ActionAfterCompletion must be NONE or DELETE.")
	}
	switch spec.FlexibleTimeWindow.Mode {
	case "OFF":
	case "FLEXIBLE":
		if w := spec.FlexibleTimeWindow.MaximumWindowInMinutes; w == nil || *w < 1 || *w > 1440 {
			return nil, time.Time{}, errValidation("MaximumWindowInMinutes must be between 1 and 1440 for a FLEXIBLE time window.")
		}
	default:
		return nil, time.Time{}, errValidation("FlexibleTimeWindow.Mode must be OFF or FLEXIBLE.")
	}
	if len(spec.Description) > 512 {
		return nil, time.Time{}, errValidation("Description is longer than 512 characters.")
	}
	loc := time.UTC
	if spec.ScheduleExpressionTimezone != "" {
		l, err := time.LoadLocation(spec.ScheduleExpressionTimezone)
		if err != nil {
			return nil, time.Time{}, errValidation("Invalid ScheduleExpressionTimezone: " + spec.ScheduleExpressionTimezone)
		}
		loc = l
	}
	if spec.StartDate != nil && spec.EndDate != nil && !spec.EndDate.After(*spec.StartDate) {
		return nil, time.Time{}, errValidation("The EndDate must be after the StartDate.")
	}
	if m := atExpr.FindStringSubmatch(spec.ScheduleExpression); m != nil {
		at, err := time.ParseInLocation(atLayout, m[1], loc)
		if err != nil {
			return nil, time.Time{}, errValidation("Invalid Schedule Expression " + spec.ScheduleExpression + ".")
		}
		return nil, at, nil
	}
	parsed, err := events.ParseSchedule(spec.ScheduleExpression, loc)
	if err != nil {
		return nil, time.Time{}, errValidation("Invalid Schedule Expression " + spec.ScheduleExpression + ".")
	}
	return parsed, time.Time{}, nil
}

var (
	roleARN       = regexp.MustCompile(`^arn:aws[a-z-]*:iam::\d{12}:role/[\w+=,.@/-]+$`)
	sourceJSONPth = regexp.MustCompile(`^\$(\.[\w_-]+(\[(\d+|\*)\])*)*$`)
)

// checkTarget checks a target against the constraints of the Scheduler API
// reference: Target, RetryPolicy, EventBridgeParameters, KinesisParameters.
// CreateSchedule and UpdateSchedule call it; a restored snapshot is not
// checked again.
func checkTarget(t Target) error {
	if t.Arn == "" || t.RoleArn == "" {
		return errValidation("Target needs an Arn and a RoleArn.")
	}
	if len(t.Arn) > 1600 || !strings.HasPrefix(t.Arn, "arn:") {
		return errValidation("Invalid target Arn " + t.Arn + ".")
	}
	if len(t.RoleArn) > 1600 || !roleARN.MatchString(t.RoleArn) {
		return errValidation("1 validation error detected: Value '" + t.RoleArn + "' at 'target.roleArn' failed to satisfy constraint: Member must satisfy regular expression pattern: arn:aws[a-z-]*:iam::\\d{12}:role\\/[\\w+=,.@\\/-]+")
	}
	if len(t.Input) > 256*1024 {
		return errValidation("Target Input is larger than 256 KB.")
	}
	if templatedJSON(t.Arn) && t.Input != "" && !json.Valid([]byte(t.Input)) {
		return errValidation("Target Input must be well-formed JSON for a Lambda, Step Functions or EventBridge target.")
	}
	if r := t.RetryPolicy; r != nil {
		if a := r.MaximumEventAgeInSeconds; a != nil && (*a < 60 || *a > 86400) {
			return errValidation("1 validation error detected: Value at 'target.retryPolicy.maximumEventAgeInSeconds' failed to satisfy constraint: Member must have value between 60 and 86400")
		}
		if n := r.MaximumRetryAttempts; n != nil && (*n < 0 || *n > 185) {
			return errValidation("1 validation error detected: Value at 'target.retryPolicy.maximumRetryAttempts' failed to satisfy constraint: Member must have value between 0 and 185")
		}
	}
	if events.IsBusARN(t.Arn) && t.EventBridgeParameters == nil {
		return errValidation("EventBridgeParameters must be given for an event bus target.")
	}
	if p := t.EventBridgeParameters; p != nil {
		if len(p.DetailType) < 1 || len(p.DetailType) > 128 {
			return errValidation("1 validation error detected: Value at 'target.eventBridgeParameters.detailType' failed to satisfy constraint: Member must have length between 1 and 128")
		}
		if !validSource(p.Source) {
			return errValidation("1 validation error detected: Value '" + p.Source + "' at 'target.eventBridgeParameters.source' failed to satisfy constraint: Member must have length between 1 and 256 and must not start with aws.")
		}
	}
	if p := t.KinesisParameters; p != nil && (len(p.PartitionKey) < 1 || len(p.PartitionKey) > 256) {
		return errValidation("1 validation error detected: Value at 'target.kinesisParameters.partitionKey' failed to satisfy constraint: Member must have length between 1 and 256")
	}
	if t.DeadLetterConfig != nil && t.DeadLetterConfig.Arn != "" && !strings.HasPrefix(t.DeadLetterConfig.Arn, "arn:aws:sqs:") {
		return errValidation("The dead-letter queue must be an SQS queue ARN.")
	}
	return nil
}

// templatedJSON is true for the templated targets whose Input must be
// well-formed JSON: Lambda functions, Step Functions state machines and
// EventBridge buses (API_Target, Input).
func templatedJSON(arn string) bool {
	parts := strings.SplitN(arn, ":", 7)
	if len(parts) < 6 {
		return false
	}
	switch parts[2] {
	case "lambda":
		return strings.HasPrefix(parts[5], "function")
	case "states":
		return strings.HasPrefix(parts[5], "stateMachine")
	}
	return events.IsBusARN(arn)
}

// validSource is the pattern of EventBridgeParameters.Source: 1 to 256
// characters, the first of [/._A-Za-z0-9-], not starting with "aws.", or a
// JSONPath such as $.detail.source.
func validSource(src string) bool {
	if len(src) < 1 || len(src) > 256 {
		return false
	}
	if sourceJSONPth.MatchString(src) {
		return true
	}
	c := src[0]
	first := c == '/' || c == '.' || c == '-' || c == '_' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
	return first && !strings.HasPrefix(src, "aws.")
}

// plan sets when a schedule fires next, from now on.
func (sc *schedule) plan(now time.Time) {
	sc.next = time.Time{}
	if sc.spec.State != stateEnabled {
		return
	}
	if sc.parsed == nil {
		if !sc.done && !sc.at.Before(now) {
			sc.next = sc.at
		}
	} else if strings.HasPrefix(sc.spec.ScheduleExpression, "rate(") {
		// A rate schedule's first occurrence is its StartDate, or now
		// when it has none (schedule-types.html, "Rate-based schedules");
		// the next ones follow a period apart.
		sc.next = now
		if start := sc.spec.StartDate; start != nil {
			sc.next = *start
			if period := sc.parsed.Next(*start).Sub(*start); start.Before(now) && period > 0 {
				missed := (now.Sub(*start) + period - 1) / period
				sc.next = start.Add(missed * period)
			}
		}
	} else {
		from := now
		if sc.spec.StartDate != nil && sc.spec.StartDate.After(from) {
			from = *sc.spec.StartDate
		}
		sc.next = sc.parsed.Next(from)
	}
	if sc.spec.EndDate != nil && !sc.next.IsZero() && sc.next.After(*sc.spec.EndDate) {
		sc.next = time.Time{}
	}
}

// CreateSchedule creates a schedule and returns its ARN.
func (s *Service) CreateSchedule(name, groupName string, spec Spec) (string, error) {
	if !validName.MatchString(name) {
		return "", errValidation("Invalid schedule name " + name + ".")
	}
	parsed, at, err := compile(&spec)
	if err != nil {
		return "", err
	}
	if err := checkTarget(spec.Target); err != nil {
		return "", err
	}
	groupName = groupOf(groupName)
	s.mu.Lock()
	defer s.mu.Unlock()
	g, ok := s.groups[groupName]
	if !ok {
		return "", errNotFound("Schedule group " + groupName + " does not exist.")
	}
	if _, exists := g.entries[name]; exists {
		return "", errConflict("Schedule " + name + " already exists.")
	}
	now := s.clock.Now()
	sc := &schedule{name: name, group: groupName, arn: s.scheduleARN(groupName, name), spec: spec, parsed: parsed, at: at, created: now, modified: now}
	sc.plan(now)
	g.entries[name] = sc
	return sc.arn, nil
}

// UpdateSchedule replaces a schedule's settings and returns its ARN.
func (s *Service) UpdateSchedule(name, groupName string, spec Spec) (string, error) {
	parsed, at, err := compile(&spec)
	if err != nil {
		return "", err
	}
	if err := checkTarget(spec.Target); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sc, err := s.scheduleLocked(name, groupName)
	if err != nil {
		return "", err
	}
	now := s.clock.Now()
	sc.spec, sc.parsed, sc.at, sc.modified, sc.done = spec, parsed, at, now, false
	sc.plan(now)
	return sc.arn, nil
}

func (s *Service) scheduleLocked(name, groupName string) (*schedule, error) {
	groupName = groupOf(groupName)
	g, ok := s.groups[groupName]
	if !ok {
		return nil, errNotFound("Schedule group " + groupName + " does not exist.")
	}
	sc, ok := g.entries[name]
	if !ok {
		return nil, errNotFound("Schedule " + name + " does not exist.")
	}
	return sc, nil
}

// ScheduleInfo describes a schedule, as GetSchedule does.
type ScheduleInfo struct {
	Name, GroupName, Arn string
	Spec                 Spec
	Created, Modified    time.Time
	NextFire             time.Time
}

func (sc *schedule) info() ScheduleInfo {
	return ScheduleInfo{
		Name: sc.name, GroupName: sc.group, Arn: sc.arn, Spec: sc.spec,
		Created: sc.created, Modified: sc.modified, NextFire: sc.next,
	}
}

// GetSchedule describes a schedule.
func (s *Service) GetSchedule(name, groupName string) (ScheduleInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sc, err := s.scheduleLocked(name, groupName)
	if err != nil {
		return ScheduleInfo{}, err
	}
	return sc.info(), nil
}

// DeleteSchedule deletes a schedule.
func (s *Service) DeleteSchedule(name, groupName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	sc, err := s.scheduleLocked(name, groupName)
	if err != nil {
		return err
	}
	delete(s.groups[sc.group].entries, name)
	return nil
}

// ListSchedules lists the schedules of a group, or of every group, whose
// names start with prefix and whose state is state (empty: any).
func (s *Service) ListSchedules(groupName, prefix, state string) ([]ScheduleInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []ScheduleInfo
	for _, g := range sortedGroups(s.groups) {
		if groupName != "" && g.name != groupName {
			continue
		}
		for _, sc := range sortedSchedules(g.entries) {
			if strings.HasPrefix(sc.name, prefix) && (state == "" || sc.spec.State == state) {
				out = append(out, sc.info())
			}
		}
	}
	return out, nil
}

// GroupInfo describes a schedule group.
type GroupInfo struct {
	Name, Arn         string
	Created, Modified time.Time
}

// CreateScheduleGroup creates a group and returns its ARN.
func (s *Service) CreateScheduleGroup(name string, tags map[string]string) (string, error) {
	if !validName.MatchString(name) {
		return "", errValidation("Invalid schedule group name " + name + ".")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.groups[name]; ok {
		return "", errConflict("Schedule group " + name + " already exists.")
	}
	g := s.newGroup(name, s.clock.Now())
	maps.Copy(g.tags, tags)
	s.groups[name] = g
	return g.arn, nil
}

// GetScheduleGroup describes a group.
func (s *Service) GetScheduleGroup(name string) (GroupInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, ok := s.groups[groupOf(name)]
	if !ok {
		return GroupInfo{}, errNotFound("Schedule group " + name + " does not exist.")
	}
	return GroupInfo{Name: g.name, Arn: g.arn, Created: g.created, Modified: g.modified}, nil
}

// DeleteScheduleGroup deletes a group with its schedules; the default group
// cannot be deleted.
func (s *Service) DeleteScheduleGroup(name string) error {
	if name == DefaultGroup {
		return errValidation("The default schedule group cannot be deleted.")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.groups[name]; !ok {
		return errNotFound("Schedule group " + name + " does not exist.")
	}
	delete(s.groups, name)
	return nil
}

// ListScheduleGroups lists the groups whose names start with prefix.
func (s *Service) ListScheduleGroups(prefix string) []GroupInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []GroupInfo
	for _, g := range sortedGroups(s.groups) {
		if strings.HasPrefix(g.name, prefix) {
			out = append(out, GroupInfo{Name: g.name, Arn: g.arn, Created: g.created, Modified: g.modified})
		}
	}
	return out
}

// groupByARNLocked finds the group a tagging operation names; tags exist on
// groups only.
func (s *Service) groupByARNLocked(arn string) (*group, error) {
	prefix := s.identity.ARN("scheduler", "schedule-group/")
	if !strings.HasPrefix(arn, prefix) {
		return nil, errNotFound("Resource " + arn + " does not exist.")
	}
	g, ok := s.groups[strings.TrimPrefix(arn, prefix)]
	if !ok {
		return nil, errNotFound("Resource " + arn + " does not exist.")
	}
	return g, nil
}

// TagResource adds tags to a group.
func (s *Service) TagResource(arn string, tags map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.groupByARNLocked(arn)
	if err != nil {
		return err
	}
	if len(g.tags)+len(tags) > 200 {
		return errValidation("A resource has at most 200 tags.")
	}
	maps.Copy(g.tags, tags)
	return nil
}

// UntagResource removes tags from a group.
func (s *Service) UntagResource(arn string, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.groupByARNLocked(arn)
	if err != nil {
		return err
	}
	for _, k := range keys {
		delete(g.tags, k)
	}
	return nil
}

// Tags returns the tags of a group.
func (s *Service) Tags(arn string) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.groupByARNLocked(arn)
	if err != nil {
		return nil, err
	}
	return maps.Clone(g.tags), nil
}

func sortedGroups(groups map[string]*group) []*group {
	out := make([]*group, 0, len(groups))
	for _, g := range groups {
		out = append(out, g)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

func sortedSchedules(entries map[string]*schedule) []*schedule {
	out := make([]*schedule, 0, len(entries))
	for _, sc := range entries {
		out = append(out, sc)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}
