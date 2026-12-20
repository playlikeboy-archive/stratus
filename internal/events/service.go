// Package events emulates Amazon EventBridge: event buses, rules with event
// patterns or schedules, and targets that other services of the emulator
// deliver to through a registry keyed by the service of the target's ARN.
//
// The event-pattern matcher is EventBridge's own, not SNS's filter-policy
// matcher: the two languages share most operators but differ in what they
// accept (wildcard, anything-but suffix and wildcard, cidr on any field,
// number limits, exists on arrays) and in their error messages, and SNS must
// keep answering exactly as it does.
package events

import (
	"context"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
)

// DefaultBus is the name of the bus every account has, which cannot be
// deleted.
const DefaultBus = "default"

const (
	stateEnabled  = "ENABLED"
	stateDisabled = "DISABLED"
	// stateEnabledCloudTrail is accepted and behaves as ENABLED: the emulator
	// has no CloudTrail management events.
	stateEnabledCloudTrail = "ENABLED_WITH_ALL_CLOUDTRAIL_MANAGEMENT_EVENTS"

	maxTargetsPerRule = 5
)

var (
	validBusName   = regexp.MustCompile(`^[/.\-_A-Za-z0-9]{1,256}$`)
	validRuleName  = regexp.MustCompile(`^[.\-_A-Za-z0-9]{1,64}$`)
	validTargetID  = regexp.MustCompile(`^[.\-_A-Za-z0-9]{1,64}$`)
	validStatement = regexp.MustCompile(`^[a-zA-Z0-9-_]{1,64}$`)
	validPrincipal = regexp.MustCompile(`^(\d{12}|\*)$`)
)

// Delivery is one event for one target, as a TargetFunc receives it.
type Delivery struct {
	// TargetARN is the target's Arn, or the dead-letter queue's ARN for a
	// delivery to a dead-letter queue.
	TargetARN string
	TargetID  string
	RuleARN   string
	RoleARN   string
	// Input is what the target receives: the event as JSON, or what the
	// target's Input, InputPath or InputTransformer made of it.
	Input   string
	EventID string
	// MessageGroupID is the SqsParameters.MessageGroupId of a target that is
	// a FIFO queue.
	MessageGroupID string
	// PartitionKey is the Kinesis partition key: the value at the target's
	// KinesisParameters.PartitionKeyPath, else the event's id.
	PartitionKey string
	// Attributes are message attributes; EventBridge sets them on a message
	// to a dead-letter queue (RULE_ARN, TARGET_ARN, ERROR_CODE, ...).
	Attributes map[string]string
}

// TargetFunc delivers an event to a target whose ARN names a service of the
// emulator. It runs before PutEvents returns, without the EventBridge lock
// held, so it may call back into EventBridge. An error sends the event to the
// target's dead-letter queue, if it has one; there is no retry.
type TargetFunc func(ctx context.Context, d Delivery) error

// Service holds every bus, rule and target of one emulator.
type Service struct {
	identity awsapi.Identity
	clock    clock.Clock
	// authz is set when IAM enforcement is on; nil checks nothing.
	authz awsapi.Authorizer
	// faults is set when faults can be injected; nil injects none.
	faults awsapi.FaultInjector

	mu      sync.Mutex
	buses   map[string]*bus
	targets map[string]TargetFunc // by the service of the target ARN
}

type bus struct {
	name        string
	arn         string
	description string
	created     time.Time
	modified    time.Time
	policy      *policy
	tags        map[string]string
	rules       map[string]*rule
}

type rule struct {
	name        string
	arn         string
	bus         string
	description string
	pattern     string
	compiled    *pattern
	schedule    string
	sched       schedule
	state       string
	roleARN     string
	managedBy   string
	tags        map[string]string
	targets     []Target // in the order they were added
	// next is when a scheduled rule fires next; zero when it has no schedule
	// or is disabled.
	next time.Time
}

func New(identity awsapi.Identity, c clock.Clock) *Service {
	s := &Service{identity: identity, clock: c, targets: map[string]TargetFunc{}}
	s.buses = s.initialBuses()
	return s
}

func (s *Service) initialBuses() map[string]*bus {
	now := s.clock.Now()
	return map[string]*bus{DefaultBus: s.newBus(DefaultBus, now)}
}

func (s *Service) newBus(name string, now time.Time) *bus {
	return &bus{
		name: name, arn: s.BusARN(name), created: now, modified: now,
		tags: map[string]string{}, rules: map[string]*rule{},
	}
}

func (s *Service) Name() string         { return "events" }
func (s *Service) TargetPrefix() string { return "AWSEvents." }

// Reset drops every bus but an empty default one, with its rules and
// targets. Registered targets stay: they are wiring, not state.
func (s *Service) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buses = s.initialBuses()
}

// RegisterTarget makes fn the delivery of the targets whose ARN names
// arnService, for example "lambda" for arn:aws:lambda:...; registering again
// replaces it. A target of a service nobody registered is accepted and never
// delivered to, as CloudWatch Logs or ECS targets are.
func (s *Service) RegisterTarget(arnService string, fn TargetFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.targets[arnService] = fn
}

func (s *Service) targetFunc(arnService string) TargetFunc {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.targets[arnService]
}

// BusARN is the ARN of the bus of this name.
func (s *Service) BusARN(name string) string { return s.identity.ARN("events", "event-bus/"+name) }

// RuleARN is the ARN of a rule: rule/<name> on the default bus,
// rule/<bus>/<name> on another.
func (s *Service) RuleARN(busName, name string) string {
	if busName == DefaultBus || busName == "" {
		return s.identity.ARN("events", "rule/"+name)
	}
	return s.identity.ARN("events", "rule/"+busName+"/"+name)
}

// busNameOf takes a bus name out of an EventBusName parameter, which may be
// a name or an ARN; empty is the default bus.
func (s *Service) busNameOf(ref string) (string, error) {
	if ref == "" {
		return DefaultBus, nil
	}
	if !strings.HasPrefix(ref, "arn:") {
		return ref, nil
	}
	parts := strings.SplitN(ref, ":", 6)
	if len(parts) != 6 || parts[2] != "events" || !strings.HasPrefix(parts[5], "event-bus/") {
		return "", errValidation("Parameter EventBusName is not valid.")
	}
	if parts[3] != s.identity.Region || parts[4] != s.identity.Account {
		return "", errNotFound("Event bus " + ref + " does not exist.")
	}
	return strings.TrimPrefix(parts[5], "event-bus/"), nil
}

// busLocked finds a bus by name or ARN.
func (s *Service) busLocked(ref string) (*bus, error) {
	name, err := s.busNameOf(ref)
	if err != nil {
		return nil, err
	}
	b, ok := s.buses[name]
	if !ok {
		return nil, errNotFound("Event bus " + name + " does not exist.")
	}
	return b, nil
}

// ruleLocked finds a rule of a bus.
func (s *Service) ruleLocked(busRef, name string) (*bus, *rule, error) {
	b, err := s.busLocked(busRef)
	if err != nil {
		return nil, nil, err
	}
	r, ok := b.rules[name]
	if !ok {
		return nil, nil, errNotFound("Rule " + name + " does not exist on EventBus " + b.name + ".")
	}
	return b, r, nil
}

func sortedBuses(buses map[string]*bus) []*bus {
	out := make([]*bus, 0, len(buses))
	for _, b := range buses {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

func sortedRules(rules map[string]*rule) []*rule {
	out := make([]*rule, 0, len(rules))
	for _, r := range rules {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

func (r *rule) enabled() bool { return r.state != stateDisabled }
