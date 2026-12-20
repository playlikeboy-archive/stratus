// Package sfn emulates AWS Step Functions: state machines, executions and an
// interpreter for the JSONPath flavour of the Amazon States Language. Task
// states call integrations that the composition root plugs in.
package sfn

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
)

const (
	typeStandard = "STANDARD"
	typeExpress  = "EXPRESS"
)

// Execution statuses.
const (
	statusRunning   = "RUNNING"
	statusSucceeded = "SUCCEEDED"
	statusFailed    = "FAILED"
	statusAborted   = "ABORTED"
	statusTimedOut  = "TIMED_OUT"
)

// Service is the Step Functions service. All state is in memory.
type Service struct {
	identity awsapi.Identity
	clock    clock.Clock
	// authz is set when IAM enforcement is on; nil checks nothing.
	authz awsapi.Authorizer
	// faults is set when faults can be injected; nil injects none.
	faults awsapi.FaultInjector

	mu           sync.Mutex
	machines     map[string]*machine
	executions   map[string]*execution
	tasks        map[string]*taskWait
	integrations map[string]Integration
	resolvers    []namedResolver
	activities   map[string]*activity
	tags         map[string]map[string]string // by resource ARN
	seq          int64                        // orders executions that start in the same millisecond
	lineages     map[string]*lineage          // versions and aliases, by machine name
	pick         func(n int) int              // chooses an alias's version; nil: at random

	wakeMu sync.Mutex
	wakeCh chan struct{}

	observer statusObserver
}

// machine is one state machine version. It is never modified: an update
// replaces it, so a running execution keeps the definition it started with.
type machine struct {
	name, arn  string
	definition string
	roleARN    string
	typ        string
	def        *Definition
	created    time.Time
	updated    time.Time
	// revision identifies the definition and role; empty until an update
	// changes either. version and description are set on a published copy.
	revision    string
	version     int
	description string
}

func New(identity awsapi.Identity, c clock.Clock) *Service {
	s := &Service{
		identity:     identity,
		clock:        c,
		machines:     map[string]*machine{},
		executions:   map[string]*execution{},
		tasks:        map[string]*taskWait{},
		integrations: map[string]Integration{},
		activities:   map[string]*activity{},
		tags:         map[string]map[string]string{},
		lineages:     map[string]*lineage{},
		wakeCh:       make(chan struct{}),
	}
	s.registerOwnIntegrations()
	return s
}

func (s *Service) Name() string         { return "states" }
func (s *Service) TargetPrefix() string { return "AWSStepFunctions." }

// Wake makes every waiting execution re-check the clock at once, so a test
// can advance a clock.Fake and call Wake instead of sleeping.
func (s *Service) Wake() {
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()
	close(s.wakeCh)
	s.wakeCh = make(chan struct{})
}

func (s *Service) wakeChan() <-chan struct{} {
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()
	return s.wakeCh
}

// Reset stops every running execution, waits for its goroutine to exit and
// drops all state machines and executions. Registered integrations stay.
func (s *Service) Reset() {
	s.mu.Lock()
	done := s.cancelRunningLocked(func(*execution) bool { return true })
	for _, a := range s.activities {
		close(a.arrived) // a worker polling the activity sees it is gone
	}
	// The state is dropped before the wait: an execution started while the
	// cancelled ones wind down must belong to the new state, not escape it.
	s.machines = map[string]*machine{}
	s.executions = map[string]*execution{}
	s.tasks = map[string]*taskWait{}
	s.activities = map[string]*activity{}
	s.tags = map[string]map[string]string{}
	s.lineages = map[string]*lineage{}
	s.mu.Unlock()
	waitAll(done)
	s.observer.discard()
}

// cancelRunningLocked aborts the running executions that match and returns
// their goroutines' done channels, to be waited on once s.mu is released.
func (s *Service) cancelRunningLocked(match func(*execution) bool) []<-chan struct{} {
	var done []<-chan struct{}
	for _, e := range s.executions {
		if e.status != statusRunning || !match(e) {
			continue
		}
		e.closeLocked(statusAborted, "", "States.Aborted", "The state machine was deleted or the emulator was reset.")
		e.cancel()
		done = append(done, e.done)
	}
	return done
}

func waitAll(done []<-chan struct{}) {
	for _, d := range done {
		<-d
	}
}

// CreateOption tunes CreateStateMachine.
type CreateOption func(*createConfig)

type createConfig struct {
	roleARN string
	typ     string
	tags    []tag
}

// WithRoleARN sets the role ARN reported by DescribeStateMachine.
func WithRoleARN(arn string) CreateOption { return func(c *createConfig) { c.roleARN = arn } }

func withTags(tags []tag) CreateOption { return func(c *createConfig) { c.tags = tags } }

// WithType sets the machine type, "STANDARD" (the default) or "EXPRESS".
// Both run the same way; stratus does not emulate Express limits.
func WithType(typ string) CreateOption { return func(c *createConfig) { c.typ = typ } }

// StateMachineARN is the ARN of the state machine called name.
func (s *Service) StateMachineARN(name string) string {
	return s.identity.ARN("states", "stateMachine:"+name)
}

func (s *Service) executionARN(machineName, name string) string {
	return s.identity.ARN("states", "execution:"+machineName+":"+name)
}

// CreateStateMachine creates a state machine from an Amazon States Language
// definition. Creating the same name with the same definition and type again
// is a no-op; a different one fails with StateMachineAlreadyExists. A Task
// resource without a registered integration is an InvalidDefinition.
func (s *Service) CreateStateMachine(name, definition string, opts ...CreateOption) error {
	cfg := createConfig{typ: typeStandard}
	for _, o := range opts {
		o(&cfg)
	}
	if err := validateMachineName(name); err != nil {
		return err
	}
	if cfg.typ != typeStandard && cfg.typ != typeExpress {
		return errValidation("Value '" + cfg.typ + "' at 'type' failed to satisfy constraint: it must be STANDARD or EXPRESS")
	}
	if err := checkTags(cfg.tags); err != nil {
		return err
	}
	if len(cfg.tags) > maxTags {
		return errTooManyTags(s.StateMachineARN(name))
	}
	def, err := s.compile(definition)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.machines[name]; ok {
		if old.typ == cfg.typ && sameJSON(old.definition, definition) {
			return nil
		}
		return errMachineExists(name)
	}
	now := s.clock.Now()
	s.machines[name] = &machine{
		name: name, arn: s.StateMachineARN(name), definition: definition,
		roleARN: cfg.roleARN, typ: cfg.typ, def: def, created: now, updated: now,
	}
	s.setTagsLocked(s.StateMachineARN(name), cfg.tags)
	return nil
}

// compile validates a definition against the integrations registered now.
func (s *Service) compile(definition string) (*Definition, error) {
	def, err := parseDefinition(definition, s.hasIntegration)
	if err != nil {
		return nil, errInvalidDefinition(err.Error())
	}
	return def, nil
}

func (s *Service) updateStateMachine(arn, definition, roleARN string) (time.Time, error) {
	m, _, err := s.updateMachine(arn, definition, roleARN, false, "")
	return m.updated, err
}

// DeleteStateMachine removes the machine, aborts its running executions and
// waits for their goroutines to exit.
func (s *Service) deleteStateMachine(arn string) error {
	name, err := s.machineName(arn)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if _, ok := s.machines[name]; !ok {
		s.mu.Unlock()
		return nil // deleting a missing machine succeeds, as in AWS
	}
	delete(s.machines, name)
	delete(s.lineages, name)
	delete(s.tags, arn)
	done := s.cancelRunningLocked(func(e *execution) bool { return e.m.name == name })
	s.mu.Unlock()
	waitAll(done)
	return nil
}

func (s *Service) machineName(arn string) (string, error) {
	prefix := s.identity.ARN("states", "stateMachine:")
	name, ok := strings.CutPrefix(arn, prefix)
	if !ok || name == "" {
		return "", errInvalidArn(arn)
	}
	return name, nil
}

func (s *Service) describeMachine(arn string) (machine, error) {
	name, err := s.machineName(arn)
	if err != nil {
		return machine{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.machines[name]
	if !ok {
		return machine{}, errMachineNotFound(arn)
	}
	return *m, nil
}

func (s *Service) listMachines() []machine {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]machine, 0, len(s.machines))
	for _, m := range s.machines {
		out = append(out, *m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

const invalidNameChars = "<>{}[]?*\"#%\\^|~$&,;:/ \t\n"

func validateMachineName(name string) error {
	switch {
	case name == "" || len(name) > 80:
		return errInvalidName(name, "length must be between 1 and 80")
	case strings.ContainsAny(name, invalidNameChars):
		return errInvalidName(name, "contains invalid characters")
	}
	return nil
}

// context returns the base context of one execution goroutine.
func newExecContext() (context.Context, context.CancelFunc) {
	return context.WithCancel(context.Background())
}
