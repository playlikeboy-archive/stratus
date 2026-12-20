package sfn

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// execution is one run of a state machine. Its fields are guarded by
// Service.mu, except the immutable ones set when it starts.
type execution struct {
	s        *Service
	m        *machine
	arn      string
	name     string
	rawInput string
	input    any
	started  time.Time
	deadline time.Time // zero when the machine has no TimeoutSeconds
	seq      int64
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{} // closed when the goroutine has exited

	status  string
	stopped time.Time
	output  string
	errName string
	cause   string
	history []event
	at      position // the state a running execution is in
	// express marks an execution of an EXPRESS machine: it is not listed,
	// described or kept in a snapshot, and is forgotten when it ends.
	express bool
	// versionARN and aliasARN are the version and alias it started from,
	// empty when it started from the machine itself.
	versionARN, aliasARN string
}

// position is the state an execution entered last, with its input and when.
type position struct {
	state   string // empty before the first state
	input   any
	entered time.Time
	vars    map[string]any // the workflow variables when the state was entered
}

// StartExecution starts an execution of the machine with the given ARN and
// returns its ARN. An empty name gets a generated one; an empty input is {}.
//
// For a STANDARD machine the call is idempotent: reusing the name of a
// running execution with the same input returns that execution, and any
// other reuse is ExecutionAlreadyExists. For an EXPRESS machine it is not:
// every call starts an execution, whose name may be one used before, and
// whose ARN, "...:express:<machine>:<name>:<id>", is its own. Such an
// execution runs like any other, but Step Functions keeps no record of it:
// it cannot be described, listed or stopped, and has no history to read.
func (s *Service) StartExecution(machineARN, name, input string) (string, error) {
	e, err := s.startExecution(machineARN, name, input)
	if err != nil {
		return "", err
	}
	return e.arn, nil
}

func (s *Service) startExecution(machineARN, name, input string) (*execution, error) {
	if input == "" {
		input = "{}"
	}
	parsed, err := decodeJSON(input)
	if err != nil {
		return nil, errInvalidInput(err.Error())
	}
	if _, err := s.parseTarget(machineARN); err != nil {
		return nil, err
	}
	if name != "" {
		if err := validateMachineName(name); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.resolveStartLocked(machineARN)
	if err != nil {
		return nil, err
	}
	m, machineName := st.m, st.m.name
	if err := s.checkIntegrationsLocked(m); err != nil {
		return nil, err
	}
	if name == "" {
		name = newName()
	}
	arn := s.executionARN(machineName, name)
	if m.typ == typeExpress {
		arn = s.expressARN(machineName, name)
	} else if old, exists := s.executions[arn]; exists {
		if old.status == statusRunning && sameJSON(old.rawInput, input) {
			return old, nil
		}
		return nil, errExecutionExists(name)
	}
	e := s.newExecutionLocked(m, arn, name, input, parsed)
	e.express = m.typ == typeExpress
	e.setStartedFromLocked(st)
	go e.run()
	return e, nil
}

// expressARN is the ARN of a new execution of an EXPRESS machine: its last
// part makes it unique, so that the name can be used again.
func (s *Service) expressARN(machineName, name string) string {
	return s.identity.ARN("states", "express:"+machineName+":"+name+":"+newName())
}

func newName() string { return awsapi.NewID() }

func (s *Service) checkIntegrationsLocked(m *machine) error {
	if err := m.def.checkIntegrations(s.hasIntegrationLocked); err != nil {
		return errInvalidDefinition(err.Error())
	}
	return nil
}

func (s *Service) newExecutionLocked(m *machine, arn, name, rawInput string, input any) *execution {
	ctx, cancel := newExecContext()
	s.seq++
	e := &execution{
		s: s, m: m, arn: arn, name: name, rawInput: rawInput, input: input,
		started: s.clock.Now(), seq: s.seq, ctx: ctx, cancel: cancel,
		done: make(chan struct{}), status: statusRunning,
	}
	if m.def.timeout > 0 {
		e.deadline = e.started.Add(m.def.timeout)
	}
	e.addLocked("ExecutionStarted", "executionStartedEventDetails",
		map[string]any{"input": rawInput, "inputDetails": map[string]any{"truncated": false}, "roleArn": m.roleARN})
	s.executions[arn] = e
	e.observeLocked()
	return e
}

// closeLocked records the final outcome of a running execution.
func (e *execution) closeLocked(status, output, errName, cause string) {
	e.status, e.output, e.errName, e.cause = status, output, errName, cause
	e.stopped = e.s.clock.Now()
	switch status {
	case statusSucceeded:
		e.addLocked("ExecutionSucceeded", "executionSucceededEventDetails",
			map[string]any{"output": output, "outputDetails": map[string]any{"truncated": false}})
	case statusFailed:
		e.addLocked("ExecutionFailed", "executionFailedEventDetails", map[string]any{"error": errName, "cause": cause})
	case statusTimedOut:
		e.addLocked("ExecutionTimedOut", "executionTimedOutEventDetails", map[string]any{"error": errTimeout})
	default:
		e.addLocked("ExecutionAborted", "executionAbortedEventDetails", map[string]any{"error": errName, "cause": cause})
	}
	for _, tk := range e.s.tasks {
		if tk.exec == e && tk.outcome == nil {
			tk.timedOut = true
		}
	}
	if e.express {
		delete(e.s.executions, e.arn)
	}
	e.observeLocked()
}

// finish records the outcome from the execution's own goroutine, unless a
// stop already did.
func (e *execution) finish(status, output, errName, cause string) {
	e.s.mu.Lock()
	defer e.s.mu.Unlock()
	if e.status == statusRunning {
		e.closeLocked(status, output, errName, cause)
	}
}

// stopExecution aborts a running execution; stopping a finished one is a
// no-op that reports its stop date.
func (s *Service) stopExecution(arn, errName, cause string) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.lookupExecutionLocked(arn)
	if err != nil {
		return time.Time{}, err
	}
	e.abortLocked(errName, cause)
	return e.stopped, nil
}

// abortLocked stops the execution if it is running.
func (e *execution) abortLocked(errName, cause string) {
	if e.status == statusRunning {
		e.closeLocked(statusAborted, "", errName, cause)
		e.cancel()
	}
}

// lookupExecutionLocked finds an execution DescribeExecution,
// GetExecutionHistory and StopExecution can name: one of a STANDARD machine.
// Those operations do not support EXPRESS machines, whose execution ARNs
// are not valid for them.
func (s *Service) lookupExecutionLocked(arn string) (*execution, error) {
	prefix := s.identity.ARN("states", "execution:")
	if strings.HasPrefix(arn, s.identity.ARN("states", "express:")) {
		return nil, apiError("InvalidArn", "Invalid Arn: 'Resource type not valid in this context: express'")
	}
	if !strings.HasPrefix(arn, prefix) {
		return nil, errInvalidArn(arn)
	}
	e, ok := s.executions[arn]
	if !ok {
		return nil, errExecutionNotFound(arn)
	}
	return e, nil
}

// execView is a copy of an execution that is safe to read without the lock.
type execView struct {
	arn, name, machineARN string
	status, input, output string
	errName, cause        string
	started, stopped      time.Time
	history               []event
	versionARN, aliasARN  string
}

func (e *execution) viewLocked() execView {
	return execView{
		arn: e.arn, name: e.name, machineARN: e.m.arn, status: e.status, input: e.rawInput,
		output: e.output, errName: e.errName, cause: e.cause, started: e.started, stopped: e.stopped,
		history:    append([]event(nil), e.history...),
		versionARN: e.versionARN, aliasARN: e.aliasARN,
	}
}

func (s *Service) describeExecution(arn string) (execView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.lookupExecutionLocked(arn)
	if err != nil {
		return execView{}, err
	}
	return e.viewLocked(), nil
}

// listExecutions returns the executions of a machine, newest first.
func (s *Service) listExecutions(machineARN, status string) ([]execView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name, match, err := s.executionFilterLocked(machineARN)
	if err != nil {
		return nil, err
	}
	var picked []*execution
	for _, e := range s.executions {
		if e.m.name == name && !e.express && match(e) && (status == "" || e.status == status) {
			picked = append(picked, e)
		}
	}
	sort.Slice(picked, func(i, j int) bool { return picked[i].seq > picked[j].seq })
	out := make([]execView, len(picked))
	for i, e := range picked {
		out[i] = e.viewLocked()
		out[i].history = nil
	}
	return out, nil
}
