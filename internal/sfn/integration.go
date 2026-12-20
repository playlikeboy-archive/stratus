package sfn

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// Integration runs one Task state's call; parameters and the result are JSON.
type Integration func(ctx context.Context, parameters json.RawMessage) (json.RawMessage, error)

// IntegrationError is an error a Task can fail with. Name is what a Retry or
// Catch ErrorEquals matches on (the "Error" of the state machine error
// output); Cause is the human-readable detail. The field is called Name, not
// Error, because a type cannot have both a field and a method of that name.
type IntegrationError struct {
	Name  string
	Cause string
}

func (e *IntegrationError) Error() string {
	if e.Cause == "" {
		return e.Name
	}
	return e.Name + ": " + e.Cause
}

// Names of the errors the interpreter itself raises.
const (
	errTaskFailed = "States.TaskFailed"
	errTimeout    = "States.Timeout"
	errRuntime    = "States.Runtime"
	errAll        = "States.ALL"
)

func runtimeError(format string, args ...any) *IntegrationError {
	return &IntegrationError{Name: errRuntime, Cause: fmt.Sprintf(format, args...)}
}

// errCancelled ends an execution goroutine whose execution was stopped, or
// whose service was reset; the stopper has already recorded the outcome.
var errCancelled = errors.New("sfn: execution cancelled")

// errHistoryFull ends an execution whose history reached its limit. No Catch
// can handle it.
var errHistoryFull = errors.New("sfn: the execution history is full")

// errExecTimeout ends an execution that outlived the machine's TimeoutSeconds.
var errExecTimeout = errors.New("sfn: execution timed out")

// RegisterIntegration makes fn the implementation of Task states whose
// Resource is resource, without a ".waitForTaskToken" suffix, for example
// "arn:aws:states:::sqs:sendMessage". Registering again replaces it.
func (s *Service) RegisterIntegration(resource string, fn Integration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.integrations[resource] = fn
}

func (s *Service) integration(resource string) (Integration, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.integrationLocked(resource)
}

func (s *Service) hasIntegration(resource string) bool {
	_, ok := s.integration(resource)
	return ok || s.isActivityARN(resource)
}

func (s *Service) hasIntegrationLocked(resource string) bool {
	_, ok := s.integrationLocked(resource)
	return ok || s.isActivityARN(resource)
}

// integrationLocked finds the integration of a Task resource: an exact
// registration first, then the resolvers in the order they were registered.
func (s *Service) integrationLocked(resource string) (Integration, bool) {
	if fn, ok := s.integrations[resource]; ok {
		return fn, true
	}
	for _, r := range s.resolvers {
		if fn, ok := r.resolve(resource); ok {
			return fn, true
		}
	}
	return nil, false
}

// classify turns what an integration returned into the error a state sees.
func classify(err error) error {
	var ie *IntegrationError
	switch {
	case errors.As(err, &ie):
		return ie
	case errors.Is(err, errCancelled), errors.Is(err, errExecTimeout), errors.Is(err, errHistoryFull):
		return err // the end of the execution, not a failure of the task
	case errors.Is(err, context.Canceled):
		return errCancelled
	default:
		return &IntegrationError{Name: errTaskFailed, Cause: err.Error()}
	}
}

// splitResource separates a Task's Resource from its ".waitForTaskToken"
// suffix. A ".sync" or ".sync:2" resource is an integration of its own,
// registered with its suffix, which waits for the job it starts.
func splitResource(resource string) (base string, waitToken bool, err error) {
	if base, ok := strings.CutSuffix(resource, ".waitForTaskToken"); ok {
		if base == "" {
			return "", false, fmt.Errorf("the resource %q names no integration", resource)
		}
		return base, true, nil
	}
	return resource, false, nil
}
