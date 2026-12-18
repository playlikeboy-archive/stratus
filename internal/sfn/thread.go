package sfn

import "context"

// thread is one line of a running execution: the machine itself, a branch
// of a Parallel state or an iteration of a Map state. It shares the
// execution's history, clock and deadline, and has a context of its own, so
// that a failing branch can stop its siblings without stopping the
// execution.
type thread struct {
	*execution
	ctx context.Context
	// top marks the machine's own thread: only its position is what a
	// snapshot records, so a restore resumes the state the machine is in.
	top bool
	// vars are the workflow variables the thread sees. The map is never
	// changed: an Assign replaces it, so an env keeps the values it read.
	vars map[string]any
}

// child is a thread for a branch or an iteration, stopped by cancel.
// A child sees the variables of its parent; what it assigns stays its own.
func (e *thread) child(ctx context.Context) *thread {
	return &thread{execution: e.execution, ctx: ctx, vars: e.vars}
}

// assign sets variables, as the Assign of a state does once it is done.
func (e *thread) assign(values map[string]any) {
	if len(values) == 0 {
		return
	}
	next := make(map[string]any, len(e.vars)+len(values))
	for k, v := range e.vars {
		next[k] = v
	}
	for k, v := range values {
		next[k] = v
	}
	e.vars = next
}
