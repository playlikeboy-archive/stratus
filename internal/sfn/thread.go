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
}

// child is a thread for a branch or an iteration, stopped by cancel.
func (e *thread) child(ctx context.Context) *thread {
	return &thread{execution: e.execution, ctx: ctx}
}
