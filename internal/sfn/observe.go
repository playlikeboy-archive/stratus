package sfn

import (
	"sync"
	"time"
)

// ExecutionStatusChange is a change of an execution's status: its start,
// with status RUNNING, and its end. Step Functions sends these to EventBridge
// for standard workflows.
type ExecutionStatusChange struct {
	ExecutionARN    string
	StateMachineARN string
	Name            string
	Status          string
	StartDate       time.Time
	StopDate        time.Time // zero while RUNNING
	Input           string
	Output          string // SUCCEEDED only
	Error           string
	Cause           string
}

// statusObserver hands status changes to the observer in the order they
// happened, from a goroutine of its own: they are recorded under the
// service's lock, and the observer may call back into the service.
type statusObserver struct {
	mu      sync.Mutex // guards fn, queue and running
	fn      func(ExecutionStatusChange)
	queue   []ExecutionStatusChange
	running bool
	// delivering is held while fn runs, so that discard can wait for it.
	delivering sync.Mutex
}

// SetStatusObserver makes fn receive every status change of the executions
// of standard state machines; nil stops it. fn runs after the change, outside
// the service's lock, one change at a time.
func (s *Service) SetStatusObserver(fn func(ExecutionStatusChange)) {
	s.observer.mu.Lock()
	defer s.observer.mu.Unlock()
	s.observer.fn = fn
}

// observeLocked queues the current status of an execution for the observer;
// the caller holds s.mu.
func (e *execution) observeLocked() {
	if e.m.typ == typeExpress {
		return
	}
	o := &e.s.observer
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.fn == nil {
		return
	}
	o.queue = append(o.queue, ExecutionStatusChange{
		ExecutionARN: e.arn, StateMachineARN: e.m.arn, Name: e.name, Status: e.status,
		StartDate: e.started, StopDate: e.stopped, Input: e.rawInput, Output: e.output,
		Error: e.errName, Cause: e.cause,
	})
	if !o.running {
		o.running = true
		go o.drain()
	}
}

func (o *statusObserver) drain() {
	for {
		o.delivering.Lock()
		o.mu.Lock()
		if len(o.queue) == 0 {
			o.running = false
			o.mu.Unlock()
			o.delivering.Unlock()
			return
		}
		change, fn := o.queue[0], o.fn
		o.queue = o.queue[1:]
		o.mu.Unlock()
		if fn != nil {
			fn(change)
		}
		o.delivering.Unlock()
	}
}

// discard drops the changes not yet handed over, after waiting for the one
// being handed over; Reset calls it so that no change of the dropped
// executions reaches the observer afterwards.
func (o *statusObserver) discard() {
	o.delivering.Lock()
	defer o.delivering.Unlock()
	o.mu.Lock()
	defer o.mu.Unlock()
	o.queue = nil
}
