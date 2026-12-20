package sfn

import (
	"strings"
	"time"
)

const tokenPrefix = "stratus-task-token:"

// taskWait is a task with a token: one that waits for SendTaskSuccess or
// SendTaskFailure, or a .sync task, which takes heartbeats only.
// Its fields are guarded by Service.mu.
type taskWait struct {
	token   string
	exec    *execution
	notify  chan struct{} // poked by a completion, a heartbeat or the start
	outcome *taskOutcome
	// started is when the task's clocks began: zero for an activity task no
	// worker has taken yet. lastBeat is the start or the last heartbeat.
	started, lastBeat time.Time
	timedOut          bool
	// beatsOnly marks the token of a .sync task; done, that the task ended.
	beatsOnly, done bool
}

type taskOutcome struct {
	output any
	err    *IntegrationError
}

func (s *Service) newTask(e *execution) *taskWait {
	s.mu.Lock()
	defer s.mu.Unlock()
	tk := &taskWait{token: newTokenValue(), exec: e, notify: make(chan struct{}, 1)}
	s.tasks[tk.token] = tk
	return tk
}

// startTask starts the clocks of a task, at its TaskStarted or
// ActivityStarted event.
func (s *Service) startTask(tk *taskWait, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startTaskLocked(tk, at)
}

func (s *Service) startTaskLocked(tk *taskWait, at time.Time) {
	tk.started, tk.lastBeat = at, at
	poke(tk)
}

func (s *Service) lastBeat(tk *taskWait) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return tk.lastBeat
}

// finishTask marks a task that ended without a SendTask* call, as a .sync
// task does, so that its token is forgotten.
func (s *Service) finishTask(tk *taskWait) {
	if tk == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tk.done = true
}

// releaseTask retires a task whose attempt is over. A task that never got a
// result stays known as timed out, so a late SendTask* reports TaskTimedOut.
func (s *Service) releaseTask(tk *taskWait) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if tk.outcome != nil || tk.done {
		delete(s.tasks, tk.token)
		return
	}
	tk.timedOut = true
}

// awaitToken waits for the task's result, its timeout, or a missed
// heartbeat. The clocks run from the task's start: an activity task that no
// worker has taken yet waits without a limit of its own. failed records a
// failure in the history and returns the error to go on with.
func (e *thread) awaitToken(tk *taskWait, clocks taskClocks, failed func(*IntegrationError) error) (any, error) {
	for {
		e.s.mu.Lock()
		out, last, started := tk.outcome, tk.lastBeat, tk.started
		e.s.mu.Unlock()
		if out != nil {
			if out.err != nil {
				return nil, failed(out.err)
			}
			return out.output, nil
		}
		var deadline time.Time
		if !started.IsZero() {
			clocks.started = started
			deadline = clocks.deadline(last)
		}
		if !deadline.IsZero() && !e.s.clock.Now().Before(deadline) {
			return nil, failed(errTaskTimeout())
		}
		if err := e.block(deadline, tk.notify); err != nil {
			return nil, err
		}
	}
}

func poke(tk *taskWait) {
	select {
	case tk.notify <- struct{}{}:
	default:
	}
}

// findTaskLocked resolves a token: InvalidToken for a malformed one,
// TaskDoesNotExist for an unknown or finished one, TaskTimedOut for one that
// timed out or whose execution ended.
func (s *Service) findTaskLocked(token string) (*taskWait, error) {
	if !strings.HasPrefix(token, tokenPrefix) {
		return nil, errInvalidToken()
	}
	tk, ok := s.tasks[token]
	switch {
	case !ok:
		return nil, errTaskNotFound()
	case tk.timedOut:
		return nil, errTaskTimedOut()
	}
	return tk, nil
}

func (s *Service) sendTaskSuccess(token, output string) error {
	v, err := decodeJSON(output)
	if err != nil {
		return errInvalidOutput(err.Error())
	}
	return s.completeTask(token, &taskOutcome{output: v})
}

func (s *Service) sendTaskFailure(token, errName, cause string) error {
	return s.completeTask(token, &taskOutcome{err: &IntegrationError{Name: errName, Cause: cause}})
}

func (s *Service) completeTask(token string, out *taskOutcome) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tk, err := s.findTaskLocked(token)
	if err != nil {
		return err
	}
	if tk.beatsOnly {
		// The token of a .sync task reports progress; its job gives the result.
		return errTaskNotFound()
	}
	if tk.outcome == nil {
		tk.outcome = out
	}
	poke(tk)
	return nil
}

func (s *Service) sendTaskHeartbeat(token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tk, err := s.findTaskLocked(token)
	if err != nil {
		return err
	}
	tk.lastBeat = s.clock.Now()
	poke(tk)
	return nil
}
