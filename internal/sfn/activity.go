package sfn

import (
	"context"
	"sort"
	"strings"
	"time"
)

// An activity is work a worker outside the emulator does: a Task whose
// Resource is an activity ARN is queued until a worker takes it with
// GetActivityTask, and finished with SendTaskSuccess or SendTaskFailure.

type activity struct {
	name, arn string
	created   time.Time
	queue     []*activityTask
	arrived   chan struct{} // closed and replaced when a task is queued
}

type activityTask struct {
	tk    *taskWait
	input string
	exec  *execution
}

// maxActivityPoll is how long GetActivityTask waits for a task, as in AWS.
const maxActivityPoll = 60 * time.Second

// ActivityARN is the ARN of the activity called name.
func (s *Service) ActivityARN(name string) string { return s.identity.ARN("states", "activity:"+name) }

// isActivityARN tells whether a Task resource names an activity of this
// emulator's account and region.
func (s *Service) isActivityARN(resource string) bool {
	name, ok := strings.CutPrefix(resource, s.identity.ARN("states", "activity:"))
	return ok && name != ""
}

// isActivityResource tells whether a Task resource has the form of an
// activity ARN, in any account and region.
func isActivityResource(resource string) bool {
	parts := strings.SplitN(resource, ":", 7)
	return len(parts) == 7 && parts[0] == "arn" && parts[2] == "states" && parts[5] == "activity" && parts[6] != ""
}

func (s *Service) activityName(arn string) (string, error) {
	name, ok := strings.CutPrefix(arn, s.identity.ARN("states", "activity:"))
	if !ok || name == "" {
		return "", errInvalidArn(arn)
	}
	return name, nil
}

func (s *Service) createActivity(name string, tags []tag) (activity, error) {
	if err := validateMachineName(name); err != nil {
		return activity{}, err
	}
	if err := checkTags(tags); err != nil {
		return activity{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if a, ok := s.activities[name]; ok {
		return *a, nil // creating it again is a no-op, as in AWS
	}
	a := &activity{name: name, arn: s.ActivityARN(name), created: s.clock.Now(), arrived: make(chan struct{})}
	s.activities[name] = a
	s.setTagsLocked(a.arn, tags)
	return *a, nil
}

func (s *Service) describeActivity(arn string) (activity, error) {
	name, err := s.activityName(arn)
	if err != nil {
		return activity{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.activities[name]
	if !ok {
		return activity{}, errActivityNotFound(arn)
	}
	return *a, nil
}

func (s *Service) deleteActivity(arn string) error {
	name, err := s.activityName(arn)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if a, ok := s.activities[name]; ok {
		close(a.arrived) // a worker polling the activity sees it is gone
	}
	delete(s.activities, name)
	delete(s.tags, arn)
	return nil
}

func (s *Service) listActivities() []activity {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]activity, 0, len(s.activities))
	for _, a := range s.activities {
		out = append(out, *a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

// getActivityTask hands the oldest waiting task of the activity to a
// worker, waiting up to a minute, or until ctx ends, for one to come.
// Without a task it returns an empty token.
func (s *Service) getActivityTask(ctx context.Context, arn, worker string) (token, input string, err error) {
	name, err := s.activityName(arn)
	if err != nil {
		return "", "", err
	}
	timer := time.NewTimer(maxActivityPoll)
	defer timer.Stop()
	for {
		s.mu.Lock()
		a, ok := s.activities[name]
		if !ok {
			s.mu.Unlock()
			return "", "", errActivityNotFound(arn)
		}
		if t := a.nextLocked(); t != nil {
			// The task's timeout and heartbeat clocks start here, with
			// ActivityStarted, not when the task was scheduled.
			s.startTaskLocked(t.tk, s.clock.Now())
			if t.exec.status == statusRunning {
				details := map[string]any{"workerName": worker}
				t.exec.addLocked("ActivityStarted", "activityStartedEventDetails", details)
			}
			s.mu.Unlock()
			return t.tk.token, t.input, nil
		}
		arrived := a.arrived
		s.mu.Unlock()
		select {
		case <-arrived:
		case <-ctx.Done():
			return "", "", nil
		case <-timer.C:
			return "", "", nil
		}
	}
}

// nextLocked takes the oldest task that still waits for a worker.
func (a *activity) nextLocked() *activityTask {
	for len(a.queue) > 0 {
		t := a.queue[0]
		a.queue = a.queue[1:]
		if t.tk.outcome == nil && !t.tk.timedOut && t.exec.status == statusRunning {
			return t
		}
	}
	return nil
}

// runActivity schedules the Task's input for a worker of the activity and
// waits for the worker's result.
func (e *thread) runActivity(st *state, params any, clocks taskClocks) (any, error) {
	timeout, heartbeat := clocks.timeout, clocks.heartbeat
	input := encodeJSON(params)
	scheduled := map[string]any{"resource": st.baseResource, "input": input,
		"inputDetails": map[string]any{"truncated": false}}
	if timeout > 0 {
		scheduled["timeoutInSeconds"] = int64(timeout / time.Second)
	}
	if heartbeat > 0 {
		scheduled["heartbeatInSeconds"] = int64(heartbeat / time.Second)
	}
	tk := e.s.newTask(e.execution)
	defer e.s.releaseTask(tk)
	e.s.mu.Lock()
	a, ok := e.s.activities[strings.TrimPrefix(st.baseResource, e.s.identity.ARN("states", "activity:"))]
	if ok {
		// Recorded before a worker can see the task, so ActivityStarted follows it.
		if e.status == statusRunning {
			e.addLocked("ActivityScheduled", "activityScheduledEventDetails", scheduled)
		}
		a.queue = append(a.queue, &activityTask{tk: tk, input: input, exec: e.execution})
		close(a.arrived)
		a.arrived = make(chan struct{})
	}
	e.s.mu.Unlock()
	if !ok {
		ie := &IntegrationError{Name: "States.ActivityDoesNotExist", Cause: "Activity does not exist: '" + st.baseResource + "'"}
		e.add("ActivityScheduleFailed", "activityScheduleFailedEventDetails", map[string]any{"error": ie.Name, "cause": ie.Cause})
		return nil, ie
	}
	res, err := e.awaitToken(tk, clocks, func(ie *IntegrationError) error {
		if ie.Name == errTimeout {
			e.add("ActivityTimedOut", "activityTimedOutEventDetails", map[string]any{"error": ie.Name, "cause": ie.Cause})
		} else {
			e.add("ActivityFailed", "activityFailedEventDetails", map[string]any{"error": ie.Name, "cause": ie.Cause})
		}
		return ie
	})
	if err != nil {
		return nil, err
	}
	e.add("ActivitySucceeded", "activitySucceededEventDetails", map[string]any{
		"output": encodeJSON(res), "outputDetails": map[string]any{"truncated": false},
	})
	return res, nil
}
