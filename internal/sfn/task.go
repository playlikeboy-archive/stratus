package sfn

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// runTask runs a Task state with its Retry and Catch policies.
func (e *thread) runTask(st *state, input any, entered time.Time) (outcome, error) {
	return e.withRetry(st, input, entered, func(retries int) (stepResult, error) {
		return e.attemptTask(st, input, entered, retries)
	})
}

// withRetry makes attempts of a Task, Parallel or Map state until one
// succeeds, its Retry policy gives up, or an error is not one a state can
// handle; a Catch then picks the next state.
func (e *thread) withRetry(st *state, input any, entered time.Time, attempt func(retries int) (stepResult, error)) (outcome, error) {
	counts := make([]int, len(st.retry))
	retries := 0
	for {
		out, err := attempt(retries)
		if err == nil {
			return st.outcome(out), nil
		}
		var ie *IntegrationError
		if !errors.As(err, &ie) {
			return outcome{}, err // cancelled or timed out as a whole
		}
		if i, wait, ok := nextRetry(st.retry, counts, ie.Name); ok {
			counts[i]++
			retries++
			if err := e.sleepUntil(e.s.clock.Now().Add(wait)); err != nil {
				return outcome{}, err
			}
			continue
		}
		if c := matchCatch(st.catch, ie.Name); c != nil {
			return e.caught(st, c, input, e.newEnv(st, input, entered, retries), errorOutput(ie))
		}
		return outcome{}, ie
	}
}

// caught is where a Catch sends the execution, with the error output.
func (e *thread) caught(st *state, c *catcher, input any, ev *env, errOut map[string]any) (outcome, error) {
	if st.jsonata {
		je := e.jenv(ev, input, "errorOutput", errOut)
		out, err := outputJSONata(c.output, je, errOut)
		if err != nil {
			return outcome{}, err
		}
		assigned, err := c.assign.eval(nil, je)
		return outcome{output: out, next: c.next, assigned: assigned}, err
	}
	assigned, err := c.assign.eval(&env{input: errOut, ctx: ev.ctx, vars: ev.vars}, nil)
	if err != nil {
		return outcome{}, err
	}
	return outcome{output: applyResultPath(c.resultPath, input, errOut), next: c.next, assigned: assigned}, nil
}

// attemptTask makes one try of the Task: parameters or arguments, the call,
// and the tail that makes the state's output.
func (e *thread) attemptTask(st *state, input any, entered time.Time, retries int) (stepResult, error) {
	ev := e.newEnv(st, input, entered, retries)
	eff := input
	var err error
	if !st.jsonata {
		if eff, err = applyInputPath(st.inputPath, input, ev); err != nil {
			return stepResult{}, err
		}
		ev.input = eff
	}
	var tk *taskWait
	if st.waitToken || st.jobRun {
		// A .sync task has a token too, for its heartbeats.
		tk = e.s.newTask(e.execution)
		tk.beatsOnly = st.jobRun
		defer e.s.releaseTask(tk)
		ev.ctx["Task"] = map[string]any{"Token": tk.token}
	}
	var timeout, heartbeat time.Duration
	params := eff
	if st.jsonata {
		je := e.jenv(ev, input)
		if timeout, heartbeat, err = taskTimersJSONata(st, je); err != nil {
			return stepResult{}, err
		}
		if st.args != nil {
			if params, err = st.args.eval(je, "Arguments"); err != nil {
				return stepResult{}, err
			}
		}
	} else {
		if timeout, heartbeat, err = taskTimers(st, ev); err != nil {
			return stepResult{}, err
		}
		if st.parameters != nil {
			if params, err = st.parameters.eval(ev); err != nil {
				return stepResult{}, err
			}
		}
	}
	var result any
	if e.s.isActivityARN(st.baseResource) {
		result, err = e.runActivity(st, params, taskClocks{timeout: timeout, heartbeat: heartbeat})
	} else {
		fn, ok := e.s.integration(st.baseResource)
		if !ok {
			return stepResult{}, runtimeError("no integration is registered for the Task resource %q", st.baseResource)
		}
		result, err = e.callTask(st, fn, params, tk, timeout, heartbeat)
	}
	if err != nil {
		return stepResult{}, err
	}
	if st.jsonata {
		return finishJSONata(st, e.jenv(ev, input, "result", result), result)
	}
	return finishPath(st, input, result, ev)
}

// taskTimersJSONata reads TimeoutSeconds and HeartbeatSeconds of a JSONata
// Task, which may be expressions.
func taskTimersJSONata(st *state, je *jenv) (timeout, heartbeat time.Duration, err error) {
	read := func(key string) (time.Duration, error) {
		n, ok, err := jsonataNumber(st, je, key)
		if err != nil || !ok {
			return 0, err
		}
		if n <= 0 {
			return 0, &IntegrationError{Name: errQueryEvaluation, Cause: key + " must be a positive number"}
		}
		return secondsToDuration(n), nil
	}
	if timeout, err = read("TimeoutSeconds"); err != nil {
		return 0, 0, err
	}
	heartbeat, err = read("HeartbeatSeconds")
	return timeout, heartbeat, err
}

// jsonataNumber evaluates the field key of a JSONata state as a number; ok
// is false when the state does not have it.
func jsonataNumber(st *state, je *jenv, key string) (n float64, ok bool, err error) {
	t := st.jf[key]
	if t == nil {
		return 0, false, nil
	}
	v, err := t.eval(je, key)
	if err != nil {
		return 0, false, err
	}
	n, isNum := toFloat(v)
	if !isNum || n < 0 {
		return 0, false, &IntegrationError{Name: errQueryEvaluation, Cause: key + " must be a non-negative number, got " + encodeJSON(v)}
	}
	return n, true, nil
}

// taskTimers reads TimeoutSeconds and HeartbeatSeconds, or their Path forms.
func taskTimers(st *state, ev *env) (timeout, heartbeat time.Duration, err error) {
	read := func(fixed *float64, path *ref) (time.Duration, error) {
		if fixed != nil {
			return secondsToDuration(*fixed), nil
		}
		if path == nil {
			return 0, nil
		}
		v, ok := path.eval(ev)
		n, isNum := toFloat(v)
		if !ok || !isNum || n <= 0 {
			return 0, runtimeError("the path %s must point at a positive number of seconds", path.p.raw)
		}
		return secondsToDuration(n), nil
	}
	if timeout, err = read(st.timeout, st.timeoutPath); err != nil {
		return 0, 0, err
	}
	heartbeat, err = read(st.heartbeat, st.hbPath)
	return timeout, heartbeat, err
}

// callTask runs the Task through its integration, in the pattern its
// Resource names. The task's clocks start with its TaskStarted event.
//
//   - Request response: the call is the task.
//   - .waitForTaskToken: the call submits the work, and the task then waits
//     for SendTaskSuccess or SendTaskFailure.
//   - .sync (run a job): the integration starts the job, reports it as
//     submitted, and returns when the job is done; the task may send
//     heartbeats with its token meanwhile.
//
// A task whose TimeoutSeconds, or whose HeartbeatSeconds without a
// heartbeat, runs out fails with States.Timeout and a TaskTimedOut event.
func (e *thread) callTask(st *state, fn Integration, params any, tk *taskWait, timeout, heartbeat time.Duration) (any, error) {
	body := json.RawMessage(encodeJSON(params))
	scheduled := st.taskDetails()
	scheduled["region"] = e.s.identity.Region
	scheduled["parameters"] = string(body)
	if timeout > 0 {
		scheduled["timeoutInSeconds"] = int64(timeout / time.Second)
	}
	if heartbeat > 0 {
		scheduled["heartbeatInSeconds"] = int64(heartbeat / time.Second)
	}
	e.add("TaskScheduled", "taskScheduledEventDetails", scheduled)
	e.add("TaskStarted", "taskStartedEventDetails", st.taskDetails())
	clocks := taskClocks{started: e.s.clock.Now(), timeout: timeout, heartbeat: heartbeat}
	if tk != nil {
		e.s.startTask(tk, clocks.started)
	}

	var (
		res any
		err error
	)
	switch {
	case st.waitToken:
		res, err = e.callbackTask(st, fn, body, tk, clocks)
	case st.jobRun:
		res, err = e.jobRunTask(st, fn, body, tk, clocks)
	default:
		var out json.RawMessage
		if out, err = e.invoke(fn, body, clocks, nil, nil); err == nil {
			res, err = decodeResult(out)
		}
		err = e.taskFailed(st, err)
	}
	if err != nil {
		return nil, err
	}
	details := st.taskDetails()
	details["output"] = encodeJSON(res)
	details["outputDetails"] = map[string]any{"truncated": false}
	e.add("TaskSucceeded", "taskSucceededEventDetails", details)
	return res, nil
}

// callbackTask is a .waitForTaskToken task: the integration's call submits
// the work, and the result comes through SendTaskSuccess or SendTaskFailure.
func (e *thread) callbackTask(st *state, fn Integration, body json.RawMessage, tk *taskWait, clocks taskClocks) (any, error) {
	out, err := fn(e.ctx, body)
	if err != nil {
		return nil, e.taskSubmitFailed(st, classify(err))
	}
	e.taskSubmitted(st, out)
	return e.awaitToken(tk, clocks, func(ie *IntegrationError) error { return e.taskFailed(st, ie) })
}

// jobRunTask is a .sync task: the integration reports the job it started
// through TaskSubmitted and returns when the job is done.
func (e *thread) jobRunTask(st *state, fn Integration, body json.RawMessage, tk *taskWait, clocks taskClocks) (any, error) {
	submitted := false
	out, err := e.invoke(fn, body, clocks, tk, func(output json.RawMessage) {
		submitted = true
		e.taskSubmitted(st, output)
	})
	if err == nil && !submitted {
		// An integration that does not say when its job started.
		e.taskSubmitted(st, nil)
	}
	var ie *IntegrationError
	if err != nil && !submitted && errors.As(classify(err), &ie) && ie.Name != errTimeout {
		e.s.finishTask(tk)
		return nil, e.taskSubmitFailed(st, ie)
	}
	if err != nil {
		if !errors.As(classify(err), &ie) || ie.Name != errTimeout {
			e.s.finishTask(tk) // only a timed out task leaves its token behind
		}
		return nil, e.taskFailed(st, err)
	}
	e.s.finishTask(tk)
	res, err := decodeResult(out)
	return res, e.taskFailed(st, err)
}

// taskDetails are the fields every Task event carries: the service of the
// integration and its action, with the suffix of its pattern.
func (st *state) taskDetails() map[string]any {
	resourceType, action := splitTaskResource(st.resource)
	return map[string]any{"resource": action, "resourceType": resourceType}
}

func (e *execution) taskSubmitted(st *state, output json.RawMessage) {
	details := st.taskDetails()
	if len(output) > 0 {
		details["output"] = string(output)
		details["outputDetails"] = map[string]any{"truncated": false}
	}
	e.add("TaskSubmitted", "taskSubmittedEventDetails", details)
}

func (e *execution) taskSubmitFailed(st *state, err error) error {
	var ie *IntegrationError
	if errors.As(err, &ie) {
		details := st.taskDetails()
		details["error"], details["cause"] = ie.Name, ie.Cause
		e.add("TaskSubmitFailed", "taskSubmitFailedEventDetails", details)
	}
	return err
}

func decodeResult(out json.RawMessage) (any, error) {
	if len(strings.TrimSpace(string(out))) == 0 {
		return nil, nil
	}
	v, err := decodeJSON(string(out))
	if err != nil {
		return nil, &IntegrationError{Name: errTaskFailed, Cause: "the integration returned invalid JSON: " + err.Error()}
	}
	return v, nil
}

// splitTaskResource reads the service and the action of a Task resource:
// "arn:aws:states:::sqs:sendMessage.waitForTaskToken" is the action
// "sendMessage.waitForTaskToken" of "sqs", and an AWS SDK integration,
// "arn:aws:states:::aws-sdk:dynamodb:putItem", is "putItem" of
// "aws-sdk:dynamodb". A Lambda function's ARN is that function of "lambda".
func splitTaskResource(resource string) (resourceType, action string) {
	rest, ok := strings.CutPrefix(resource, "arn:aws:states:::")
	if !ok {
		return "lambda", resource
	}
	rest, version := strings.CutSuffix(rest, ".sync:2")
	i := strings.LastIndexByte(rest, ':')
	if i < 0 {
		return rest, ""
	}
	action = rest[i+1:]
	if version {
		action += ".sync:2"
	}
	return rest[:i], action
}

// taskFailed records a failed task, with TaskTimedOut for a timeout and
// TaskFailed for any other error, and passes the error on. An error that
// ends the whole execution is not the task's to record.
func (e *execution) taskFailed(st *state, err error) error {
	if err == nil {
		return nil
	}
	err = classify(err)
	var ie *IntegrationError
	if errors.As(err, &ie) {
		details := st.taskDetails()
		details["error"], details["cause"] = ie.Name, ie.Cause
		if ie.Name == errTimeout {
			e.add("TaskTimedOut", "taskTimedOutEventDetails", details)
		} else {
			e.add("TaskFailed", "taskFailedEventDetails", details)
		}
	}
	return err
}

// taskClocks are the limits of a task: when it started, its TimeoutSeconds
// and its HeartbeatSeconds (0: none).
type taskClocks struct {
	started            time.Time
	timeout, heartbeat time.Duration
}

// deadline is when the task times out, given its last heartbeat; zero means
// never.
func (c taskClocks) deadline(lastBeat time.Time) time.Time {
	var at time.Time
	if c.timeout > 0 {
		at = c.started.Add(c.timeout)
	}
	if c.heartbeat > 0 {
		if hb := lastBeat.Add(c.heartbeat); at.IsZero() || hb.Before(at) {
			at = hb
		}
	}
	return at
}

func errTaskTimeout() *IntegrationError {
	return &IntegrationError{Name: errTimeout, Cause: "The task timed out."}
}

// submitKey carries, in the context of a .sync integration's call, the
// function that reports the job as submitted.
type submitKey struct{}

// TaskSubmitted tells Step Functions that the job a .sync (run a job)
// integration waits for has started; output is the response of the call that
// started it, as JSON, or nil. The task then records TaskSubmitted. It does
// nothing in the call of any other integration.
func TaskSubmitted(ctx context.Context, output json.RawMessage) {
	if fn, ok := ctx.Value(submitKey{}).(func(json.RawMessage)); ok {
		fn(output)
	}
}

// invoke calls fn beside the task's clocks and cancels it when one of them
// runs out. tk, when given, is the task's token, whose heartbeats move the
// heartbeat clock; without it no heartbeat can come. submitted, when given,
// receives what the integration reports through TaskSubmitted.
func (e *thread) invoke(fn Integration, body json.RawMessage, clocks taskClocks, tk *taskWait, submitted func(json.RawMessage)) (json.RawMessage, error) {
	parent := e.ctx
	if submitted != nil {
		// The integration reports from the goroutine of its call, before the
		// call returns, so the event precedes the ones of the task's end.
		parent = context.WithValue(parent, submitKey{}, submitted)
	}
	if clocks.timeout == 0 && clocks.heartbeat == 0 {
		return fn(parent, body)
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	var (
		out  json.RawMessage
		err  error
		done = make(chan struct{})
	)
	go func() {
		defer close(done)
		out, err = fn(ctx, body)
	}()
	// events fires for a heartbeat and is closed when the call returns.
	var events <-chan struct{} = done
	if tk != nil {
		merged := make(chan struct{}, 1)
		go func() {
			for {
				select {
				case <-done:
					close(merged)
					return
				case <-tk.notify:
					poke1(merged)
				}
			}
		}()
		events = merged
	}
	for {
		select {
		case <-done:
			return out, err
		default:
		}
		last := clocks.started
		if tk != nil {
			last = e.s.lastBeat(tk)
		}
		deadline := clocks.deadline(last)
		if !deadline.IsZero() && !e.s.clock.Now().Before(deadline) {
			cancel()
			<-done
			return nil, errTaskTimeout()
		}
		if berr := e.block(deadline, events); berr != nil {
			cancel()
			<-done
			return nil, berr
		}
	}
}

func poke1(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// newTokenValue is the opaque task token handed to a .waitForTaskToken task.
func newTokenValue() string { return tokenPrefix + awsapi.NewID() }
