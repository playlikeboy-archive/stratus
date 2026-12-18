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
	if st.waitToken {
		tk = e.s.newTask(e.execution)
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
		result, err = e.runActivity(st, params, timeout, heartbeat)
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

// callTask calls the integration and, for .waitForTaskToken, waits for the
// task to be completed through SendTask*.
func (e *thread) callTask(st *state, fn Integration, params any, tk *taskWait, timeout, heartbeat time.Duration) (any, error) {
	body := json.RawMessage(encodeJSON(params))
	scheduled := map[string]any{
		"resource": st.baseResource, "resourceType": resourceType(st.baseResource),
		"region": e.s.identity.Region, "parameters": string(body),
	}
	if timeout > 0 {
		scheduled["timeoutInSeconds"] = int64(timeout / time.Second)
	}
	e.add("TaskScheduled", "taskScheduledEventDetails", scheduled)

	var (
		out json.RawMessage
		err error
		res any
	)
	if tk != nil {
		out, err = fn(e.ctx, body)
	} else {
		out, err = e.invoke(fn, body, timeout)
	}
	switch {
	case err != nil:
		err = e.taskFailed(st, classify(err))
	case tk != nil:
		res, err = e.awaitToken(tk, timeout, heartbeat, func(ie *IntegrationError) error { return e.taskFailed(st, ie) })
	default:
		res, err = decodeResult(out)
	}
	if err != nil {
		return nil, err
	}
	e.add("TaskSucceeded", "taskSucceededEventDetails", map[string]any{
		"resource": st.baseResource, "resourceType": resourceType(st.baseResource), "output": encodeJSON(res),
		"outputDetails": map[string]any{"truncated": false},
	})
	return res, nil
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

// resourceType is the service part of "arn:aws:states:::sqs:sendMessage".
func resourceType(resource string) string {
	rest, ok := strings.CutPrefix(resource, "arn:aws:states:::")
	if !ok {
		return "lambda"
	}
	service, _, _ := strings.Cut(rest, ":")
	return service
}

// taskFailed records a failed task and passes the error on, unless it ends
// the whole execution.
func (e *execution) taskFailed(st *state, err error) error {
	var ie *IntegrationError
	if errors.As(err, &ie) {
		e.add("TaskFailed", "taskFailedEventDetails", map[string]any{
			"resource": st.baseResource, "resourceType": resourceType(st.baseResource),
			"error": ie.Name, "cause": ie.Cause,
		})
	}
	return err
}

// invoke calls fn. With a timeout it runs the call beside the clock and
// cancels it when the clock gets there first.
func (e *thread) invoke(fn Integration, body json.RawMessage, timeout time.Duration) (json.RawMessage, error) {
	if timeout == 0 {
		return fn(e.ctx, body)
	}
	ctx, cancel := context.WithCancel(e.ctx)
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
	deadline := e.s.clock.Now().Add(timeout)
	for {
		select {
		case <-done:
			return out, err
		default:
		}
		if !e.s.clock.Now().Before(deadline) {
			cancel()
			<-done
			return nil, &IntegrationError{Name: errTimeout, Cause: "The task timed out."}
		}
		if berr := e.block(deadline, done); berr != nil {
			cancel()
			<-done
			return nil, berr
		}
	}
}

// newTokenValue is the opaque task token handed to a .waitForTaskToken task.
func newTokenValue() string { return tokenPrefix + awsapi.NewID() }
