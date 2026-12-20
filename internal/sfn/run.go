package sfn

import (
	"errors"
	"time"
)

// outcome is where a state sends the execution: to next with output, or, with
// end, to the end of the execution. assigned are the variables the state
// sets as it leaves.
type outcome struct {
	output   any
	next     string
	end      bool
	assigned map[string]any
}

// stepResult is what one attempt of a state produced.
type stepResult struct {
	output   any
	assigned map[string]any
}

// run walks the machine from StartAt until a terminal state, a failure, a
// stop or a reset. It is the body of the execution's goroutine.
func (e *execution) run() { e.runFrom(e.m.def.startAt, e.input, time.Time{}, nil) }

// runFrom walks the machine from the state name, given input. A zero resumed
// enters that state now; otherwise the execution was restored in it, entered
// at resumed: its StateEntered event is already in the history, and a Wait
// ends when it would have, not a full wait after the restore. vars are the
// workflow variables the execution had then.
func (e *execution) runFrom(name string, input any, resumed time.Time, vars map[string]any) {
	defer close(e.done)
	th := &thread{execution: e, ctx: e.ctx, top: true, vars: vars}
	out, err := th.runStates(e.m.def, name, input, resumed)
	if err != nil {
		e.fail(err)
		return
	}
	e.finish(statusSucceeded, encodeJSON(out), "", "")
}

// runStates walks def from the state name until a terminal state and
// returns its output, or the error that ended the walk.
func (e *thread) runStates(def *Definition, name string, input any, resumed time.Time) (any, error) {
	for {
		if e.ctx.Err() != nil {
			return nil, errCancelled
		}
		// Checked between states too: a loop that never waits would otherwise
		// outrun its timeout and grow its history without end.
		if !e.deadline.IsZero() && !e.s.clock.Now().Before(e.deadline) {
			return nil, errExecTimeout
		}
		if e.historyLen() >= maxHistoryEvents {
			return nil, errHistoryFull
		}
		out, err := e.runState(def.states[name], input, resumed)
		resumed = time.Time{}
		if err != nil {
			return nil, err
		}
		if out.end {
			return out.output, nil
		}
		name, input = out.next, out.output
	}
}

// fail records why the execution could not continue. A cancelled execution
// has already been closed by whoever cancelled it.
func (e *execution) fail(err error) {
	var ie *IntegrationError
	switch {
	case errors.Is(err, errCancelled):
	case errors.Is(err, errExecTimeout):
		e.finish(statusTimedOut, "", "", "")
	case errors.Is(err, errHistoryFull):
		e.finish(statusFailed, "", errRuntime, "The execution reached the maximum number of history events (25000).")
	case errors.As(err, &ie):
		e.finish(statusFailed, "", ie.Name, ie.Cause)
	default:
		e.finish(statusFailed, "", errRuntime, err.Error())
	}
}

func (e *thread) runState(st *state, input any, resumed time.Time) (outcome, error) {
	entered := resumed
	if entered.IsZero() {
		entered = e.s.clock.Now()
		e.stateEntered(st, input, entered)
	}
	var (
		out outcome
		err error
	)
	switch st.typ {
	case "Pass":
		out, err = e.runPass(st, input, entered)
	case "Wait":
		out, err = e.runWait(st, input, entered)
	case "Choice":
		out, err = e.runChoice(st, input, entered)
	case "Succeed":
		out, err = e.runSucceed(st, input, entered)
	case "Fail":
		err = e.runFail(st, input, entered)
	case "Task":
		out, err = e.runTask(st, input, entered)
	case "Parallel":
		out, err = e.runParallel(st, input, entered)
	case "Map":
		out, err = e.runMap(st, input, entered)
	}
	if err != nil {
		return outcome{}, err
	}
	e.assign(out.assigned)
	e.stateExited(st, out.output, out.assigned)
	return out, nil
}

func iso(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

// newEnv builds what paths read: the state input and the context object.
func (e *thread) newEnv(st *state, input any, entered time.Time, retries int) *env {
	ev := &env{input: input, ctx: map[string]any{
		"Execution": map[string]any{
			"Id": e.arn, "Name": e.name, "StartTime": iso(e.started), "Input": e.input, "RoleArn": e.m.roleARN,
		},
		"StateMachine": map[string]any{"Id": e.m.arn, "Name": e.m.name},
		"State":        map[string]any{"Name": st.name, "EnteredTime": iso(entered), "RetryCount": retries},
	}, vars: e.vars}
	return ev
}

func (st *state) outcome(r stepResult) outcome {
	return outcome{output: r.output, next: st.next, end: st.end, assigned: r.assigned}
}

// jenv builds what the JSONata expressions of a state read: $states.input,
// $states.context and the variables, with extra members of $states.
func (e *thread) jenv(ev *env, input any, extra ...any) *jenv {
	states := map[string]any{"input": input, "context": ev.ctx}
	for i := 0; i+1 < len(extra); i += 2 {
		states[extra[i].(string)] = extra[i+1]
	}
	return &jenv{ctx: e.ctx, states: states, vars: e.vars}
}

// outputJSONata is the output of a JSONata state: its Output, or def.
func outputJSONata(t *jtemplate, je *jenv, def any) (any, error) {
	if t == nil {
		return def, nil
	}
	return t.eval(je, "Output")
}

// finishJSONata computes the Output and the Assign of a JSONata state from
// the bindings of its end, $states.result included where there is one.
func finishJSONata(st *state, je *jenv, def any) (stepResult, error) {
	out, err := outputJSONata(st.output, je, def)
	if err != nil {
		return stepResult{}, err
	}
	assigned, err := st.assign.eval(nil, je)
	return stepResult{output: out, assigned: assigned}, err
}

// finishPath runs the tail of a JSONPath state: Assign, which reads the
// result as the task, the branches or the iterations gave it, beside
// ResultSelector, then ResultPath and OutputPath.
func finishPath(st *state, rawInput, result any, ev *env) (stepResult, error) {
	assigned, err := st.assign.eval(&env{input: result, ctx: ev.ctx, vars: ev.vars}, nil)
	if err != nil {
		return stepResult{}, err
	}
	if st.resultSelector != nil {
		r, err := st.resultSelector.eval(&env{input: result, ctx: ev.ctx, vars: ev.vars})
		if err != nil {
			return stepResult{}, err
		}
		result = r
	}
	merged := applyResultPath(st.resultPath, rawInput, result)
	out, err := applyOutputPath(st.outputPath, merged, ev)
	return stepResult{output: out, assigned: assigned}, err
}

func (e *thread) runPass(st *state, input any, entered time.Time) (outcome, error) {
	ev := e.newEnv(st, input, entered, 0)
	if st.jsonata {
		r, err := finishJSONata(st, e.jenv(ev, input), input)
		return st.outcome(r), err
	}
	eff, err := applyInputPath(st.inputPath, input, ev)
	if err != nil {
		return outcome{}, err
	}
	ev.input = eff
	result := eff
	if st.parameters != nil {
		if result, err = st.parameters.eval(ev); err != nil {
			return outcome{}, err
		}
	}
	if st.hasResult {
		result = st.result
	}
	r, err := finishPath(st, input, result, ev)
	return st.outcome(r), err
}

func (e *thread) runWait(st *state, input any, entered time.Time) (outcome, error) {
	ev := e.newEnv(st, input, entered, 0)
	var (
		until time.Time
		je    *jenv
		err   error
	)
	eff := input
	if st.jsonata {
		je = e.jenv(ev, input)
		until, err = waitUntilJSONata(st, entered, je)
	} else {
		if eff, err = applyInputPath(st.inputPath, input, ev); err != nil {
			return outcome{}, err
		}
		ev.input = eff
		until, err = waitUntil(st, entered, ev)
	}
	if err != nil {
		return outcome{}, err
	}
	if err := e.sleepUntil(until); err != nil {
		return outcome{}, err
	}
	if st.jsonata {
		r, err := finishJSONata(st, je, input)
		return st.outcome(r), err
	}
	assigned, err := st.assign.eval(ev, nil)
	if err != nil {
		return outcome{}, err
	}
	out, err := applyOutputPath(st.outputPath, eff, ev)
	return st.outcome(stepResult{output: out, assigned: assigned}), err
}

// waitUntilJSONata is the moment a JSONata Wait state ends.
func waitUntilJSONata(st *state, entered time.Time, je *jenv) (time.Time, error) {
	if t := st.jf["Seconds"]; t != nil {
		v, err := t.eval(je, "Seconds")
		if err != nil {
			return time.Time{}, err
		}
		n, ok := toFloat(v)
		if !ok || n < 0 {
			return time.Time{}, &IntegrationError{Name: errQueryEvaluation, Cause: "Seconds must be a non-negative number, got " + encodeJSON(v)}
		}
		return entered.Add(secondsToDuration(n)), nil
	}
	v, err := st.jf["Timestamp"].eval(je, "Timestamp")
	if err != nil {
		return time.Time{}, err
	}
	str, _ := v.(string)
	ts, perr := time.Parse(time.RFC3339, str)
	if perr != nil {
		return time.Time{}, &IntegrationError{Name: errQueryEvaluation, Cause: "Timestamp must be an RFC3339 timestamp, got " + encodeJSON(v)}
	}
	return ts, nil
}

// waitUntil is the moment a Wait state ends.
func waitUntil(st *state, entered time.Time, ev *env) (time.Time, error) {
	switch {
	case st.seconds != nil:
		return entered.Add(secondsToDuration(*st.seconds)), nil
	case st.timestamp != nil:
		return *st.timestamp, nil
	case st.secondsPath != nil:
		v, ok := st.secondsPath.eval(ev)
		n, isNum := toFloat(v)
		if !ok || !isNum || n < 0 {
			return time.Time{}, runtimeError("SecondsPath %s must point at a non-negative number", st.secondsPath.p.raw)
		}
		return entered.Add(secondsToDuration(n)), nil
	}
	v, ok := st.timestampPath.eval(ev)
	s, _ := v.(string)
	t, err := time.Parse(time.RFC3339, s)
	if !ok || err != nil {
		return time.Time{}, runtimeError("TimestampPath %s must point at an RFC3339 timestamp", st.timestampPath.p.raw)
	}
	return t, nil
}

func secondsToDuration(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

func errNoChoice() error {
	return &IntegrationError{Name: "States.NoChoiceMatched", Cause: "No Choice rule matched and the state has no Default."}
}

func (e *thread) runChoice(st *state, input any, entered time.Time) (outcome, error) {
	ev := e.newEnv(st, input, entered, 0)
	if st.jsonata {
		return e.runChoiceJSONata(st, input, ev)
	}
	eff, err := applyInputPath(st.inputPath, input, ev)
	if err != nil {
		return outcome{}, err
	}
	ev.input = eff
	next, assign := st.def, st.assign
	for _, r := range st.choices {
		ok, rerr := r.eval(ev)
		if rerr != nil {
			return outcome{}, rerr
		}
		if ok {
			next, assign = r.next, r.assign
			break
		}
	}
	if next == "" {
		return outcome{}, errNoChoice()
	}
	assigned, err := assign.eval(ev, nil)
	if err != nil {
		return outcome{}, err
	}
	out, err := applyOutputPath(st.outputPath, eff, ev)
	return outcome{output: out, next: next, assigned: assigned}, err
}

func (e *thread) runChoiceJSONata(st *state, input any, ev *env) (outcome, error) {
	je := e.jenv(ev, input)
	next, output, assign := st.def, st.output, st.assign
	for _, r := range st.choices {
		v, err := r.condition.eval(je, "Condition")
		if err != nil {
			return outcome{}, err
		}
		ok, isBool := v.(bool)
		if !isBool {
			return outcome{}, &IntegrationError{Name: errQueryEvaluation, Cause: "a Condition must evaluate to a boolean, got " + encodeJSON(v)}
		}
		if ok {
			// A rule that matched assigns its own variables or none: the
			// state's Assign is for the Default.
			next, assign = r.next, r.assign
			if r.output != nil {
				output = r.output
			}
			break
		}
	}
	if next == "" {
		return outcome{}, errNoChoice()
	}
	out, err := outputJSONata(output, je, input)
	if err != nil {
		return outcome{}, err
	}
	assigned, err := assign.eval(nil, je)
	return outcome{output: out, next: next, assigned: assigned}, err
}

func (e *thread) runSucceed(st *state, input any, entered time.Time) (outcome, error) {
	ev := e.newEnv(st, input, entered, 0)
	if st.jsonata {
		out, err := outputJSONata(st.output, e.jenv(ev, input), input)
		return outcome{output: out, end: true}, err
	}
	eff, err := applyInputPath(st.inputPath, input, ev)
	if err != nil {
		return outcome{}, err
	}
	out, err := applyOutputPath(st.outputPath, eff, ev)
	return outcome{output: out, end: true}, err
}

func (e *thread) runFail(st *state, input any, entered time.Time) error {
	ev := e.newEnv(st, input, entered, 0)
	name, cause := st.errName, st.cause
	if st.jsonata {
		je := e.jenv(ev, input)
		for _, f := range []struct {
			key string
			dst *string
		}{{"Error", &name}, {"Cause", &cause}} {
			t := st.jf[f.key]
			if t == nil {
				continue
			}
			v, err := t.eval(je, f.key)
			if err != nil {
				return err
			}
			s, ok := v.(string)
			if !ok {
				return &IntegrationError{Name: errQueryEvaluation, Cause: "the " + f.key + " of a Fail state must be a string, got " + encodeJSON(v)}
			}
			*f.dst = s
		}
		return &IntegrationError{Name: name, Cause: cause}
	}
	for _, f := range []struct {
		path *ref
		dst  *string
	}{{st.errPath, &name}, {st.causePt, &cause}} {
		if f.path == nil {
			continue
		}
		v, ok := f.path.eval(ev)
		s, isStr := v.(string)
		if !ok || !isStr {
			return runtimeError("the path %s of a Fail state must point at a string", f.path.p.raw)
		}
		*f.dst = s
	}
	return &IntegrationError{Name: name, Cause: cause}
}
