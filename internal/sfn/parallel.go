package sfn

import (
	"fmt"
	"time"
)

func (s *state) parseParallel(m map[string]any, p *defParser) error {
	list, ok := m["Branches"].([]any)
	if !ok || len(list) == 0 {
		return fmt.Errorf("a Parallel state needs a non-empty Branches array")
	}
	for i, b := range list {
		d, err := p.parseBranch(b, fmt.Sprintf("Branches[%d]", i))
		if err != nil {
			return err
		}
		if _, has := b.(map[string]any)["ProcessorConfig"]; has {
			return fmt.Errorf("Branches[%d]: ProcessorConfig is a field of a Map state's ItemProcessor", i)
		}
		s.branches = append(s.branches, d)
	}
	return nil
}

// runParallel runs every branch at once on the state's effective input and
// gathers their outputs in branch order. A failing branch stops the others.
func (e *thread) runParallel(st *state, input any, entered time.Time) (outcome, error) {
	return e.withRetry(st, input, entered, func(retries int) (stepResult, error) {
		ev := e.newEnv(st, input, entered, retries)
		params, err := e.stateArguments(st, input, ev)
		if err != nil {
			return stepResult{}, err
		}
		e.add("ParallelStateStarted", "", nil)
		results, err := e.fanOut(len(st.branches), 0, func(th *thread, i int) (any, error) {
			b := st.branches[i]
			return th.runStates(b, b.startAt, params, time.Time{})
		}, nil)
		switch {
		case aborted(err):
			e.add("ParallelStateAborted", "", nil)
			return stepResult{}, err
		case err != nil:
			e.add("ParallelStateFailed", "", nil)
			return stepResult{}, err
		}
		e.add("ParallelStateSucceeded", "", nil)
		return e.finishResult(st, input, results, ev)
	})
}

// stateArguments is what a Task or a Parallel state works on: in JSONPath
// its Parameters applied to the effective input, in JSONata its Arguments.
// For JSONPath it leaves the effective input in ev.
func (e *thread) stateArguments(st *state, input any, ev *env) (any, error) {
	if st.jsonata {
		if st.args == nil {
			return input, nil
		}
		return st.args.eval(e.jenv(ev, input), "Arguments")
	}
	eff, err := applyInputPath(st.inputPath, input, ev)
	if err != nil {
		return nil, err
	}
	ev.input = eff
	if st.parameters == nil {
		return eff, nil
	}
	return st.parameters.eval(ev)
}

// finishResult makes the output of a state that produced result.
func (e *thread) finishResult(st *state, input, result any, ev *env) (stepResult, error) {
	if st.jsonata {
		return finishJSONata(st, e.jenv(ev, input, "result", result), result)
	}
	return finishPath(st, input, result, ev)
}
