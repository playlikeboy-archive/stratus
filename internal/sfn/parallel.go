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
	return e.withRetry(st, input, func(retries int) (any, error) {
		ev := e.newEnv(st, input, entered, retries)
		eff, err := applyInputPath(st.inputPath, input, ev)
		if err != nil {
			return nil, err
		}
		ev.input = eff
		params := eff
		if st.parameters != nil {
			if params, err = st.parameters.eval(ev); err != nil {
				return nil, err
			}
		}
		e.add("ParallelStateStarted", "", nil)
		results, err := e.fanOut(len(st.branches), 0, func(th *thread, i int) (any, error) {
			b := st.branches[i]
			return th.runStates(b, b.startAt, params, time.Time{})
		}, nil)
		switch {
		case aborted(err):
			e.add("ParallelStateAborted", "", nil)
			return nil, err
		case err != nil:
			e.add("ParallelStateFailed", "", nil)
			return nil, err
		}
		e.add("ParallelStateSucceeded", "", nil)
		return finishData(st, input, results, ev)
	})
}
