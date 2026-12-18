package sfn

import (
	"fmt"
	"math"
	"time"
)

// mapConfig is what a Map state adds to the common fields.
type mapConfig struct {
	distributed  bool
	itemsPath    *ref // nil: "$"
	itemSelector *template
	maxConc      *intOrRef
	toleratedN   *intOrRef
	toleratedPct *intOrRef
	batch        *batcher
}

// intOrRef is a number given in the definition or read from a path.
type intOrRef struct {
	n    float64
	path *ref
}

// batcher is a Map state's ItemBatcher.
type batcher struct {
	maxItems   *intOrRef
	batchInput *template
}

var processorFields = []string{"Mode", "ExecutionType"}

func (s *state) parseMap(m map[string]any, p *defParser) error {
	cfg := &mapConfig{}
	s.mapCfg = cfg
	proc, hasProc := m["ItemProcessor"]
	iter, hasIter := m["Iterator"]
	switch {
	case hasProc == hasIter:
		return fmt.Errorf("a Map state needs exactly one of ItemProcessor and Iterator")
	case hasIter:
		proc = iter
	}
	what := "ItemProcessor"
	if hasIter {
		what = "Iterator"
	}
	d, err := p.parseBranch(proc, what)
	if err != nil {
		return err
	}
	s.processor = d
	if pc, has := proc.(map[string]any)["ProcessorConfig"]; has {
		if cfg.distributed, err = parseProcessorConfig(pc); err != nil {
			return err
		}
	}
	if _, has := m["ItemReader"]; has {
		return fmt.Errorf("ItemReader is not supported by stratus: a Map state reads its items from its input")
	}
	if _, has := m["ResultWriter"]; has {
		return fmt.Errorf("ResultWriter is not supported by stratus: a Map state returns its results as its output")
	}
	if label, has := m["Label"]; has {
		if str, ok := label.(string); !ok || str == "" || len(str) > 40 {
			return fmt.Errorf("Label must be a string of 1 to 40 characters")
		}
	}
	if cfg.itemsPath, err = optionalRef(m, "ItemsPath"); err != nil {
		return err
	}
	if err := cfg.parseSelector(m, s); err != nil {
		return err
	}
	if cfg.maxConc, err = parseIntOrRef(m, "MaxConcurrency", 0, math.MaxInt32); err != nil {
		return err
	}
	if cfg.toleratedN, err = parseIntOrRef(m, "ToleratedFailureCount", 0, math.MaxInt32); err != nil {
		return err
	}
	if cfg.toleratedPct, err = parseIntOrRef(m, "ToleratedFailurePercentage", 0, 100); err != nil {
		return err
	}
	if v, has := m["ItemBatcher"]; has {
		if cfg.batch, err = parseBatcher(v); err != nil {
			return err
		}
	}
	return nil
}

// parseSelector reads ItemSelector or its legacy name, Parameters, which
// parseCommon has compiled as the state's parameters.
func (cfg *mapConfig) parseSelector(m map[string]any, s *state) error {
	v, has := m["ItemSelector"]
	if !has {
		cfg.itemSelector, s.parameters = s.parameters, nil
		return nil
	}
	if s.parameters != nil {
		return fmt.Errorf("ItemSelector and Parameters are mutually exclusive")
	}
	t, err := compileTemplate(v)
	if err != nil {
		return fmt.Errorf("ItemSelector: %w", err)
	}
	cfg.itemSelector = t
	return nil
}

func parseProcessorConfig(v any) (distributed bool, err error) {
	pc, ok := v.(map[string]any)
	if !ok {
		return false, fmt.Errorf("ProcessorConfig must be an object")
	}
	if err := onlyFields(pc, "ProcessorConfig", processorFields...); err != nil {
		return false, err
	}
	mode, hasMode := pc["Mode"]
	switch {
	case !hasMode, mode == "INLINE":
	case mode == "DISTRIBUTED":
		distributed = true
	default:
		return false, fmt.Errorf("ProcessorConfig.Mode must be INLINE or DISTRIBUTED")
	}
	et, hasType := pc["ExecutionType"]
	switch {
	case !hasType && distributed:
		return false, fmt.Errorf("ProcessorConfig.ExecutionType is required in DISTRIBUTED mode")
	case hasType && !distributed:
		return false, fmt.Errorf("ProcessorConfig.ExecutionType is allowed only in DISTRIBUTED mode")
	case hasType && et != typeStandard && et != typeExpress:
		return false, fmt.Errorf("ProcessorConfig.ExecutionType must be STANDARD or EXPRESS")
	}
	return distributed, nil
}

func parseBatcher(v any) (*batcher, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("ItemBatcher must be an object")
	}
	if err := onlyFields(m, "ItemBatcher", "MaxItemsPerBatch", "MaxItemsPerBatchPath", "MaxInputBytesPerBatch",
		"MaxInputBytesPerBatchPath", "BatchInput"); err != nil {
		return nil, err
	}
	b := &batcher{}
	var err error
	if b.maxItems, err = parseIntOrRef(m, "MaxItemsPerBatch", 1, math.MaxInt32); err != nil {
		return nil, err
	}
	if _, err = parseIntOrRef(m, "MaxInputBytesPerBatch", 1, 256*1024); err != nil {
		return nil, err
	}
	if v, has := m["BatchInput"]; has {
		if b.batchInput, err = compileTemplate(v); err != nil {
			return nil, fmt.Errorf("BatchInput: %w", err)
		}
	}
	return b, nil
}

// parseIntOrRef reads key, an integer from lo to hi, or key+"Path".
func parseIntOrRef(m map[string]any, key string, lo, hi float64) (*intOrRef, error) {
	v, has := m[key]
	pathRef, err := optionalRef(m, key+"Path")
	switch {
	case err != nil:
		return nil, err
	case has && pathRef != nil:
		return nil, fmt.Errorf("%s and %sPath are mutually exclusive", key, key)
	case pathRef != nil:
		return &intOrRef{path: pathRef}, nil
	case !has:
		return nil, nil
	}
	n, ok := toFloat(v)
	if !ok || n != math.Trunc(n) || n < lo || n > hi {
		return nil, fmt.Errorf("%s must be an integer from %v to %v", key, lo, hi)
	}
	return &intOrRef{n: n}, nil
}

// value reads the number; ok is false when it is not set.
func (x *intOrRef) value(ev *env, what string) (n float64, ok bool, err error) {
	if x == nil {
		return 0, false, nil
	}
	if x.path == nil {
		return x.n, true, nil
	}
	v, found := x.path.eval(ev)
	n, isNum := toFloat(v)
	if !found || !isNum || n < 0 {
		return 0, false, runtimeError("the path %s of %s must point at a non-negative number", x.path.p.raw, what)
	}
	return n, true, nil
}

// errToleratedFailures is the error of a Map state whose failed iterations
// exceed what it tolerates.
const errToleratedFailures = "States.ExceedToleratedFailureThreshold"

// runMap runs the item processor once per item of the state's input, at
// most MaxConcurrency at once, and gathers the outputs in item order.
func (e *thread) runMap(st *state, input any, entered time.Time) (outcome, error) {
	return e.withRetry(st, input, func(retries int) (any, error) {
		ev := e.newEnv(st, input, entered, retries)
		eff, err := applyInputPath(st.inputPath, input, ev)
		if err != nil {
			return nil, err
		}
		ev.input = eff
		inputs, err := mapInputs(st, ev)
		if err != nil {
			return nil, err
		}
		limit, tolerate, err := mapLimits(st, ev, len(inputs))
		if err != nil {
			return nil, err
		}
		e.add("MapStateStarted", "mapStateStartedEventDetails", map[string]any{"length": len(inputs)})
		results, err := e.fanOut(len(inputs), limit, func(th *thread, i int) (any, error) {
			return th.runIteration(st, i, inputs[i])
		}, tolerate)
		switch {
		case aborted(err):
			e.add("MapStateAborted", "", nil)
			return nil, err
		case err != nil:
			e.add("MapStateFailed", "", nil)
			return nil, err
		}
		if results == nil {
			results = []any{}
		}
		e.add("MapStateSucceeded", "", nil)
		return finishData(st, input, results, ev)
	})
}

func (e *thread) runIteration(st *state, i int, input any) (any, error) {
	details := map[string]any{"name": st.name, "index": i}
	e.add("MapIterationStarted", "mapIterationStartedEventDetails", details)
	out, err := e.runStates(st.processor, st.processor.startAt, input, time.Time{})
	switch {
	case err == nil:
		e.add("MapIterationSucceeded", "mapIterationSucceededEventDetails", details)
	case aborted(err):
		e.add("MapIterationAborted", "mapIterationAbortedEventDetails", details)
	default:
		e.add("MapIterationFailed", "mapIterationFailedEventDetails", details)
	}
	return out, err
}

// mapInputs reads the items and builds the input of each iteration: the
// item, or what ItemSelector makes of it, in batches with an ItemBatcher.
func mapInputs(st *state, ev *env) ([]any, error) {
	cfg := st.mapCfg
	items := ev.input
	if cfg.itemsPath != nil {
		v, ok := cfg.itemsPath.eval(ev)
		if !ok {
			return nil, runtimeError("the ItemsPath %s could not be found in the state's input", cfg.itemsPath.p.raw)
		}
		items = v
	}
	list, ok := items.([]any)
	if !ok {
		return nil, runtimeError("the items of the Map state must be a JSON array, got %s", encodeJSON(items))
	}
	inputs := make([]any, len(list))
	for i, item := range list {
		inputs[i] = item
		if cfg.itemSelector == nil {
			continue
		}
		ctx := make(map[string]any, len(ev.ctx)+1)
		for k, v := range ev.ctx {
			ctx[k] = v
		}
		ctx["Map"] = map[string]any{"Item": map[string]any{"Index": i, "Value": item}}
		v, err := cfg.itemSelector.eval(&env{input: ev.input, ctx: ctx})
		if err != nil {
			return nil, err
		}
		inputs[i] = v
	}
	if cfg.batch == nil {
		return inputs, nil
	}
	return batchInputs(cfg.batch, inputs, ev)
}

func batchInputs(b *batcher, items []any, ev *env) ([]any, error) {
	size := len(items)
	n, ok, err := b.maxItems.value(ev, "MaxItemsPerBatch")
	if err != nil {
		return nil, err
	}
	if ok && n >= 1 {
		size = int(n)
	}
	var extra any
	if b.batchInput != nil {
		if extra, err = b.batchInput.eval(ev); err != nil {
			return nil, err
		}
	}
	var out []any
	for start := 0; start < len(items); start += size {
		batch := map[string]any{"Items": items[start:min(start+size, len(items))]}
		if extra != nil {
			batch["BatchInput"] = extra
		}
		out = append(out, batch)
	}
	return out, nil
}

// mapLimits reads MaxConcurrency and the tolerated failures, which can be
// paths into the state's input.
func mapLimits(st *state, ev *env, n int) (limit int, tolerate func(*IntegrationError) error, err error) {
	cfg := st.mapCfg
	conc, _, err := cfg.maxConc.value(ev, "MaxConcurrency")
	if err != nil {
		return 0, nil, err
	}
	count, hasCount, err := cfg.toleratedN.value(ev, "ToleratedFailureCount")
	if err != nil {
		return 0, nil, err
	}
	pct, hasPct, err := cfg.toleratedPct.value(ev, "ToleratedFailurePercentage")
	if err != nil {
		return 0, nil, err
	}
	if hasPct && pct > 100 {
		return 0, nil, runtimeError("ToleratedFailurePercentage must be from 0 to 100, got %v", pct)
	}
	if !hasCount && !hasPct {
		return int(conc), nil, nil
	}
	failed := 0
	return int(conc), func(*IntegrationError) error {
		failed++
		if (hasCount && float64(failed) > count) || (hasPct && float64(failed)*100 > pct*float64(n)) {
			return &IntegrationError{Name: errToleratedFailures, Cause: "The specified tolerated failure threshold was exceeded"}
		}
		return nil
	}, nil
}
