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
	if s.jsonata {
		return s.parseMapJSONata(m)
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
	return e.withRetry(st, input, entered, func(retries int) (stepResult, error) {
		ev := e.newEnv(st, input, entered, retries)
		var (
			plan mapPlan
			err  error
		)
		if st.jsonata {
			plan, err = e.mapPlanJSONata(st, input, ev)
		} else {
			plan, err = mapPlanPath(st, input, ev)
		}
		if err != nil {
			return stepResult{}, err
		}
		e.add("MapStateStarted", "mapStateStartedEventDetails", map[string]any{"length": len(plan.inputs)})
		results, err := e.fanOut(len(plan.inputs), plan.limit, func(th *thread, i int) (any, error) {
			return th.runIteration(st, i, plan.inputs[i])
		}, plan.tolerate)
		switch {
		case aborted(err):
			e.add("MapStateAborted", "", nil)
			return stepResult{}, err
		case err != nil:
			e.add("MapStateFailed", "", nil)
			return stepResult{}, err
		}
		if results == nil {
			results = []any{}
		}
		e.add("MapStateSucceeded", "", nil)
		return e.finishResult(st, input, results, ev)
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

// mapPlan is what a Map state runs: the input of each iteration, how many
// at once, and which failures it tolerates.
type mapPlan struct {
	inputs   []any
	limit    int
	tolerate func(*IntegrationError) error
}

// mapItem is one item a Map state iterates over: an element of an array,
// or a key-value pair of an object.
type mapItem struct {
	key   string
	keyed bool
	value any
}

// mapItems lists the items of an array, in order, or of an object, by key:
// the order of the members in the document is not kept.
func mapItems(v any) ([]mapItem, bool) {
	switch items := v.(type) {
	case []any:
		out := make([]mapItem, len(items))
		for i, el := range items {
			out[i] = mapItem{value: el}
		}
		return out, true
	case map[string]any:
		out := make([]mapItem, 0, len(items))
		for _, k := range sortedKeys(items) {
			out = append(out, mapItem{key: k, keyed: true, value: items[k]})
		}
		return out, true
	}
	return nil, false
}

// input is what the iteration gets without an ItemSelector: the element of
// an array, or the pair of an object, as its Key and its Value.
func (it mapItem) input() any {
	if it.keyed {
		return map[string]any{"Key": it.key, "Value": it.value}
	}
	return it.value
}

// withMapItem adds the item to the context object: its Index and Value,
// and, for a pair of an object, its Key.
func withMapItem(ctx map[string]any, i int, item mapItem) map[string]any {
	out := make(map[string]any, len(ctx)+1)
	for k, v := range ctx {
		out[k] = v
	}
	entry := map[string]any{"Index": i, "Value": item.value}
	if item.keyed {
		entry["Key"] = item.key
	}
	out["Map"] = map[string]any{"Item": entry}
	return out
}

// mapPlanPath reads the items and limits of a JSONPath Map state.
func mapPlanPath(st *state, input any, ev *env) (mapPlan, error) {
	eff, err := applyInputPath(st.inputPath, input, ev)
	if err != nil {
		return mapPlan{}, err
	}
	ev.input = eff
	cfg := st.mapCfg
	items := ev.input
	if cfg.itemsPath != nil {
		v, ok := cfg.itemsPath.eval(ev)
		if !ok {
			return mapPlan{}, runtimeError("the ItemsPath %s could not be found in the state's input", cfg.itemsPath.p.raw)
		}
		items = v
	}
	list, ok := mapItems(items)
	if !ok {
		return mapPlan{}, runtimeError("the items of the Map state must be a JSON array or object, got %s", encodeJSON(items))
	}
	inputs := make([]any, len(list))
	for i, item := range list {
		inputs[i] = item.input()
		if cfg.itemSelector == nil {
			continue
		}
		v, err := cfg.itemSelector.eval(&env{input: ev.input, ctx: withMapItem(ev.ctx, i, item), vars: ev.vars})
		if err != nil {
			return mapPlan{}, err
		}
		inputs[i] = v
	}
	if b := cfg.batch; b != nil {
		size, _, err := b.maxItems.value(ev, "MaxItemsPerBatch")
		if err != nil {
			return mapPlan{}, err
		}
		var extra any
		if b.batchInput != nil {
			if extra, err = b.batchInput.eval(ev); err != nil {
				return mapPlan{}, err
			}
		}
		inputs = batchInputs(inputs, int(size), extra)
	}
	conc, _, err := cfg.maxConc.value(ev, "MaxConcurrency")
	if err != nil {
		return mapPlan{}, err
	}
	count, hasCount, err := cfg.toleratedN.value(ev, "ToleratedFailureCount")
	if err != nil {
		return mapPlan{}, err
	}
	pct, hasPct, err := cfg.toleratedPct.value(ev, "ToleratedFailurePercentage")
	if err != nil {
		return mapPlan{}, err
	}
	tolerate, err := tolerance(count, hasCount, pct, hasPct, len(inputs))
	return mapPlan{inputs: inputs, limit: int(conc), tolerate: tolerate}, err
}

// mapPlanJSONata reads the items and limits of a JSONata Map state.
func (e *thread) mapPlanJSONata(st *state, input any, ev *env) (mapPlan, error) {
	je := e.jenv(ev, input)
	items := input
	if t := st.jf["Items"]; t != nil {
		v, err := t.eval(je, "Items")
		if err != nil {
			return mapPlan{}, err
		}
		items = v
	}
	list, ok := mapItems(items)
	if !ok {
		return mapPlan{}, &IntegrationError{Name: errQueryEvaluation,
			Cause: "the items of the Map state must be a JSON array or object, got " + encodeJSON(items)}
	}
	inputs := make([]any, len(list))
	for i, item := range list {
		inputs[i] = item.input()
		sel := st.jf["ItemSelector"]
		if sel == nil {
			continue
		}
		ije := e.jenv(&env{ctx: withMapItem(ev.ctx, i, item)}, input)
		v, err := sel.eval(ije, "ItemSelector")
		if err != nil {
			return mapPlan{}, err
		}
		inputs[i] = v
	}
	if st.mapCfg.batch != nil {
		size, _, err := jsonataNumber(st, je, "MaxItemsPerBatch")
		if err != nil {
			return mapPlan{}, err
		}
		var extra any
		if t := st.jf["BatchInput"]; t != nil {
			if extra, err = t.eval(je, "BatchInput"); err != nil {
				return mapPlan{}, err
			}
		}
		inputs = batchInputs(inputs, int(size), extra)
	}
	conc, _, err := jsonataNumber(st, je, "MaxConcurrency")
	if err != nil {
		return mapPlan{}, err
	}
	count, hasCount, err := jsonataNumber(st, je, "ToleratedFailureCount")
	if err != nil {
		return mapPlan{}, err
	}
	pct, hasPct, err := jsonataNumber(st, je, "ToleratedFailurePercentage")
	if err != nil {
		return mapPlan{}, err
	}
	tolerate, err := tolerance(count, hasCount, pct, hasPct, len(inputs))
	return mapPlan{inputs: inputs, limit: int(conc), tolerate: tolerate}, err
}

// batchInputs groups the items in batches of size (0: one batch), each
// with the BatchInput, when there is one.
func batchInputs(items []any, size int, extra any) []any {
	if size < 1 {
		size = max(len(items), 1)
	}
	var out []any
	for start := 0; start < len(items); start += size {
		batch := map[string]any{"Items": items[start:min(start+size, len(items))]}
		if extra != nil {
			batch["BatchInput"] = extra
		}
		out = append(out, batch)
	}
	return out
}

// tolerance builds the check of a Map state's tolerated failures; nil
// tolerates none.
func tolerance(count float64, hasCount bool, pct float64, hasPct bool, n int) (func(*IntegrationError) error, error) {
	if hasPct && pct > 100 {
		return nil, runtimeError("ToleratedFailurePercentage must be from 0 to 100, got %v", pct)
	}
	if !hasCount && !hasPct {
		return nil, nil
	}
	failed := 0
	return func(*IntegrationError) error {
		failed++
		if (hasCount && float64(failed) > count) || (hasPct && float64(failed)*100 > pct*float64(n)) {
			return &IntegrationError{Name: errToleratedFailures, Cause: "The specified tolerated failure threshold was exceeded"}
		}
		return nil
	}, nil
}
