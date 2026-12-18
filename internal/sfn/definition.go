package sfn

import (
	"fmt"
	"sort"
	"time"
)

// Definition is a compiled state machine definition, or one branch of a
// Parallel state or the item processor of a Map state.
type Definition struct {
	startAt string
	states  map[string]*state
	timeout time.Duration // 0 means no limit
}

var topLevelFields = []string{"Comment", "StartAt", "States", "TimeoutSeconds", "Version", "QueryLanguage"}

// branchFields are the fields of a Parallel branch or a Map item processor.
var branchFields = []string{"Comment", "StartAt", "States", "ProcessorConfig"}

// defParser carries what the compilation of one document shares: the state
// names seen so far, which must be unique in the whole machine.
type defParser struct {
	names map[string]bool
	ql    string // the query language of the states being read
}

// parseDefinition compiles and validates an Amazon States Language document.
// hasIntegration tells whether a Task resource has a registered integration.
func parseDefinition(text string, hasIntegration func(string) bool) (*Definition, error) {
	v, err := decodeJSON(text)
	if err != nil {
		return nil, fmt.Errorf("the definition is not valid JSON: %w", err)
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("the definition must be a JSON object")
	}
	ql, err := queryLanguage(m, queryJSONPath)
	if err != nil {
		return nil, err
	}
	for k := range m {
		if !contains(topLevelFields, k) {
			return nil, fmt.Errorf("the definition has an unsupported or unknown field %s", k)
		}
	}
	p := &defParser{names: map[string]bool{}, ql: ql}
	d, err := p.parseStates(m)
	if err != nil {
		return nil, err
	}
	if t, has := m["TimeoutSeconds"]; has {
		n, isNum := toFloat(t)
		if !isNum || n <= 0 {
			return nil, fmt.Errorf("TimeoutSeconds must be a positive number")
		}
		d.timeout = time.Duration(n * float64(time.Second))
	}
	return d, d.checkIntegrations(hasIntegration)
}

// parseBranch compiles a Parallel branch or a Map item processor.
func (p *defParser) parseBranch(v any, what string) (*Definition, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%s must be an object", what)
	}
	if err := onlyFields(m, what, branchFields...); err != nil {
		return nil, err
	}
	d, err := p.parseStates(m)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	return d, nil
}

// parseStates compiles the StartAt and States of a machine or a branch.
func (p *defParser) parseStates(m map[string]any) (*Definition, error) {
	d := &Definition{states: map[string]*state{}}
	var ok bool
	if d.startAt, ok = m["StartAt"].(string); !ok || d.startAt == "" {
		return nil, fmt.Errorf("the definition needs a StartAt")
	}
	raw, ok := m["States"].(map[string]any)
	if !ok || len(raw) == 0 {
		return nil, fmt.Errorf("the definition needs a non-empty States object")
	}
	for _, name := range sortedKeys(raw) {
		if p.names[name] {
			return nil, fmt.Errorf("state names must be unique in the whole state machine, and %q is used twice", name)
		}
		p.names[name] = true
		st, err := p.parseState(name, raw[name])
		if err != nil {
			return nil, fmt.Errorf("state %q: %w", name, err)
		}
		d.states[name] = st
	}
	if err := d.validateGraph(); err != nil {
		return nil, err
	}
	return d, nil
}

// walk calls fn for every state of d and of the branches inside it.
func (d *Definition) walk(fn func(*state) error) error {
	for _, name := range sortedKeys(d.states) {
		st := d.states[name]
		if err := fn(st); err != nil {
			return err
		}
		for _, b := range st.branches {
			if err := b.walk(fn); err != nil {
				return err
			}
		}
		if st.processor != nil {
			if err := st.processor.walk(fn); err != nil {
				return err
			}
		}
	}
	return nil
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// validateGraph checks that StartAt and every transition target exist and
// that every state can be reached.
func (d *Definition) validateGraph() error {
	if _, ok := d.states[d.startAt]; !ok {
		return fmt.Errorf("StartAt %q is not a state of the machine", d.startAt)
	}
	for _, name := range sortedKeys(d.states) {
		for _, t := range d.states[name].targets() {
			if _, ok := d.states[t]; !ok {
				return fmt.Errorf("state %q transitions to %q, which is not a state of the machine", name, t)
			}
		}
	}
	seen := map[string]bool{d.startAt: true}
	queue := []string{d.startAt}
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		for _, t := range d.states[name].targets() {
			if !seen[t] {
				seen[t] = true
				queue = append(queue, t)
			}
		}
	}
	for _, name := range sortedKeys(d.states) {
		if !seen[name] {
			return fmt.Errorf("state %q is not reachable from StartAt", name)
		}
	}
	return nil
}

// checkIntegrations names the first Task resource nothing is registered for.
func (d *Definition) checkIntegrations(has func(string) bool) error {
	return d.walk(func(st *state) error {
		if st.typ == "Task" && !has(st.baseResource) {
			return fmt.Errorf("state %q: no integration is registered for the Task resource %q", st.name, st.baseResource)
		}
		return nil
	})
}
