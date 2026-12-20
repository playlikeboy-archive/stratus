package sfn

import (
	"fmt"
	"maps"
	"strconv"
	"strings"
)

// stepKind says what one hop of a JSONPath selects.
type stepKind int

const (
	stepKey      stepKind = iota // .name or ['name']: one member of an object
	stepIndex                    // [n] or [-n]: one element of an array
	stepWildcard                 // .* or [*]: every member or element
	stepKeys                     // ['a','b']: several members
	stepIndexes                  // [0,2]: several elements
	stepSlice                    // [from:to]: a range of elements
	stepFilter                   // [?(...)]: the elements a predicate accepts
	stepDeep                     // ..: the node and everything below it
)

// step is one hop of a JSONPath.
type step struct {
	kind     stepKind
	key      string
	index    int
	keys     []string
	indexes  []int
	from, to *int // the bounds of a slice; nil is an open end
	filter   filterExpr
}

// path is a parsed JSONPath. Step Functions follows the Jayway JsonPath
// syntax: $, .name, ['name'], [n], [-n], the wildcards .* and [*], recursive
// descent (..), unions (['a','b'], [0,1]), slices ([from:to]) and filters
// ([?(...)]). A path made only of names and indexes points at one node, and
// is what a reference path must be. A path with a wildcard, .., a union of
// indexes, a slice or a filter is indefinite: its value is the list of the
// nodes it matches.
type path struct {
	raw   string
	steps []step
}

func invalidPath(raw, reason string) error {
	return fmt.Errorf("invalid JSONPath %q: %s", raw, reason)
}

// parsePath parses a path that starts with a single "$".
func parsePath(raw string) (path, error) {
	if !strings.HasPrefix(raw, "$") {
		return path{}, fmt.Errorf("invalid JSONPath %q: it must start with $", raw)
	}
	steps, err := parseSteps(raw, 1, len(raw))
	return path{raw: raw, steps: steps}, err
}

// parseReferencePath parses a reference path: a path that can point at one
// node only, so with names and indexes and nothing else.
func parseReferencePath(raw string) (path, error) {
	p, err := parsePath(raw)
	if err != nil {
		return path{}, err
	}
	if !p.reference() {
		return path{}, errNotReference(raw)
	}
	return p, nil
}

func errNotReference(raw string) error {
	return fmt.Errorf("invalid reference path %q: a reference path identifies a single node, so it "+
		"takes only .name, ['name'] and [n], not wildcards, .., unions, slices or filters", raw)
}

// parseSteps parses raw[i:end], the hops after a "$" or an "@".
func parseSteps(raw string, i, end int) ([]step, error) {
	var steps []step
	for i < end {
		var (
			st   step
			next int
			err  error
		)
		switch raw[i] {
		case '.':
			if i+1 < end && raw[i+1] == '.' {
				// Recursive descent: the hop after it applies to every node below.
				steps = append(steps, step{kind: stepDeep})
				i += 2
				if i >= end {
					return nil, invalidPath(raw, "a path cannot end with ..")
				}
				if raw[i] == '[' {
					continue
				}
				st, next, err = parseName(raw, i, end)
			} else if i+1 < end && raw[i+1] == '[' {
				i++ // "$.a.['b c']" is "$.a['b c']"
				continue
			} else {
				st, next, err = parseName(raw, i+1, end)
			}
		case '[':
			st, next, err = parseBracket(raw, i, end)
		default:
			err = invalidPath(raw, "unexpected character "+strconv.QuoteRune(rune(raw[i])))
		}
		if err != nil {
			return nil, err
		}
		steps = append(steps, st)
		i = next
	}
	return steps, nil
}

// parseName reads a member name in dot notation, or "*", from raw[i:].
func parseName(raw string, i, end int) (step, int, error) {
	j := i
	for j < end && raw[j] != '.' && raw[j] != '[' {
		j++
	}
	name := raw[i:j]
	switch {
	case name == "":
		return step{}, 0, invalidPath(raw, "empty member name")
	case name == "*":
		return step{kind: stepWildcard}, j, nil
	case strings.HasSuffix(name, "()"):
		return step{}, 0, invalidPath(raw, "JsonPath functions such as "+name+" are not supported by stratus")
	case strings.ContainsAny(name, "*?@(),:'\" "):
		return step{}, 0, invalidPath(raw, "the member name "+strconv.Quote(name)+" needs the bracket notation, ['name']")
	}
	return step{kind: stepKey, key: name}, j, nil
}

// closingBracket finds the "]" that closes the "[" at raw[i], skipping
// quoted strings, regular expressions of filters and nested brackets.
func closingBracket(raw string, i, end int) int {
	depth := 0
	var quote byte
	for j := i; j < end; j++ {
		c := raw[j]
		switch {
		case quote != 0:
			if c == '\\' {
				j++
			} else if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case c == '[':
			depth++
		case c == ']':
			if depth--; depth == 0 {
				return j
			}
		}
	}
	return -1
}

func parseBracket(raw string, i, end int) (step, int, error) {
	closing := closingBracket(raw, i, end)
	if closing < 0 {
		return step{}, 0, invalidPath(raw, "missing ]")
	}
	body := strings.TrimSpace(raw[i+1 : closing])
	next := closing + 1
	switch {
	case body == "":
		return step{}, 0, invalidPath(raw, "empty []")
	case body == "*":
		return step{kind: stepWildcard}, next, nil
	case strings.HasPrefix(body, "?"):
		f, err := parseFilter(raw, body[1:])
		return step{kind: stepFilter, filter: f}, next, err
	case body[0] == '\'' || body[0] == '"':
		keys, err := parseQuotedNames(raw, body)
		if err != nil {
			return step{}, 0, err
		}
		if len(keys) == 1 {
			return step{kind: stepKey, key: keys[0]}, next, nil
		}
		return step{kind: stepKeys, keys: keys}, next, nil
	case strings.Contains(body, ":"):
		st, err := parseSlice(raw, body)
		return st, next, err
	}
	var indexes []int
	for _, part := range strings.Split(body, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil {
			return step{}, 0, invalidPath(raw, "["+body+"] is not an index, a slice, a quoted name, * or a filter")
		}
		indexes = append(indexes, n)
	}
	if len(indexes) == 1 {
		return step{kind: stepIndex, index: indexes[0]}, next, nil
	}
	return step{kind: stepIndexes, indexes: indexes}, next, nil
}

// parseQuotedNames reads 'a' or 'a','b' (or with double quotes).
func parseQuotedNames(raw, body string) ([]string, error) {
	var keys []string
	i := 0
	for {
		for i < len(body) && body[i] == ' ' {
			i++
		}
		if i >= len(body) || (body[i] != '\'' && body[i] != '"') {
			return nil, invalidPath(raw, "a quoted member name is expected in ["+body+"]")
		}
		quote := body[i]
		var name strings.Builder
		for i++; ; i++ {
			if i >= len(body) {
				return nil, invalidPath(raw, "unterminated quoted member name")
			}
			if body[i] == '\\' && i+1 < len(body) {
				i++
			} else if body[i] == quote {
				break
			}
			name.WriteByte(body[i])
		}
		keys = append(keys, name.String())
		for i++; i < len(body) && body[i] == ' '; i++ {
		}
		if i >= len(body) {
			return keys, nil
		}
		if body[i] != ',' {
			return nil, invalidPath(raw, "unexpected text after a quoted member name in ["+body+"]")
		}
		i++
	}
}

func parseSlice(raw, body string) (step, error) {
	parts := strings.Split(body, ":")
	if len(parts) != 2 {
		return step{}, invalidPath(raw, "a slice is [from:to]; a step is not supported")
	}
	st := step{kind: stepSlice}
	for i, dst := range []**int{&st.from, &st.to} {
		text := strings.TrimSpace(parts[i])
		if text == "" {
			continue
		}
		n, err := strconv.Atoi(text)
		if err != nil {
			return step{}, invalidPath(raw, "the slice ["+body+"] needs integer bounds")
		}
		*dst = &n
	}
	return st, nil
}

// reference reports whether the path is a reference path: it has names and
// indexes and nothing else, so it can point at one node only.
func (p path) reference() bool {
	for _, st := range p.steps {
		if st.kind != stepKey && st.kind != stepIndex {
			return false
		}
	}
	return true
}

// definite reports whether the value of the path is one node rather than a
// list of matches: a reference path, or, as in Jayway, one that ends with
// several names, which selects one object with those members.
func (p path) definite() bool {
	n := len(p.steps)
	if n > 0 && p.steps[n-1].kind == stepKeys {
		n--
	}
	return path{steps: p.steps[:n]}.reference()
}

// get reads the value of the path in v. A definite path gives the node it
// points at, and ok is false when it is not there. An indefinite path gives
// the list of the nodes it matches, in document order (the members of an
// object by name), which is empty when it matches none.
func (p path) get(v any) (any, bool) {
	matches := selectSteps(p.steps, v, v)
	if p.definite() {
		if len(matches) == 0 {
			return nil, false
		}
		return matches[0], true
	}
	if matches == nil {
		matches = []any{}
	}
	return matches, true
}

// selectSteps returns the nodes the steps match, starting at cur; root is
// the document a "$" inside a filter reads.
func selectSteps(steps []step, cur, root any) []any {
	nodes := []any{cur}
	for i, st := range steps {
		var next []any
		for _, n := range nodes {
			next = st.apply(next, n, root, i == len(steps)-1)
		}
		if nodes = next; len(nodes) == 0 {
			return nil
		}
	}
	return nodes
}

// apply appends to out what the step selects in the node n.
func (st step) apply(out []any, n, root any, leaf bool) []any {
	obj, isObj := n.(map[string]any)
	arr, isArr := n.([]any)
	switch st.kind {
	case stepKey:
		if v, ok := obj[st.key]; ok {
			out = append(out, v)
		}
	case stepIndex:
		if i, ok := arrayIndex(st.index, len(arr)); ok {
			out = append(out, arr[i])
		}
	case stepWildcard:
		for _, k := range sortedKeys(obj) {
			out = append(out, obj[k])
		}
		out = append(out, arr...)
	case stepKeys:
		if !isObj {
			break
		}
		if leaf {
			// As in Jayway, several names at the end of a path select one
			// object that holds those members.
			picked := map[string]any{}
			for _, k := range st.keys {
				if v, ok := obj[k]; ok {
					picked[k] = v
				}
			}
			return append(out, picked)
		}
		for _, k := range st.keys {
			if v, ok := obj[k]; ok {
				out = append(out, v)
			}
		}
	case stepIndexes:
		for _, idx := range st.indexes {
			if i, ok := arrayIndex(idx, len(arr)); ok {
				out = append(out, arr[i])
			}
		}
	case stepSlice:
		if isArr {
			from, to := sliceBounds(st.from, st.to, len(arr))
			out = append(out, arr[from:to]...)
		}
	case stepFilter:
		switch {
		case isArr:
			for _, el := range arr {
				if st.filter.test(el, root) {
					out = append(out, el)
				}
			}
		case isObj && st.filter.test(n, root):
			out = append(out, n)
		}
	case stepDeep:
		out = appendDescendants(out, n)
	}
	return out
}

func arrayIndex(idx, length int) (int, bool) {
	if idx < 0 {
		idx += length
	}
	return idx, idx >= 0 && idx < length
}

// sliceBounds resolves [from:to] against an array of length n; a negative
// bound counts from the end.
func sliceBounds(from, to *int, n int) (lo, hi int) {
	clamp := func(p *int, def int) int {
		if p == nil {
			return def
		}
		v := *p
		if v < 0 {
			v += n
		}
		return min(max(v, 0), n)
	}
	lo, hi = clamp(from, 0), clamp(to, n)
	if hi < lo {
		hi = lo
	}
	return lo, hi
}

// appendDescendants appends n and every node below it, parents first.
func appendDescendants(out []any, n any) []any {
	out = append(out, n)
	switch v := n.(type) {
	case map[string]any:
		for _, k := range sortedKeys(v) {
			out = appendDescendants(out, v[k])
		}
	case []any:
		for _, el := range v {
			out = appendDescendants(out, el)
		}
	}
	return out
}

// onlyKeys reports whether the path has object keys and nothing else, which
// is all a ResultPath may use.
func (p path) onlyKeys() bool {
	for _, st := range p.steps {
		if st.kind != stepKey {
			return false
		}
	}
	return true
}

// set returns a copy of root with val placed where the path points, creating
// the objects on the way. root itself is never modified.
func (p path) set(root, val any) any { return setAt(root, p.steps, val) }

func setAt(cur any, steps []step, val any) any {
	if len(steps) == 0 {
		return val
	}
	obj, _ := cur.(map[string]any)
	out := make(map[string]any, len(obj)+1)
	maps.Copy(out, obj)
	out[steps[0].key] = setAt(out[steps[0].key], steps[1:], val)
	return out
}

// ref is a path into the state input ("$..."), the context object
// ("$$...") or a workflow variable ("$name...").
type ref struct {
	ctx     bool
	varName string
	p       path
}

func parseRef(raw string) (ref, error) {
	if strings.HasPrefix(raw, "$$") {
		p, err := parsePath(raw[1:])
		return ref{ctx: true, p: path{raw: raw, steps: p.steps}}, err
	}
	if name, rest, ok := variableRef(raw); ok {
		p, err := parsePath("$" + rest)
		return ref{varName: name, p: path{raw: raw, steps: p.steps}}, err
	}
	p, err := parsePath(raw)
	return ref{p: p}, err
}

// parseReferenceRef parses a reference path into the input, the context
// object or a variable: one that can point at a single node only.
func parseReferenceRef(raw string) (ref, error) {
	r, err := parseRef(raw)
	if err != nil {
		return ref{}, err
	}
	if !r.p.reference() {
		return ref{}, errNotReference(raw)
	}
	return r, nil
}

// variableRef splits "$name.rest" into the variable name and the path in
// it, when raw starts with a variable.
func variableRef(raw string) (name, rest string, ok bool) {
	if len(raw) < 2 || raw[0] != '$' || !isNameStart(raw[1]) {
		return "", "", false
	}
	end := 2
	for end < len(raw) && isNameChar(raw[end]) {
		end++
	}
	return raw[1:end], raw[end:], true
}

func isNameStart(c byte) bool { return c == '_' || (c|0x20) >= 'a' && (c|0x20) <= 'z' }

func isNameChar(c byte) bool { return isNameStart(c) || c >= '0' && c <= '9' }

func (r ref) eval(e *env) (any, bool) {
	switch {
	case r.ctx:
		return r.p.get(e.ctx)
	case r.varName != "":
		v, ok := e.vars[r.varName]
		if !ok {
			return nil, false
		}
		return r.p.get(v)
	}
	return r.p.get(e.input)
}

// env is what a path or an intrinsic function reads: the state input, the
// context object and the workflow variables.
type env struct {
	input any
	ctx   map[string]any
	vars  map[string]any
}
