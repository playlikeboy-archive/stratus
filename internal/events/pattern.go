package events

import (
	"encoding/json"
	"fmt"
	"math"
	"net/netip"
	"slices"
	"strconv"
	"strings"
)

// An event pattern is a JSON object with the structure of the events it
// matches. Every field of the pattern must match; a leaf field is an array of
// conditions of which one must match a value of the event's field (when the
// event's field is an array, one of its values); "$or" lists patterns of
// which one must match.

const (
	patternOr = "$or"
	// maxNumeric bounds the numbers of numeric matching: EventBridge compares
	// them as doubles and matches integers exactly from -2^53 to 2^53
	// (eb-event-patterns-content-based-filtering.html, "Numeric matching").
	maxNumeric      = 1 << 53
	maxPatternDepth = 32
)

type pattern struct {
	fields []patternField
	or     [][]*pattern // each group: one of its patterns must match
}

type patternField struct {
	name   string
	conds  []matcher // a leaf: one of them must match
	nested *pattern  // a nested object
}

type matchKind int

const (
	matchExact matchKind = iota
	matchPrefix
	matchSuffix
	matchEqualsIgnoreCase
	matchWildcard
	matchAnythingBut
	matchNumeric
	matchExists
	matchCIDR
)

type matcher struct {
	kind       matchKind
	value      any    // matchExact: string, float64, bool or nil
	str        string // prefix, suffix, equals-ignore-case, wildcard
	ignoreCase bool   // prefix and suffix with equals-ignore-case
	exists     bool
	ranges     []numericCmp
	not        []matcher // matchAnythingBut: what the value must not match
	cidr       netip.Prefix
}

type numericCmp struct {
	op    string
	value float64
}

func patternError(format string, args ...any) error {
	return errInvalidPattern(fmt.Sprintf(format, args...))
}

// ValidatePattern checks an event pattern as PutRule does; the error is an
// InvalidEventPatternException.
func ValidatePattern(text string) error {
	_, err := compilePattern(text)
	return err
}

// compilePattern reads and checks a pattern.
func compilePattern(text string) (*pattern, error) {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil {
		return nil, patternError("Filter is not valid JSON: %v", err)
	}
	if dec.More() {
		return nil, patternError("Filter is not valid JSON: unexpected data after the pattern")
	}
	object, ok := raw.(map[string]any)
	if !ok {
		return nil, patternError("Filter is not an object")
	}
	return compileObject(object, 0)
}

func compileObject(object map[string]any, depth int) (*pattern, error) {
	if depth > maxPatternDepth {
		return nil, patternError("Filter is nested too deeply")
	}
	if len(object) == 0 {
		return nil, patternError("Empty objects are not allowed")
	}
	p := &pattern{}
	names := make([]string, 0, len(object))
	for name := range object {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		value := object[name]
		if name == patternOr {
			group, err := compileOr(value, depth)
			if err != nil {
				return nil, err
			}
			p.or = append(p.or, group)
			continue
		}
		switch v := value.(type) {
		case []any:
			if len(v) == 0 {
				return nil, patternError("Empty arrays are not allowed")
			}
			conds := make([]matcher, 0, len(v))
			for _, item := range v {
				m, err := compileCondition(name, item)
				if err != nil {
					return nil, err
				}
				conds = append(conds, m)
			}
			p.fields = append(p.fields, patternField{name: name, conds: conds})
		case map[string]any:
			nested, err := compileObject(v, depth+1)
			if err != nil {
				return nil, err
			}
			p.fields = append(p.fields, patternField{name: name, nested: nested})
		default:
			return nil, patternError("%q must be an object or an array", name)
		}
	}
	return p, nil
}

func compileOr(value any, depth int) ([]*pattern, error) {
	list, ok := value.([]any)
	if !ok || len(list) < 2 {
		return nil, patternError("Or relationship must be an array of at least two objects")
	}
	group := make([]*pattern, 0, len(list))
	for _, item := range list {
		sub, ok := item.(map[string]any)
		if !ok {
			return nil, patternError("Or relationship must be an array of objects")
		}
		p, err := compileObject(sub, depth+1)
		if err != nil {
			return nil, err
		}
		group = append(group, p)
	}
	return group, nil
}

// compileCondition reads one item of a leaf's array: a value to match
// exactly, or an object with one operator.
func compileCondition(field string, item any) (matcher, error) {
	switch v := item.(type) {
	case string:
		return matcher{kind: matchExact, value: v}, nil
	case json.Number:
		n, err := v.Float64()
		if err != nil {
			return matcher{}, patternError("Value of %q is not a valid number", field)
		}
		return matcher{kind: matchExact, value: n}, nil
	case bool:
		return matcher{kind: matchExact, value: v}, nil
	case nil:
		return matcher{kind: matchExact, value: nil}, nil
	case map[string]any:
		if len(v) != 1 {
			return matcher{}, patternError("Only one key allowed in match expression")
		}
		for op, arg := range v {
			return compileOperator(field, op, arg)
		}
	}
	return matcher{}, patternError("Match value must be String, number, true, false, or null")
}

func compileOperator(field, op string, arg any) (matcher, error) {
	switch op {
	case "prefix", "suffix":
		kind := matchPrefix
		if op == "suffix" {
			kind = matchSuffix
		}
		return compileAffix(kind, op, arg)
	case "equals-ignore-case":
		s, ok := arg.(string)
		if !ok {
			return matcher{}, patternError("equals-ignore-case match pattern must be a string")
		}
		return matcher{kind: matchEqualsIgnoreCase, str: s}, nil
	case "wildcard":
		s, ok := arg.(string)
		if !ok {
			return matcher{}, patternError("wildcard match pattern must be a string")
		}
		if err := checkWildcard(s); err != nil {
			return matcher{}, err
		}
		return matcher{kind: matchWildcard, str: s}, nil
	case "exists":
		b, ok := arg.(bool)
		if !ok {
			return matcher{}, patternError("exists match pattern must be either true or false.")
		}
		return matcher{kind: matchExists, exists: b}, nil
	case "numeric":
		return compileNumeric(arg)
	case "cidr":
		s, ok := arg.(string)
		if !ok {
			return matcher{}, patternError("prefix match pattern must be a string")
		}
		pfx, err := netip.ParsePrefix(strings.TrimSpace(s))
		if err != nil {
			return matcher{}, patternError("Nonstandard IP address: %s", s)
		}
		return matcher{kind: matchCIDR, cidr: pfx.Masked()}, nil
	case "anything-but":
		return compileAnythingBut(arg)
	}
	return matcher{}, patternError("Unrecognized match type %s", op)
}

// compileAffix reads a prefix or suffix: a string, or an object with
// equals-ignore-case.
func compileAffix(kind matchKind, op string, arg any) (matcher, error) {
	switch v := arg.(type) {
	case string:
		return matcher{kind: kind, str: v}, nil
	case map[string]any:
		inner, ok := v["equals-ignore-case"].(string)
		if len(v) != 1 || !ok {
			return matcher{}, patternError("Unsupported %s pattern: only equals-ignore-case is allowed in it", op)
		}
		return matcher{kind: kind, str: inner, ignoreCase: true}, nil
	}
	return matcher{}, patternError("%s match pattern must be a string", op)
}

func compileNumeric(arg any) (matcher, error) {
	list, ok := arg.([]any)
	if !ok || (len(list) != 2 && len(list) != 4) {
		return matcher{}, patternError("Value of numeric must be an array.")
	}
	m := matcher{kind: matchNumeric}
	for i := 0; i < len(list); i += 2 {
		op, ok := list[i].(string)
		if !ok {
			return matcher{}, patternError("Invalid member in numeric match: %v", list[i])
		}
		switch op {
		case "=", "<", "<=", ">", ">=":
		default:
			return matcher{}, patternError("Unrecognized numeric range operator: %s", op)
		}
		num, ok := list[i+1].(json.Number)
		if !ok {
			return matcher{}, patternError("Value of %s must be numeric", op)
		}
		f, ok := exactNumber(num)
		if !ok {
			return matcher{}, patternError("Value of number must be between -9007199254740992 and 9007199254740992 inclusive and exactly representable as a double: %s", num)
		}
		m.ranges = append(m.ranges, numericCmp{op: op, value: f})
	}
	if len(m.ranges) == 2 {
		lower, upper := m.ranges[0], m.ranges[1]
		if isUpper(lower.op) {
			lower, upper = upper, lower
		}
		if lower.op == "=" || upper.op == "=" || !isLower(lower.op) || !isUpper(upper.op) {
			return matcher{}, patternError("Bad numeric range: a range is one lower bound (> or >=) and one upper bound (< or <=)")
		}
		if lower.value >= upper.value {
			return matcher{}, patternError("Bad numeric range: the lower bound must be below the upper bound")
		}
	}
	return m, nil
}

func isLower(op string) bool { return op == ">" || op == ">=" }
func isUpper(op string) bool { return op == "<" || op == "<=" }

// compileAnythingBut reads anything-but: a value, an array of values of one
// type, or an object with prefix, suffix, equals-ignore-case or wildcard.
func compileAnythingBut(arg any) (matcher, error) {
	m := matcher{kind: matchAnythingBut}
	switch v := arg.(type) {
	case string, json.Number:
		inner, err := compileCondition("anything-but", v)
		if err != nil {
			return matcher{}, err
		}
		m.not = []matcher{inner}
	case []any:
		if len(v) == 0 {
			return matcher{}, patternError("Empty arrays are not allowed")
		}
		var strs, nums bool
		for _, item := range v {
			switch item.(type) {
			case string:
				strs = true
			case json.Number:
				nums = true
			default:
				return matcher{}, patternError("Inside anything but list, start|null|boolean is not supported.")
			}
			inner, err := compileCondition("anything-but", item)
			if err != nil {
				return matcher{}, err
			}
			m.not = append(m.not, inner)
		}
		if strs && nums {
			return matcher{}, patternError("Inside anything but list, mixed types of strings and numbers are not supported.")
		}
	case map[string]any:
		if len(v) != 1 {
			return matcher{}, patternError("Only one key allowed in match expression")
		}
		for op, inner := range v {
			switch op {
			case "prefix", "suffix", "equals-ignore-case", "wildcard":
			default:
				return matcher{}, patternError("Unsupported anything-but pattern: %s", op)
			}
			items, isList := inner.([]any)
			if !isList {
				items = []any{inner}
			}
			if len(items) == 0 {
				return matcher{}, patternError("Empty arrays are not allowed")
			}
			for _, item := range items {
				s, ok := item.(string)
				if !ok {
					return matcher{}, patternError("Inside anything-but/%s list, only strings are allowed", op)
				}
				if s == "" && (op == "prefix" || op == "suffix") {
					return matcher{}, patternError("Null %s not allowed", op)
				}
				not, err := compileOperator("anything-but", op, s)
				if err != nil {
					return matcher{}, err
				}
				m.not = append(m.not, not)
			}
		}
	default:
		return matcher{}, patternError("Value of anything-but must be an array or single string/number value.")
	}
	return m, nil
}

// checkWildcard refuses consecutive wildcards and escapes other than \* and \\.
func checkWildcard(s string) error {
	prevStar := false
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '*':
			if prevStar {
				return patternError("Consecutive wildcard characters at pos %d", i)
			}
			prevStar = true
			continue
		case '\\':
			if i+1 >= len(s) || (s[i+1] != '*' && s[i+1] != '\\') {
				return patternError("Invalid escape character at pos %d", i)
			}
			i++
		}
		prevStar = false
	}
	return nil
}

// matches reports whether the decoded event (numbers as json.Number) matches.
func (p *pattern) matches(event any) bool {
	obj, ok := event.(map[string]any)
	return ok && p.matchObject(obj)
}

func (p *pattern) matchObject(obj map[string]any) bool {
	for _, f := range p.fields {
		raw, present := obj[f.name]
		if f.nested != nil {
			if !present || !f.nested.matchNested(raw) {
				return false
			}
			continue
		}
		if !matchLeaf(f.conds, present, raw) {
			return false
		}
	}
	for _, group := range p.or {
		if !slices.ContainsFunc(group, func(sub *pattern) bool { return sub.matchObject(obj) }) {
			return false
		}
	}
	return true
}

// matchNested matches a nested pattern against an object, or against any
// object of an array.
func (p *pattern) matchNested(value any) bool {
	switch v := value.(type) {
	case map[string]any:
		return p.matchObject(v)
	case []any:
		for _, item := range v {
			if p.matchNested(item) {
				return true
			}
		}
	}
	return false
}

// leafValues flattens a field's value: an array gives its elements; objects
// are not leaf values.
func leafValues(value any, out []any) []any {
	switch v := value.(type) {
	case []any:
		for _, item := range v {
			out = leafValues(item, out)
		}
	case map[string]any:
	default:
		out = append(out, v)
	}
	return out
}

func matchLeaf(conds []matcher, present bool, raw any) bool {
	var values []any
	if present {
		values = leafValues(raw, nil)
	}
	for _, c := range conds {
		if c.kind == matchExists {
			if c.exists == (len(values) > 0) {
				return true
			}
			continue
		}
		for _, v := range values {
			if c.matchValue(v) {
				return true
			}
		}
	}
	return false
}

// matchValue matches one leaf value of the event.
func (m matcher) matchValue(v any) bool {
	switch m.kind {
	case matchExact:
		return exactEqual(m.value, v)
	case matchPrefix:
		s, ok := v.(string)
		if !ok {
			return false
		}
		if m.ignoreCase {
			return len(s) >= len(m.str) && strings.EqualFold(s[:len(m.str)], m.str)
		}
		return strings.HasPrefix(s, m.str)
	case matchSuffix:
		s, ok := v.(string)
		if !ok {
			return false
		}
		if m.ignoreCase {
			return len(s) >= len(m.str) && strings.EqualFold(s[len(s)-len(m.str):], m.str)
		}
		return strings.HasSuffix(s, m.str)
	case matchEqualsIgnoreCase:
		s, ok := v.(string)
		return ok && strings.EqualFold(s, m.str)
	case matchWildcard:
		s, ok := v.(string)
		return ok && wildcardMatch(m.str, s)
	case matchNumeric:
		// A number EventBridge cannot hold exactly is not a number to it.
		n, ok := exactNumberOf(v)
		if !ok {
			return false
		}
		for _, r := range m.ranges {
			if !r.holds(n) {
				return false
			}
		}
		return true
	case matchCIDR:
		s, ok := v.(string)
		if !ok {
			return false
		}
		addr, err := netip.ParseAddr(s)
		return err == nil && m.cidr.Contains(addr.Unmap())
	case matchAnythingBut:
		for _, not := range m.not {
			if not.matchValue(v) {
				return false
			}
		}
		return true
	}
	return false
}

func (r numericCmp) holds(n float64) bool {
	switch r.op {
	case "=":
		return n == r.value
	case "<":
		return n < r.value
	case "<=":
		return n <= r.value
	case ">":
		return n > r.value
	default:
		return n >= r.value
	}
}

// exactNumber reads a number of numeric matching: one within ±2^53 that a
// double holds, an integer written out exactly.
func exactNumber(num json.Number) (float64, bool) {
	f, err := num.Float64()
	if err != nil || math.IsInf(f, 0) || math.IsNaN(f) || math.Abs(f) > maxNumeric {
		return 0, false
	}
	if i, err := strconv.ParseInt(string(num), 10, 64); err == nil && int64(f) != i {
		return 0, false
	}
	return f, true
}

func exactNumberOf(v any) (float64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	return exactNumber(n)
}

func numberOf(v any) (float64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	f, err := n.Float64()
	return f, err == nil
}

func exactEqual(want, v any) bool {
	switch w := want.(type) {
	case string:
		s, ok := v.(string)
		return ok && s == w
	case float64:
		n, ok := numberOf(v)
		return ok && n == w
	case bool:
		b, ok := v.(bool)
		return ok && b == w
	case nil:
		return v == nil
	}
	return false
}

// wildcardMatch matches s against a wildcard pattern, in which * matches any
// run of characters and \* and \\ stand for * and \.
func wildcardMatch(pattern, s string) bool {
	// tokens: literal runs, with "" standing for a star between them.
	var parts []string // literal segments split at unescaped stars
	var cur strings.Builder
	for i := 0; i < len(pattern); i++ {
		switch c := pattern[i]; {
		case c == '\\' && i+1 < len(pattern):
			i++
			cur.WriteByte(pattern[i])
		case c == '*':
			parts = append(parts, cur.String())
			cur.Reset()
		default:
			cur.WriteByte(c)
		}
	}
	parts = append(parts, cur.String())
	if len(parts) == 1 {
		return s == parts[0]
	}
	if !strings.HasPrefix(s, parts[0]) {
		return false
	}
	s = s[len(parts[0]):]
	last := parts[len(parts)-1]
	for _, mid := range parts[1 : len(parts)-1] {
		i := strings.Index(s, mid)
		if i < 0 {
			return false
		}
		s = s[i+len(mid):]
	}
	return strings.HasSuffix(s, last)
}
