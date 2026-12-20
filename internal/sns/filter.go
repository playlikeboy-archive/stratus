package sns

import (
	"encoding/json"
	"fmt"
	"math"
	"net/netip"
	"slices"
	"strconv"
	"strings"
)

// A filter policy decides which messages a subscription receives. Every key
// of a policy must match; the conditions of a key are alternatives; "$or"
// lists policies of which one must match. With the scope MessageAttributes
// a key names a message attribute; with MessageBody the message is a JSON
// object and keys may nest.

const (
	maxFilterCombinations = 150
	maxWildcardComplexity = 100
	maxWildcardsInPattern = 3
	maxNumericMagnitude   = 1e9
	filterOr              = "$or"
)

type filterPolicy struct {
	fields []filterField
	or     [][]*filterPolicy // each group: one of its policies must match
}

type filterField struct {
	name   string
	conds  []condition   // a leaf: one of them must match
	nested *filterPolicy // a nested object (MessageBody scope only)
}

type condKind int

const (
	condString condKind = iota
	condNumber
	condNull
	condBool
	condAnythingBut
	condPrefix
	condSuffix
	condEqualsIgnoreCase
	condNumeric
	condExists
	condCIDR
	condWildcard
)

type condition struct {
	kind   condKind
	str    string
	num    float64
	flag   bool         // condBool: the value; condExists: whether it must exist
	ranges []numericOp  // condNumeric
	but    []condition  // condAnythingBut: what the value must not match
	prefix netip.Prefix // condCIDR
}

type numericOp struct {
	op    string
	value float64
}

// filterValue is one value of a message attribute or body property.
type filterValue struct {
	kind condKind // condString, condNumber, condBool or condNull
	str  string
	num  float64
	flag bool
}

func filterError(format string, args ...any) error {
	return errInvalidParameter("FilterPolicy: " + fmt.Sprintf(format, args...))
}

// parseFilterPolicy reads and checks a policy; body is the MessageBody scope.
func parseFilterPolicy(text string, body bool) (*filterPolicy, error) {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil || dec.More() {
		return nil, filterError("failed to parse JSON")
	}
	object, ok := raw.(map[string]any)
	if !ok {
		return nil, filterError("Filter policy must be a JSON object")
	}
	p, err := parsePolicyObject(object, body, 0)
	if err != nil {
		return nil, err
	}
	if n := p.combinations(); n > maxFilterCombinations {
		return nil, filterError("Filter policy is too complex: %d combinations, at most %d", n, maxFilterCombinations)
	}
	if n := p.wildcardComplexity(); n > maxWildcardComplexity {
		return nil, filterError("Rule is too complex - try using fewer wildcard characters or fewer repeating character sequences after a wildcard character: complexity %d, at most %d", n, maxWildcardComplexity)
	}
	return p, nil
}

func parsePolicyObject(object map[string]any, body bool, depth int) (*filterPolicy, error) {
	if depth > 16 {
		return nil, filterError("Filter policy is nested too deeply")
	}
	p := &filterPolicy{}
	names := make([]string, 0, len(object))
	for name := range object {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		value := object[name]
		if name == filterOr {
			list, ok := value.([]any)
			if !ok || len(list) < 2 {
				return nil, filterError("$or must be an array of at least two filter policies")
			}
			var group []*filterPolicy
			for _, item := range list {
				sub, ok := item.(map[string]any)
				if !ok || len(sub) == 0 {
					return nil, filterError("$or must be an array of filter policies")
				}
				parsed, err := parsePolicyObject(sub, body, depth+1)
				if err != nil {
					return nil, err
				}
				group = append(group, parsed)
			}
			p.or = append(p.or, group)
			continue
		}
		switch v := value.(type) {
		case []any:
			if len(v) == 0 {
				return nil, filterError("Empty arrays are not allowed (key %q)", name)
			}
			conds := make([]condition, 0, len(v))
			for _, item := range v {
				c, err := parseCondition(name, item)
				if err != nil {
					return nil, err
				}
				conds = append(conds, c)
			}
			p.fields = append(p.fields, filterField{name: name, conds: conds})
		case map[string]any:
			if !body {
				return nil, filterError("Filter policy scope MessageAttributes does not support nested filter policy (key %q)", name)
			}
			if len(v) == 0 {
				return nil, filterError("Empty objects are not allowed (key %q)", name)
			}
			nested, err := parsePolicyObject(v, body, depth+1)
			if err != nil {
				return nil, err
			}
			p.fields = append(p.fields, filterField{name: name, nested: nested})
		default:
			return nil, filterError("%q must be an object or an array", name)
		}
	}
	return p, nil
}

// parseCondition reads one item of a key's array: a value to match exactly,
// or an object with one operator.
func parseCondition(key string, item any) (condition, error) {
	switch v := item.(type) {
	case string:
		return condition{kind: condString, str: v}, nil
	case json.Number:
		n, err := policyNumber(key, v)
		return condition{kind: condNumber, num: n}, err
	case bool:
		return condition{kind: condBool, flag: v}, nil
	case nil:
		return condition{kind: condNull}, nil
	case map[string]any:
		if len(v) != 1 {
			return condition{}, filterError("Unrecognized match type in the condition of %q: an operator object has exactly one key", key)
		}
		for op, arg := range v {
			return parseOperator(key, op, arg)
		}
	}
	return condition{}, filterError("Match value of %q must be a string, a number, true, false, null or an operator object", key)
}

func policyNumber(key string, v json.Number) (float64, error) {
	n, err := v.Float64()
	if err != nil || math.Abs(n) > maxNumericMagnitude {
		return 0, filterError("Value of %q must be a number between -1000000000 and 1000000000", key)
	}
	return n, nil
}

func parseOperator(key, op string, arg any) (condition, error) {
	switch op {
	case "prefix", "suffix", "equals-ignore-case":
		s, ok := arg.(string)
		if !ok {
			return condition{}, filterError("%s match pattern must be a string (key %q)", op, key)
		}
		kind := map[string]condKind{"prefix": condPrefix, "suffix": condSuffix, "equals-ignore-case": condEqualsIgnoreCase}[op]
		return condition{kind: kind, str: s}, nil
	case "wildcard":
		s, ok := arg.(string)
		if !ok {
			return condition{}, filterError("wildcard match pattern must be a string (key %q)", key)
		}
		if err := checkWildcard(key, s); err != nil {
			return condition{}, err
		}
		return condition{kind: condWildcard, str: s}, nil
	case "exists":
		b, ok := arg.(bool)
		if !ok {
			return condition{}, filterError("exists match pattern must be either true or false (key %q)", key)
		}
		return condition{kind: condExists, flag: b}, nil
	case "numeric":
		return parseNumeric(key, arg)
	case "anything-but":
		return parseAnythingBut(key, arg)
	case "cidr":
		s, ok := arg.(string)
		prefix, err := netip.ParsePrefix(s)
		if !ok || err != nil {
			return condition{}, filterError("Malformed CIDR, one '/' required (key %q)", key)
		}
		return condition{kind: condCIDR, prefix: prefix.Masked()}, nil
	}
	return condition{}, filterError("Unrecognized match type %s (key %q)", op, key)
}

func parseNumeric(key string, arg any) (condition, error) {
	list, ok := arg.([]any)
	if !ok || (len(list) != 2 && len(list) != 4) {
		return condition{}, filterError("Value of numeric must be an array of an operator and a number, or two of them (key %q)", key)
	}
	c := condition{kind: condNumeric}
	for i := 0; i < len(list); i += 2 {
		op, ok := list[i].(string)
		num, isNum := list[i+1].(json.Number)
		if !ok || !isNum {
			return condition{}, filterError("Value of numeric must alternate operators and numbers (key %q)", key)
		}
		if !slices.Contains([]string{"=", "<", "<=", ">", ">="}, op) {
			return condition{}, filterError("Unrecognized numeric range operator: %s (key %q)", op, key)
		}
		n, err := policyNumber(key, num)
		if err != nil {
			return condition{}, err
		}
		c.ranges = append(c.ranges, numericOp{op: op, value: n})
	}
	if len(c.ranges) == 2 {
		lower, upper := c.ranges[0], c.ranges[1]
		if (lower.op != ">" && lower.op != ">=") || (upper.op != "<" && upper.op != "<=") {
			return condition{}, filterError("Too many elements in numeric expression: a range is a lower bound (> or >=) then an upper bound (< or <=) (key %q)", key)
		}
		if lower.value >= upper.value {
			return condition{}, filterError("Bottom must be less than top (key %q)", key)
		}
	}
	return c, nil
}

func parseAnythingBut(key string, arg any) (condition, error) {
	c := condition{kind: condAnythingBut}
	switch v := arg.(type) {
	case string, json.Number:
		inner, err := parseCondition(key, v)
		if err != nil {
			return condition{}, err
		}
		c.but = []condition{inner}
	case []any:
		if len(v) == 0 {
			return condition{}, filterError("Empty arrays are not allowed in anything-but (key %q)", key)
		}
		for _, item := range v {
			switch item.(type) {
			case string, json.Number:
			default:
				return condition{}, filterError("anything-but list must contain only strings or only numbers (key %q)", key)
			}
			inner, err := parseCondition(key, item)
			if err != nil {
				return condition{}, err
			}
			c.but = append(c.but, inner)
		}
	case map[string]any:
		if len(v) != 1 {
			return condition{}, filterError("anything-but takes one operator (key %q)", key)
		}
		for op, inner := range v {
			if op != "prefix" && op != "suffix" && op != "equals-ignore-case" && op != "wildcard" {
				return condition{}, filterError("Unsupported anything-but pattern: %s (key %q)", op, key)
			}
			parsed, err := parseOperator(key, op, inner)
			if err != nil {
				return condition{}, err
			}
			c.but = []condition{parsed}
		}
	default:
		return condition{}, filterError("anything-but takes a string, a number, a list of them or a prefix, suffix, equals-ignore-case or wildcard (key %q)", key)
	}
	return c, nil
}

// combinations counts the value combinations SNS limits a policy to.
func (p *filterPolicy) combinations() int {
	total := 1
	for _, f := range p.fields {
		n := len(f.conds)
		if f.nested != nil {
			n = f.nested.combinations()
		}
		total = saturatingMul(total, n)
	}
	for _, group := range p.or {
		sum := 0
		for _, sub := range group {
			sum += sub.combinations()
		}
		total = saturatingMul(total, sum)
	}
	return total
}

// checkWildcard refuses consecutive wildcards, escapes other than \* and \\,
// and more than three wildcards in one pattern.
func checkWildcard(key, pattern string) error {
	stars, prevStar := 0, false
	for i := 0; i < len(pattern); i++ {
		switch pattern[i] {
		case '*':
			if prevStar {
				return filterError("Consecutive wildcard characters at pos %d (key %q)", i, key)
			}
			prevStar = true
			stars++
			continue
		case '\\':
			if i+1 >= len(pattern) || (pattern[i+1] != '*' && pattern[i+1] != '\\') {
				return filterError("Invalid escape character at pos %d (key %q)", i, key)
			}
			i++
		}
		prevStar = false
	}
	if stars > maxWildcardsInPattern {
		return filterError("A wildcard pattern may have at most %d wildcard characters (key %q)", maxWildcardsInPattern, key)
	}
	return nil
}

// wildcardCount counts the unescaped wildcards of a checked pattern.
func wildcardCount(pattern string) int {
	n := 0
	for i := 0; i < len(pattern); i++ {
		switch pattern[i] {
		case '\\':
			i++
		case '*':
			n++
		}
	}
	return n
}

// wildcardPoints is what a pattern adds to the complexity of its key: one
// wildcard is 1 point, several 3 points each; anything-but is 1 point, or
// the points of its wildcard if more.
func (c condition) wildcardPoints() (int, bool) {
	switch c.kind {
	case condWildcard:
		n := wildcardCount(c.str)
		if n > 1 {
			return 3 * n, true
		}
		return n, true
	case condAnythingBut:
		points, wild := 1, false
		for _, inner := range c.but {
			if p, ok := inner.wildcardPoints(); ok {
				wild = true
				points = max(points, p)
			}
		}
		return points, wild
	}
	return 0, false
}

// wildcardComplexity adds up, over the keys with a wildcard pattern, the sum
// of the points of their patterns times the number of their patterns.
func (p *filterPolicy) wildcardComplexity() int {
	total := 0
	for _, f := range p.fields {
		if f.nested != nil {
			total += f.nested.wildcardComplexity()
			continue
		}
		points, wild := 0, false
		for _, c := range f.conds {
			n, ok := c.wildcardPoints()
			points += n
			wild = wild || ok
		}
		if wild {
			total += points * len(f.conds)
		}
	}
	for _, group := range p.or {
		for _, sub := range group {
			total += sub.wildcardComplexity()
		}
	}
	return total
}

func saturatingMul(a, b int) int {
	if a > 1<<20 || b > 1<<20 {
		return 1 << 30
	}
	return a * b
}

// matchAttributes tells whether a message with these attributes passes a
// policy of the MessageAttributes scope.
func (p *filterPolicy) matchAttributes(attrs map[string]MessageAttribute) bool {
	return p.matchAttrs(attrs, len(attrs) > 0)
}

// matchAttrs matches attrs; nonEmpty tells whether the message has an attribute
// at all, without which "exists": false matches nothing.
func (p *filterPolicy) matchAttrs(attrs map[string]MessageAttribute, nonEmpty bool) bool {
	for _, f := range p.fields {
		a, ok := attrs[f.name]
		var values []filterValue
		if ok {
			values = attributeValues(a)
		}
		if !matchField(f.conds, ok, nonEmpty, values) {
			return false
		}
	}
	for _, group := range p.or {
		if !slices.ContainsFunc(group, func(sub *filterPolicy) bool { return sub.matchAttrs(attrs, nonEmpty) }) {
			return false
		}
	}
	return true
}

// attributeValues are the values an attribute is matched by: a String is a
// string, a Number a number, a String.Array each of its items; a Binary
// attribute has none, so only "exists" matches it.
func attributeValues(a MessageAttribute) []filterValue {
	kind, _, _ := strings.Cut(a.DataType, ".")
	value := ""
	if a.StringValue != nil {
		value = *a.StringValue
	}
	switch {
	case a.DataType == "String.Array":
		dec := json.NewDecoder(strings.NewReader(value))
		dec.UseNumber()
		var items []any
		if dec.Decode(&items) != nil {
			return nil
		}
		var out []filterValue
		for _, item := range items {
			if v, ok := jsonScalar(item); ok {
				out = append(out, v)
			}
		}
		return out
	case kind == "Number":
		n, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return nil
		}
		return []filterValue{{kind: condNumber, num: n}}
	case kind == "String":
		return []filterValue{{kind: condString, str: value}}
	}
	return nil
}

func jsonScalar(v any) (filterValue, bool) {
	switch x := v.(type) {
	case string:
		return filterValue{kind: condString, str: x}, true
	case json.Number:
		n, err := x.Float64()
		return filterValue{kind: condNumber, num: n}, err == nil
	case bool:
		return filterValue{kind: condBool, flag: x}, true
	case nil:
		return filterValue{kind: condNull}, true
	}
	return filterValue{}, false
}

// matchBody tells whether a message passes a policy of the MessageBody
// scope; a body that is not a JSON object passes no policy with a key. A
// body without any property matches no "exists": false, as a message without
// attributes does not in the MessageAttributes scope.
func (p *filterPolicy) matchBody(message string) bool {
	dec := json.NewDecoder(strings.NewReader(message))
	dec.UseNumber()
	var object map[string]any
	if err := dec.Decode(&object); err != nil {
		object = nil
	}
	return p.matchObject(object, len(object) > 0)
}

func (p *filterPolicy) matchObject(object map[string]any, nonEmpty bool) bool {
	for _, f := range p.fields {
		value, ok := object[f.name]
		if f.nested != nil {
			if !matchNested(f.nested, value, nonEmpty) {
				return false
			}
			continue
		}
		var values []filterValue
		if ok {
			if list, isList := value.([]any); isList {
				for _, item := range list {
					if v, ok := jsonScalar(item); ok {
						values = append(values, v)
					}
				}
			} else if v, ok := jsonScalar(value); ok {
				values = []filterValue{v}
			}
		}
		if !matchField(f.conds, ok, nonEmpty, values) {
			return false
		}
	}
	for _, group := range p.or {
		if !slices.ContainsFunc(group, func(sub *filterPolicy) bool { return sub.matchObject(object, nonEmpty) }) {
			return false
		}
	}
	return true
}

// matchNested matches a nested policy against an object, or against any
// object of an array.
func matchNested(p *filterPolicy, value any, nonEmpty bool) bool {
	switch v := value.(type) {
	case map[string]any:
		return p.matchObject(v, nonEmpty)
	case []any:
		return slices.ContainsFunc(v, func(item any) bool {
			object, ok := item.(map[string]any)
			return ok && p.matchObject(object, nonEmpty)
		})
	}
	return p.matchObject(nil, nonEmpty)
}

// matchField tells whether a key passes: one of its conditions matches the
// key's presence or one of its values. nonEmpty tells whether the message has an
// attribute (or body property) at all: "exists": false needs one.
func matchField(conds []condition, present, nonEmpty bool, values []filterValue) bool {
	for _, c := range conds {
		if c.kind == condExists {
			if c.flag == present && (present || nonEmpty) {
				return true
			}
			continue
		}
		for _, v := range values {
			if c.matches(v) {
				return true
			}
		}
	}
	return false
}

func (c condition) matches(v filterValue) bool {
	switch c.kind {
	case condString:
		return v.kind == condString && v.str == c.str
	case condNumber:
		return v.kind == condNumber && v.num == c.num
	case condBool:
		return v.kind == condBool && v.flag == c.flag
	case condNull:
		return v.kind == condNull
	case condPrefix:
		return v.kind == condString && strings.HasPrefix(v.str, c.str)
	case condSuffix:
		return v.kind == condString && strings.HasSuffix(v.str, c.str)
	case condWildcard:
		return v.kind == condString && wildcardMatch(c.str, v.str)
	case condEqualsIgnoreCase:
		return v.kind == condString && strings.EqualFold(v.str, c.str)
	case condNumeric:
		return v.kind == condNumber && c.inRange(v.num)
	case condCIDR:
		addr, err := netip.ParseAddr(v.str)
		return v.kind == condString && err == nil && c.prefix.Contains(addr)
	case condAnythingBut:
		if v.kind != condString && v.kind != condNumber {
			return false
		}
		return !slices.ContainsFunc(c.but, func(inner condition) bool { return inner.matches(v) })
	}
	return false
}

func (c condition) inRange(n float64) bool {
	for _, r := range c.ranges {
		ok := false
		switch r.op {
		case "=":
			ok = n == r.value
		case "<":
			ok = n < r.value
		case "<=":
			ok = n <= r.value
		case ">":
			ok = n > r.value
		case ">=":
			ok = n >= r.value
		}
		if !ok {
			return false
		}
	}
	return true
}

// wildcardMatch matches s against a wildcard pattern, in which * matches any
// run of characters and \* and \\ stand for * and \.
func wildcardMatch(pattern, s string) bool {
	var parts []string // the literal runs between the wildcards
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
	first, last := parts[0], parts[len(parts)-1]
	if len(s) < len(first)+len(last) || !strings.HasPrefix(s, first) || !strings.HasSuffix(s, last) {
		return false
	}
	s = s[len(first) : len(s)-len(last)]
	for _, mid := range parts[1 : len(parts)-1] {
		i := strings.Index(s, mid)
		if i < 0 {
			return false
		}
		s = s[i+len(mid):]
	}
	return true
}
