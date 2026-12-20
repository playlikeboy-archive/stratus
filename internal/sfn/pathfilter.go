package sfn

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// filterExpr is the predicate of a JSONPath filter, [?(...)]: it tells
// whether the node cur is selected. root is the document "$" reads.
type filterExpr interface {
	test(cur, root any) bool
}

type filterAnd struct{ l, r filterExpr }
type filterOr struct{ l, r filterExpr }
type filterNot struct{ x filterExpr }

func (f filterAnd) test(cur, root any) bool { return f.l.test(cur, root) && f.r.test(cur, root) }
func (f filterOr) test(cur, root any) bool  { return f.l.test(cur, root) || f.r.test(cur, root) }
func (f filterNot) test(cur, root any) bool { return !f.x.test(cur, root) }

// filterValue is an operand of a filter: a literal, or a path from the
// current node ("@") or from the document ("$").
type filterValue struct {
	lit    any
	re     *regexp.Regexp
	isPath bool
	root   bool
	p      path
}

// value reads the operand; ok is false for a path that points at nothing.
func (v filterValue) value(cur, root any) (any, bool) {
	if !v.isPath {
		return v.lit, true
	}
	if v.root {
		cur = root
	}
	matches := selectSteps(v.p.steps, cur, root)
	if v.p.definite() {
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

// filterExists is a path alone: the node is selected when the path points
// at something.
type filterExists struct{ v filterValue }

func (f filterExists) test(cur, root any) bool {
	if !f.v.isPath {
		b, _ := f.v.lit.(bool)
		return b
	}
	_, ok := f.v.value(cur, root)
	return ok
}

type filterCompare struct {
	op   string
	l, r filterValue
}

// filterOps are the operators of a filter, the longer ones first so that
// "<=" is not read as "<".
var filterOps = []string{"==", "!=", "<=", ">=", "=~", "<", ">", "in", "nin", "subsetof", "anyof", "noneof", "contains", "size", "empty"}

func (f filterCompare) test(cur, root any) bool {
	l, lok := f.l.value(cur, root)
	r, rok := f.r.value(cur, root)
	if f.op == "=~" {
		s, isStr := l.(string)
		return lok && isStr && f.r.re != nil && f.r.re.MatchString(s)
	}
	if !lok || !rok {
		// A missing value equals nothing, and differs from everything.
		return f.op == "!=" && lok != rok
	}
	switch f.op {
	case "==":
		return filterEqual(l, r)
	case "!=":
		return !filterEqual(l, r)
	case "<", "<=", ">", ">=":
		c, ok := filterOrder(l, r)
		return ok && relationOp(f.op, c)
	case "in":
		return filterContains(r, l)
	case "nin":
		return !filterContains(r, l)
	case "contains":
		if s, ok := l.(string); ok {
			sub, isStr := r.(string)
			return isStr && strings.Contains(s, sub)
		}
		return filterContains(l, r)
	case "subsetof", "anyof", "noneof":
		return filterSets(f.op, l, r)
	case "size":
		n, ok := toFloat(r)
		switch v := l.(type) {
		case []any:
			return ok && float64(len(v)) == n
		case string:
			return ok && float64(len([]rune(v))) == n
		}
	case "empty":
		want, _ := r.(bool)
		switch v := l.(type) {
		case []any:
			return (len(v) == 0) == want
		case string:
			return (v == "") == want
		}
	}
	return false
}

func relationOp(op string, c int) bool {
	switch op {
	case "<":
		return c < 0
	case "<=":
		return c <= 0
	case ">":
		return c > 0
	}
	return c >= 0
}

// filterEqual compares two JSON values: numbers by value, the rest by
// their JSON text.
func filterEqual(a, b any) bool {
	x, xok := toFloat(a)
	y, yok := toFloat(b)
	if xok || yok {
		return xok && yok && x == y
	}
	return encodeJSON(a) == encodeJSON(b)
}

// filterOrder orders two numbers or two strings.
func filterOrder(a, b any) (int, bool) {
	if x, ok := toFloat(a); ok {
		y, ok := toFloat(b)
		return cmpFloat(x, y), ok
	}
	x, xok := a.(string)
	y, yok := b.(string)
	return strings.Compare(x, y), xok && yok
}

func filterContains(list, v any) bool {
	arr, _ := list.([]any)
	for _, el := range arr {
		if filterEqual(el, v) {
			return true
		}
	}
	return false
}

func filterSets(op string, l, r any) bool {
	left, lok := l.([]any)
	if _, rok := r.([]any); !lok || !rok {
		return false
	}
	hits := 0
	for _, el := range left {
		if filterContains(r, el) {
			hits++
		}
	}
	switch op {
	case "subsetof":
		return hits == len(left)
	case "anyof":
		return hits > 0
	}
	return hits == 0
}

// parseFilter compiles the text after the "?" of a filter, "(...)".
func parseFilter(raw, text string) (filterExpr, error) {
	p := &filterParser{raw: raw, s: strings.TrimSpace(text)}
	if !strings.HasPrefix(p.s, "(") {
		return nil, invalidPath(raw, "a filter is written [?(...)]")
	}
	x, err := p.or()
	if err != nil {
		return nil, err
	}
	if p.skip(); p.i != len(p.s) {
		return nil, invalidPath(raw, "unexpected text in the filter: "+p.s[p.i:])
	}
	return x, nil
}

type filterParser struct {
	raw, s string
	i      int
}

func (p *filterParser) skip() {
	for p.i < len(p.s) && p.s[p.i] == ' ' {
		p.i++
	}
}

func (p *filterParser) eat(tok string) bool {
	p.skip()
	if strings.HasPrefix(p.s[p.i:], tok) {
		p.i += len(tok)
		return true
	}
	return false
}

func (p *filterParser) or() (filterExpr, error) {
	l, err := p.and()
	for err == nil && p.eat("||") {
		var r filterExpr
		if r, err = p.and(); err == nil {
			l = filterOr{l, r}
		}
	}
	return l, err
}

func (p *filterParser) and() (filterExpr, error) {
	l, err := p.unary()
	for err == nil && p.eat("&&") {
		var r filterExpr
		if r, err = p.unary(); err == nil {
			l = filterAnd{l, r}
		}
	}
	return l, err
}

func (p *filterParser) unary() (filterExpr, error) {
	switch {
	case p.eat("!"):
		x, err := p.unary()
		return filterNot{x}, err
	case p.eat("("):
		x, err := p.or()
		if err != nil {
			return nil, err
		}
		if !p.eat(")") {
			return nil, invalidPath(p.raw, "missing ) in the filter")
		}
		return x, nil
	}
	l, err := p.operand()
	if err != nil {
		return nil, err
	}
	op := p.operator()
	if op == "" {
		return filterExists{l}, nil
	}
	r, err := p.operand()
	if err != nil {
		return nil, err
	}
	if op == "=~" && r.re == nil {
		return nil, invalidPath(p.raw, "=~ needs a regular expression, /.../")
	}
	return filterCompare{op: op, l: l, r: r}, nil
}

func (p *filterParser) operator() string {
	p.skip()
	rest := p.s[p.i:]
	for _, op := range filterOps {
		if !strings.HasPrefix(rest, op) {
			continue
		}
		// A word operator ends at a space or a bracket.
		if isNameStart(op[0]) && len(rest) > len(op) && isNameChar(rest[len(op)]) {
			continue
		}
		p.i += len(op)
		return op
	}
	return ""
}

func (p *filterParser) operand() (filterValue, error) {
	p.skip()
	if p.i >= len(p.s) {
		return filterValue{}, invalidPath(p.raw, "the filter ends where a value is expected")
	}
	switch c := p.s[p.i]; {
	case c == '@' || c == '$':
		return p.pathOperand()
	case c == '\'' || c == '"':
		s, err := p.quoted()
		return filterValue{lit: s}, err
	case c == '/':
		return p.regex()
	case c == '[':
		return p.list()
	}
	start := p.i
	for p.i < len(p.s) && !strings.ContainsRune(" )&|=!<>,]", rune(p.s[p.i])) {
		p.i++
	}
	tok := p.s[start:p.i]
	switch tok {
	case "true":
		return filterValue{lit: true}, nil
	case "false":
		return filterValue{lit: false}, nil
	case "null":
		return filterValue{lit: nil}, nil
	}
	if _, err := strconv.ParseFloat(tok, 64); err != nil {
		return filterValue{}, invalidPath(p.raw, fmt.Sprintf("unexpected %q in the filter", tok))
	}
	v, _ := decodeJSON(tok)
	return filterValue{lit: v}, nil
}

// pathOperand reads "@...", a path from the current node, or "$...", a
// path from the document.
func (p *filterParser) pathOperand() (filterValue, error) {
	start := p.i
	p.i++
	for p.i < len(p.s) {
		c := p.s[p.i]
		if c == '[' {
			closing := closingBracket(p.s, p.i, len(p.s))
			if closing < 0 {
				return filterValue{}, invalidPath(p.raw, "missing ] in the filter")
			}
			p.i = closing + 1
			continue
		}
		if strings.ContainsRune(" )&|=!<>,", rune(c)) {
			break
		}
		p.i++
	}
	text := p.s[start:p.i]
	steps, err := parseSteps(text, 1, len(text))
	if err != nil {
		return filterValue{}, invalidPath(p.raw, "in the filter: "+err.Error())
	}
	return filterValue{isPath: true, root: text[0] == '$', p: path{raw: text, steps: steps}}, nil
}

func (p *filterParser) quoted() (string, error) {
	quote := p.s[p.i]
	var b strings.Builder
	for p.i++; p.i < len(p.s); p.i++ {
		c := p.s[p.i]
		if c == '\\' && p.i+1 < len(p.s) {
			p.i++
			c = p.s[p.i]
		} else if c == quote {
			p.i++
			return b.String(), nil
		}
		b.WriteByte(c)
	}
	return "", invalidPath(p.raw, "unterminated string in the filter")
}

// regex reads /pattern/ with the optional flag i.
func (p *filterParser) regex() (filterValue, error) {
	var b strings.Builder
	for p.i++; p.i < len(p.s); p.i++ {
		c := p.s[p.i]
		if c == '\\' && p.i+1 < len(p.s) && p.s[p.i+1] == '/' {
			p.i++
			b.WriteByte('/')
			continue
		}
		if c != '/' {
			b.WriteByte(c)
			continue
		}
		p.i++
		pattern := b.String()
		if p.i < len(p.s) && p.s[p.i] == 'i' {
			p.i++
			pattern = "(?i)" + pattern
		}
		re, err := regexp.Compile(pattern)
		if err != nil {
			return filterValue{}, invalidPath(p.raw, "the regular expression of the filter is not valid: "+err.Error())
		}
		return filterValue{re: re}, nil
	}
	return filterValue{}, invalidPath(p.raw, "unterminated regular expression in the filter")
}

// list reads a literal list, such as ['a', 'b'] or [1, 2].
func (p *filterParser) list() (filterValue, error) {
	p.i++
	items := []any{}
	for {
		if p.eat("]") {
			return filterValue{lit: items}, nil
		}
		if len(items) > 0 && !p.eat(",") {
			return filterValue{}, invalidPath(p.raw, "a list in the filter needs , between its values")
		}
		v, err := p.operand()
		if err != nil {
			return filterValue{}, err
		}
		if v.isPath || v.re != nil {
			return filterValue{}, invalidPath(p.raw, "a list in the filter holds only literals")
		}
		items = append(items, v.lit)
	}
}
