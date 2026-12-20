package iampolicy

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// A template is a string of a policy that may hold wildcards ("*" and "?")
// and policy variables ("${aws:username}", "${aws:PrincipalTag/team,
// 'default'}", and the escapes "${*}", "${?}" and "${$}"). It is compiled
// once; a template without variables is matched without allocating.

type elemKind uint8

const (
	litElem     elemKind = iota
	oneElem              // ?
	starElem             // *
	segStarElem          // * inside one of an ARN's first five segments: does not match ':'
	varElem
)

type elem struct {
	kind   elemKind
	r      rune   // litElem
	key    string // varElem: the context key, lowercased
	def    string // varElem: the default value
	hasDef bool
}

type template struct {
	raw     string
	elems   []elem
	hasVars bool
	arn     bool
	segStar bool   // elems hold a segStarElem
	literal string // without variables: the text, escapes resolved
}

// compileTemplate compiles s. Without wildcards "*" and "?" are literal
// characters; without variables (a policy older than 2012-10-17) "${...}" is
// literal text.
func compileTemplate(s string, wildcards, variables bool) template {
	t := template{raw: s}
	for i := 0; i < len(s); {
		if variables && strings.HasPrefix(s[i:], "${") {
			if end := strings.IndexByte(s[i+2:], '}'); end >= 0 {
				if e, ok := parseVariable(s[i+2 : i+2+end]); ok {
					t.elems = append(t.elems, e...)
					if len(e) == 1 && e[0].kind == varElem {
						t.hasVars = true
					}
					i += end + 3
					continue
				}
			}
		}
		r, n := utf8.DecodeRuneInString(s[i:])
		switch {
		case wildcards && r == '*':
			t.elems = append(t.elems, elem{kind: starElem})
		case wildcards && r == '?':
			t.elems = append(t.elems, elem{kind: oneElem})
		default:
			t.elems = append(t.elems, elem{kind: litElem, r: r})
		}
		i += n
	}
	if !t.hasVars {
		t.literal = elemsText(t.elems)
	}
	return t
}

// compileARNTemplate compiles a Resource or an ARN condition value.
func compileARNTemplate(s string, variables bool) template {
	t := compileTemplate(s, true, variables)
	t.arn = true
	if !t.hasVars {
		t.segStar = markARN(t.elems)
	}
	return t
}

// parseVariable reads the inside of "${...}": an escape or a context key
// with an optional default value in single quotes.
func parseVariable(inner string) ([]elem, bool) {
	switch strings.TrimSpace(inner) {
	case "*", "?", "$":
		return []elem{{kind: litElem, r: rune(strings.TrimSpace(inner)[0])}}, true
	}
	e := elem{kind: varElem}
	key := inner
	if comma := strings.IndexByte(inner, ','); comma >= 0 {
		key = inner[:comma]
		def := strings.TrimSpace(inner[comma+1:])
		if len(def) < 2 || def[0] != '\'' || def[len(def)-1] != '\'' {
			return nil, false
		}
		e.def, e.hasDef = def[1:len(def)-1], true
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return nil, false
	}
	e.key = strings.ToLower(key)
	return []elem{e}, true
}

// markARN turns the stars of an ARN pattern that are inside one of the
// first five segments, and not at a segment's end, into stars that stay in
// their segment. AWS checks the segments separately, but a star ending a
// segment "can expand to match beyond the colon boundaries" (IAM User Guide,
// Resource element). It reports whether it marked any.
func markARN(elems []elem) bool {
	colons, marked := 0, false
	for i := range elems {
		switch {
		case elems[i].kind == litElem && elems[i].r == ':':
			colons++
		case elems[i].kind == starElem && colons < 5:
			if i+1 < len(elems) && !(elems[i+1].kind == litElem && elems[i+1].r == ':') && elems[i+1].kind != starElem {
				elems[i].kind = segStarElem
				marked = true
			}
		}
	}
	return marked
}

// resolve substitutes the variables of t. It fails when a variable has no
// value (or several: a multivalued key can't be a variable) and no default.
func (t *template) resolve(ec *evalContext) ([]elem, bool, bool) {
	if !t.hasVars {
		return t.elems, t.segStar, true
	}
	out := make([]elem, 0, len(t.elems)+16)
	for _, e := range t.elems {
		if e.kind != varElem {
			out = append(out, e)
			continue
		}
		var value string
		if vals, ok := ec.lookup(e.key); ok && len(vals) == 1 {
			value = vals[0]
		} else if e.hasDef {
			value = e.def
		} else {
			return nil, false, false
		}
		for _, r := range value {
			out = append(out, elem{kind: litElem, r: r})
		}
	}
	segStar := false
	if t.arn {
		segStar = markARN(out)
	}
	return out, segStar, true
}

// text returns t with its variables substituted, for the Equals operators.
func (t *template) text(ec *evalContext) (string, bool) {
	if !t.hasVars {
		return t.literal, true
	}
	elems, _, ok := t.resolve(ec)
	if !ok {
		return "", false
	}
	return elemsText(elems), true
}

func elemsText(elems []elem) string {
	var b strings.Builder
	for _, e := range elems {
		switch e.kind {
		case litElem:
			b.WriteRune(e.r)
		case oneElem:
			b.WriteByte('?')
		case starElem, segStarElem:
			b.WriteByte('*')
		}
	}
	return b.String()
}

// match reports whether s matches t; an unresolvable variable matches
// nothing, as AWS documents for Resource and the condition operators.
func (t *template) match(ec *evalContext, s string, fold bool) bool {
	elems, segStar, ok := t.resolve(ec)
	if !ok {
		return false
	}
	if segStar {
		return globSlow(elems, s, fold)
	}
	return glob(elems, s, fold)
}

// glob matches s against a pattern of literals, "?" and "*" with the usual
// greedy algorithm: on a mismatch it backtracks to the last star only.
func glob(p []elem, s string, fold bool) bool {
	pi, si := 0, 0
	starP, starS := -1, 0
	for si < len(s) {
		r, n := utf8.DecodeRuneInString(s[si:])
		if pi < len(p) {
			switch e := p[pi]; e.kind {
			case starElem:
				starP, starS = pi, si
				pi++
				continue
			case oneElem:
				pi++
				si += n
				continue
			case litElem:
				if runeEqual(e.r, r, fold) {
					pi++
					si += n
					continue
				}
			}
		}
		if starP < 0 {
			return false
		}
		_, n = utf8.DecodeRuneInString(s[starS:])
		starS += n
		pi, si = starP+1, starS
	}
	for pi < len(p) && p[pi].kind == starElem {
		pi++
	}
	return pi == len(p)
}

// globSlow is glob for patterns with stars that don't match ':'; it
// backtracks recursively, which is fine for the rare patterns that need it.
func globSlow(p []elem, s string, fold bool) bool {
	for len(p) > 0 {
		switch e := p[0]; e.kind {
		case starElem, segStarElem:
			for i := 0; ; {
				if globSlow(p[1:], s[i:], fold) {
					return true
				}
				if i == len(s) {
					return false
				}
				r, n := utf8.DecodeRuneInString(s[i:])
				if e.kind == segStarElem && r == ':' {
					return false
				}
				i += n
			}
		case oneElem:
			if s == "" {
				return false
			}
			_, n := utf8.DecodeRuneInString(s)
			p, s = p[1:], s[n:]
		default:
			r, n := utf8.DecodeRuneInString(s)
			if s == "" || !runeEqual(e.r, r, fold) {
				return false
			}
			p, s = p[1:], s[n:]
		}
	}
	return s == ""
}

func runeEqual(a, b rune, fold bool) bool {
	return a == b || fold && unicode.ToLower(a) == unicode.ToLower(b)
}
