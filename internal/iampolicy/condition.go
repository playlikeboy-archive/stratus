package iampolicy

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/netip"
	"strconv"
	"strings"
	"time"
)

// The condition operators of the IAM User Guide ("Condition operators").
// Every operator has a positive form; the negated forms (StringNotEquals,
// NumericNotEquals, DateNotEquals, NotIpAddress, ArnNotEquals, ArnNotLike)
// match a context value when it matches none of the policy's values.

type opKind uint8

const (
	opStringEquals opKind = iota
	opStringEqualsIgnoreCase
	opStringLike
	opNumericEquals
	opNumericLessThan
	opNumericLessThanEquals
	opNumericGreaterThan
	opNumericGreaterThanEquals
	opDateEquals
	opDateLessThan
	opDateLessThanEquals
	opDateGreaterThan
	opDateGreaterThanEquals
	opBool
	opBinaryEquals
	opIPAddress
	opArnLike
	opNull
)

type operator struct {
	kind   opKind
	negate bool
}

// operators maps lowercased operator names, without a set qualifier or
// IfExists, to their meaning.
var operators = map[string]operator{
	"stringequals":              {opStringEquals, false},
	"stringnotequals":           {opStringEquals, true},
	"stringequalsignorecase":    {opStringEqualsIgnoreCase, false},
	"stringnotequalsignorecase": {opStringEqualsIgnoreCase, true},
	"stringlike":                {opStringLike, false},
	"stringnotlike":             {opStringLike, true},
	"numericequals":             {opNumericEquals, false},
	"numericnotequals":          {opNumericEquals, true},
	"numericlessthan":           {opNumericLessThan, false},
	"numericlessthanequals":     {opNumericLessThanEquals, false},
	"numericgreaterthan":        {opNumericGreaterThan, false},
	"numericgreaterthanequals":  {opNumericGreaterThanEquals, false},
	"dateequals":                {opDateEquals, false},
	"datenotequals":             {opDateEquals, true},
	"datelessthan":              {opDateLessThan, false},
	"datelessthanequals":        {opDateLessThanEquals, false},
	"dategreaterthan":           {opDateGreaterThan, false},
	"dategreaterthanequals":     {opDateGreaterThanEquals, false},
	"bool":                      {opBool, false},
	"binaryequals":              {opBinaryEquals, false},
	"ipaddress":                 {opIPAddress, false},
	"notipaddress":              {opIPAddress, true},
	"arnequals":                 {opArnLike, false},
	"arnlike":                   {opArnLike, false},
	"arnnotequals":              {opArnLike, true},
	"arnnotlike":                {opArnLike, true},
	"null":                      {opNull, false},
}

type setQualifier uint8

const (
	setNone setQualifier = iota
	setForAllValues
	setForAnyValue
)

// condition is one key of one operator of a Condition element.
type condition struct {
	name     string // the operator as written, for errors
	op       operator
	set      setQualifier
	ifExists bool
	key      string // lowercased: condition keys are case-insensitive
	values   []condValue
}

type condValue struct {
	tmpl   template
	num    float64
	date   time.Time
	b      bool
	bin    []byte
	prefix netip.Prefix
}

func parseConditions(raw json.RawMessage, variables bool) ([]*condition, error) {
	ops, err := object(raw, "Condition")
	if err != nil {
		return nil, err
	}
	var out []*condition
	for name, block := range ops {
		op, set, ifExists, err := parseOperator(name)
		if err != nil {
			return nil, err
		}
		keys, err := object(block, "Condition."+name)
		if err != nil {
			return nil, err
		}
		for key, rawValues := range keys {
			values, err := scalars(rawValues)
			if err != nil {
				return nil, malformed("Condition %s %s: %v", name, key, err)
			}
			c := &condition{name: name, op: op, set: set, ifExists: ifExists, key: strings.ToLower(key)}
			for _, v := range values {
				cv, err := parseCondValue(op.kind, v, variables)
				if err != nil {
					return nil, malformed("Condition %s %s: %v", name, key, err)
				}
				c.values = append(c.values, cv)
			}
			out = append(out, c)
		}
	}
	return out, nil
}

func parseOperator(name string) (operator, setQualifier, bool, error) {
	rest := strings.ToLower(name)
	set := setNone
	if s, ok := strings.CutPrefix(rest, "forallvalues:"); ok {
		rest, set = s, setForAllValues
	} else if s, ok := strings.CutPrefix(rest, "foranyvalue:"); ok {
		rest, set = s, setForAnyValue
	}
	base, ifExists := strings.CutSuffix(rest, "ifexists")
	op, ok := operators[base]
	if !ok {
		return operator{}, 0, false, malformed("unknown condition operator %q", name)
	}
	if op.kind == opNull && (ifExists || set != setNone) {
		// The IAM User Guide: IfExists goes with any operator "except the
		// Null condition".
		return operator{}, 0, false, malformed("invalid condition operator %q", name)
	}
	return op, set, ifExists, nil
}

// scalars reads a condition's values: a string, number or boolean, or a list
// of them. Numbers and booleans keep their JSON text.
func scalars(raw json.RawMessage) ([]string, error) {
	var items []json.RawMessage
	if firstByte(raw) == '[' {
		if err := json.Unmarshal(raw, &items); err != nil {
			return nil, err
		}
	} else {
		items = []json.RawMessage{raw}
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		switch item = bytes.TrimSpace(item); {
		case firstByte(item) == '"':
			var s string
			if err := json.Unmarshal(item, &s); err != nil {
				return nil, err
			}
			out = append(out, s)
		case string(item) == "true" || string(item) == "false":
			out = append(out, string(item))
		default:
			var n json.Number
			if err := json.Unmarshal(item, &n); err != nil {
				return nil, malformed("a condition value must be a string, number or boolean")
			}
			out = append(out, n.String())
		}
	}
	return out, nil
}

func parseCondValue(kind opKind, v string, variables bool) (condValue, error) {
	cv := condValue{}
	var err error
	switch kind {
	case opStringEquals, opStringEqualsIgnoreCase:
		cv.tmpl = compileTemplate(v, false, variables)
	case opStringLike:
		cv.tmpl = compileTemplate(v, true, variables)
	case opArnLike:
		cv.tmpl = compileARNTemplate(v, variables)
	case opNumericEquals, opNumericLessThan, opNumericLessThanEquals, opNumericGreaterThan, opNumericGreaterThanEquals:
		if cv.num, err = strconv.ParseFloat(v, 64); err != nil {
			return cv, malformed("invalid number %q", v)
		}
	case opDateEquals, opDateLessThan, opDateLessThanEquals, opDateGreaterThan, opDateGreaterThanEquals:
		var ok bool
		if cv.date, ok = parseDate(v); !ok {
			return cv, malformed("invalid date %q", v)
		}
	case opBool, opNull:
		switch strings.ToLower(v) {
		case "true":
			cv.b = true
		case "false":
		default:
			return cv, malformed("invalid boolean %q", v)
		}
	case opBinaryEquals:
		if cv.bin, err = base64.StdEncoding.DecodeString(v); err != nil {
			return cv, malformed("invalid base64 value %q", v)
		}
	case opIPAddress:
		var ok bool
		if cv.prefix, ok = parseIPRange(v); !ok {
			return cv, malformed("invalid IP address or CIDR %q", v)
		}
	}
	return cv, nil
}

// dateLayouts are the W3C profile of ISO 8601 that the IAM User Guide asks
// date values to use.
var dateLayouts = []string{
	time.RFC3339Nano,
	"2006-01-02T15:04:05Z0700",
	"2006-01-02T15:04Z07:00",
	"2006-01-02T15:04Z0700",
	"2006-01-02T15:04:05",
	"2006-01-02T15:04",
	"2006-01-02",
	"2006-01",
	"2006",
}

// parseDate reads an ISO 8601 date or epoch seconds.
func parseDate(s string) (time.Time, bool) {
	if n, err := strconv.ParseInt(s, 10, 64); err == nil && len(s) > 4 {
		return time.Unix(n, 0).UTC(), true
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil && strings.Contains(s, ".") {
		sec := int64(f)
		return time.Unix(sec, int64((f-float64(sec))*1e9)).UTC(), true
	}
	for _, layout := range dateLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// parseIPRange reads a CIDR; an address alone is a /32 (or /128).
func parseIPRange(s string) (netip.Prefix, bool) {
	if p, err := netip.ParsePrefix(s); err == nil {
		return p.Masked(), true
	}
	if a, err := netip.ParseAddr(s); err == nil {
		return netip.PrefixFrom(a.Unmap(), a.Unmap().BitLen()), true
	}
	return netip.Prefix{}, false
}

// eval evaluates the condition against the request context. AWS's rules:
// a missing key makes a positive operator false and a negated one true;
// IfExists makes a missing key true; ForAllValues is true for a missing key
// or an empty set and ForAnyValue false; Null tests only presence.
func (c *condition) eval(ec *evalContext) bool {
	vals, _ := ec.lookup(c.key)
	if c.op.kind == opNull {
		absent := len(vals) == 0
		for _, v := range c.values {
			if v.b == absent {
				return true
			}
		}
		return false
	}
	if len(vals) == 0 || c.set == setForAllValues && len(vals) == 1 && vals[0] == "" {
		switch {
		case c.ifExists:
			return true
		case c.set == setForAllValues:
			return true
		case c.set == setForAnyValue:
			return false
		}
		return c.op.negate
	}
	switch c.set {
	case setForAllValues:
		for _, v := range vals {
			if !c.passes(ec, v) {
				return false
			}
		}
		return true
	case setForAnyValue:
		for _, v := range vals {
			if c.passes(ec, v) {
				return true
			}
		}
		return false
	}
	// Without a qualifier a positive operator needs one context value to
	// match and a negated one needs every context value to match none.
	if c.op.negate {
		for _, v := range vals {
			if !c.passes(ec, v) {
				return false
			}
		}
		return true
	}
	for _, v := range vals {
		if c.passes(ec, v) {
			return true
		}
	}
	return false
}

// passes tests one context value: for a positive operator it must match one
// of the policy's values, for a negated one none. A context value of the
// wrong type (a number that does not parse) passes neither.
func (c *condition) passes(ec *evalContext, v string) bool {
	if c.op.negate {
		for i := range c.values {
			m, valid := c.match(ec, v, &c.values[i])
			if !valid || m {
				return false
			}
		}
		return true
	}
	for i := range c.values {
		if m, valid := c.match(ec, v, &c.values[i]); valid && m {
			return true
		}
	}
	return false
}

// match compares a context value with a policy value by the operator's
// positive form. valid is false when v can't be read as the operator's type.
// A policy variable without a value matches nothing.
func (c *condition) match(ec *evalContext, v string, pv *condValue) (matched, valid bool) {
	switch k := c.op.kind; k {
	case opStringEquals, opStringEqualsIgnoreCase:
		want, ok := pv.tmpl.text(ec)
		if !ok {
			return false, true
		}
		if k == opStringEqualsIgnoreCase {
			return strings.EqualFold(v, want), true
		}
		return v == want, true
	case opStringLike:
		return pv.tmpl.match(ec, v, false), true
	case opArnLike:
		return pv.tmpl.match(ec, v, false), true
	case opNumericEquals, opNumericLessThan, opNumericLessThanEquals, opNumericGreaterThan, opNumericGreaterThanEquals:
		n, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return false, false
		}
		switch k {
		case opNumericEquals:
			return n == pv.num, true
		case opNumericLessThan:
			return n < pv.num, true
		case opNumericLessThanEquals:
			return n <= pv.num, true
		case opNumericGreaterThan:
			return n > pv.num, true
		}
		return n >= pv.num, true
	case opDateEquals, opDateLessThan, opDateLessThanEquals, opDateGreaterThan, opDateGreaterThanEquals:
		t, ok := parseDate(v)
		if !ok {
			return false, false
		}
		switch k {
		case opDateEquals:
			return t.Equal(pv.date), true
		case opDateLessThan:
			return t.Before(pv.date), true
		case opDateLessThanEquals:
			return !t.After(pv.date), true
		case opDateGreaterThan:
			return t.After(pv.date), true
		}
		return !t.Before(pv.date), true
	case opBool:
		switch strings.ToLower(v) {
		case "true":
			return pv.b, true
		case "false":
			return !pv.b, true
		}
		return false, false
	case opBinaryEquals:
		b, err := base64.StdEncoding.DecodeString(v)
		if err != nil {
			return false, false
		}
		return bytes.Equal(b, pv.bin), true
	case opIPAddress:
		a, err := netip.ParseAddr(v)
		if err != nil {
			return false, false
		}
		return pv.prefix.Contains(a.Unmap()), true
	}
	return false, false
}
