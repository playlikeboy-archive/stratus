package expr

import (
	"maps"
	"slices"

	"github.com/stratus-emulator/stratus/internal/dynamodb/attr"
)

// The legacy (pre-expression) parameters are translated here into the same
// conditions, key conditions and updates the expressions parse into, so that
// both forms are evaluated by one evaluator.

// LegacyCondition is the condition on one attribute in Expected,
// KeyConditions, QueryFilter or ScanFilter: a ComparisonOperator and its
// AttributeValueList.
type LegacyCondition struct {
	Op     string
	Values []attr.Value
}

// legacyOperators are the ComparisonOperator values, in the order DynamoDB
// lists them in its enum error.
var legacyOperators = []string{
	"IN", "NULL", "BETWEEN", "LT", "NOT_CONTAINS", "EQ", "GT", "NOT_NULL", "NE", "LE", "BEGINS_WITH", "GE", "CONTAINS",
}

// legacyScalar are the types the ordering, substring and list operators take.
var legacyScalar = []attr.Type{attr.S, attr.N, attr.B}

// check validates the operator, the number of its arguments and their types.
// param names the parameter in errors, for example "expected".
func (c LegacyCondition) check(param, name string) error {
	if !slices.Contains(legacyOperators, c.Op) {
		return attr.Errorf("1 validation error detected: Value '%s' at '%s.%s.member.comparisonOperator' "+
			"failed to satisfy constraint: Member must satisfy enum value set: [IN, NULL, BETWEEN, LT, "+
			"NOT_CONTAINS, EQ, GT, NOT_NULL, NE, LE, BEGINS_WITH, GE, CONTAINS]", c.Op, param, name)
	}
	n := len(c.Values)
	var ok bool
	switch c.Op {
	case "NULL", "NOT_NULL":
		ok = n == 0
	case "IN":
		ok = n > 0
	case "BETWEEN":
		ok = n == 2
	default:
		ok = n == 1
	}
	if !ok {
		return attr.Errorf("One or more parameter values were invalid: Invalid number of argument(s) for the "+
			"%s ComparisonOperator", c.Op)
	}
	allowed := legacyScalar
	switch c.Op {
	case "EQ", "NE":
		allowed = attr.Types
	case "BEGINS_WITH":
		allowed = []attr.Type{attr.S, attr.B}
	}
	for _, v := range c.Values {
		if !slices.Contains(allowed, v.Type) {
			return attr.Errorf("One or more parameter values were invalid: ComparisonOperator %s is not valid "+
				"for %s AttributeValue type", c.Op, v.Type)
		}
	}
	if (c.Op == "BETWEEN" || c.Op == "IN") && slices.ContainsFunc(c.Values, func(v attr.Value) bool {
		return v.Type != c.Values[0].Type
	}) {
		return attr.Errorf("One or more parameter values were invalid: AttributeValues inside " +
			"AttributeValueList must be of same type")
	}
	if c.Op == "BETWEEN" {
		if cmp, _ := attr.Compare(c.Values[0], c.Values[1]); cmp > 0 {
			return attr.Errorf("The BETWEEN condition was provided a range where the lower bound is greater " +
				"than the upper bound")
		}
	}
	return nil
}

// cond translates the condition on the top-level attribute name into its
// expression form; NE is <> and NOT_CONTAINS is NOT contains(), both true
// when the attribute is missing.
func (c LegacyCondition) cond(name string) cond {
	path := pathOperand{Path{{Name: name}}}
	values := make([]operand, len(c.Values))
	for i, v := range c.Values {
		values[i] = valueOperand{v}
	}
	switch c.Op {
	case "NULL":
		return function{name: "attribute_not_exists", args: []operand{path}}
	case "NOT_NULL":
		return function{name: "attribute_exists", args: []operand{path}}
	case "CONTAINS":
		return function{name: "contains", args: []operand{path, values[0]}}
	case "NOT_CONTAINS":
		return negation{function{name: "contains", args: []operand{path, values[0]}}}
	case "BEGINS_WITH":
		return function{name: "begins_with", args: []operand{path, values[0]}}
	case "IN":
		return in{v: path, list: values}
	case "BETWEEN":
		return between{v: path, lo: values[0], hi: values[1]}
	}
	op := map[string]string{"EQ": "=", "NE": "<>", "LT": "<", "LE": "<=", "GT": ">", "GE": ">="}[c.Op]
	return comparison{op: op, l: path, r: values[0]}
}

// LegacyConditions builds the condition of Expected, QueryFilter or
// ScanFilter: one condition per top-level attribute, all of which must hold,
// or, when or is set, any of which. param names the parameter in errors. No
// conditions give a nil Condition, which always holds.
func LegacyConditions(param string, conds map[string]LegacyCondition, or bool) (*Condition, error) {
	if len(conds) == 0 {
		return nil, nil
	}
	out := &Condition{}
	for _, name := range slices.Sorted(maps.Keys(conds)) {
		c := conds[name]
		if err := c.check(param, name); err != nil {
			return nil, err
		}
		next := c.cond(name)
		if out.root == nil {
			out.root = next
		} else {
			out.root = logical{and: !or, l: out.root, r: next}
		}
		out.paths = append(out.paths, Path{{Name: name}})
	}
	return out, nil
}

// LegacyKeyCondition builds the key condition of a Query's KeyConditions,
// against the key schema queried.
func LegacyKeyCondition(conds map[string]LegacyCondition, partitionKey, sortKey []string) (KeyCondition, error) {
	ops := map[string]string{
		"EQ": "=", "LT": "<", "LE": "<=", "GT": ">", "GE": ">=", "BETWEEN": "BETWEEN", "BEGINS_WITH": "begins_with",
	}
	var parts []KeyPart
	for _, name := range slices.Sorted(maps.Keys(conds)) {
		c := conds[name]
		if err := c.check("keyConditions", name); err != nil {
			return KeyCondition{}, err
		}
		op, ok := ops[c.Op]
		if !ok {
			return KeyCondition{}, attr.Errorf("Attempted conditional constraint is not an indexable operation")
		}
		part := KeyPart{Name: name, Op: op, Value: c.Values[0]}
		if op == "BETWEEN" {
			part.Upper = c.Values[1]
		}
		parts = append(parts, part)
	}
	return assignKeyParts(parts, partitionKey, sortKey)
}

// LegacyUpdate is one attribute's entry in AttributeUpdates.
type LegacyUpdate struct {
	Action string // PUT (the default), ADD or DELETE
	Value  *attr.Value
}

// legacyAction is an ADD or a DELETE of AttributeUpdates, which differ from
// those of an UpdateExpression: ADD also appends to a list, and a type
// mismatch has its own error.
type legacyAction struct {
	path   Path
	create bool
	fn     change
}

var errLegacyTypeMismatch = attr.Errorf("Type mismatch for attribute to update")

// LegacyAttributeUpdates builds the update of AttributeUpdates.
func LegacyAttributeUpdates(updates map[string]LegacyUpdate) (*Update, error) {
	u := &Update{}
	for _, name := range slices.Sorted(maps.Keys(updates)) {
		a := updates[name]
		path := Path{{Name: name}}
		action := a.Action
		if action == "" {
			action = "PUT"
		}
		if !slices.Contains([]string{"ADD", "PUT", "DELETE"}, action) {
			return nil, attr.Errorf("1 validation error detected: Value '%s' at 'attributeUpdates.%s.member.action' "+
				"failed to satisfy constraint: Member must satisfy enum value set: [ADD, PUT, DELETE]", action, name)
		}
		if a.Value == nil {
			if action != "DELETE" {
				return nil, attr.Errorf("One or more parameter values were invalid: Only DELETE action is allowed " +
					"when no attribute value is specified")
			}
			u.remove = append(u.remove, path)
			continue
		}
		v := *a.Value
		switch action {
		case "PUT":
			u.set = append(u.set, setAction{path: path, value: valueOperand{v}})
		case "ADD":
			if v.Type != attr.N && v.Type != attr.L && !v.IsSet() {
				return nil, attr.Errorf("One or more parameter values were invalid: ADD action is not supported "+
					"for the type %s", v.Type)
			}
			u.legacy = append(u.legacy, legacyAction{path: path, create: true, fn: legacyAdd(v)})
		default:
			if !v.IsSet() {
				return nil, attr.Errorf("One or more parameter values were invalid: DELETE action with value is "+
					"not supported for the type %s", v.Type)
			}
			u.legacy = append(u.legacy, legacyAction{path: path, fn: legacyDelete(v)})
		}
	}
	return u, nil
}

// legacyAdd adds a number to a number, the members of a set to a set of the
// same type, or the elements of a list to the end of a list; a missing
// attribute takes the value as it is.
func legacyAdd(v attr.Value) change {
	set := addChange(v)
	return func(old attr.Value, exists bool) (attr.Value, bool, error) {
		switch {
		case !exists:
			return v, true, nil
		case old.Type != v.Type:
			return old, false, errLegacyTypeMismatch
		case v.Type == attr.L:
			out := make([]attr.Value, 0, len(old.L)+len(v.L))
			return attr.List(append(append(out, old.L...), v.L...)), true, nil
		}
		return set(old, exists)
	}
}

// legacyDelete removes the members of a set from a set of the same type; a
// set left empty is removed.
func legacyDelete(v attr.Value) change {
	del := deleteChange(v)
	return func(old attr.Value, exists bool) (attr.Value, bool, error) {
		if exists && old.Type != v.Type {
			return old, false, errLegacyTypeMismatch
		}
		return del(old, exists)
	}
}
