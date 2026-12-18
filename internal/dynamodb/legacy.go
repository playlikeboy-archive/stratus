package dynamodb

import (
	"slices"
	"strings"

	"github.com/stratus-emulator/stratus/internal/dynamodb/attr"
	"github.com/stratus-emulator/stratus/internal/dynamodb/expr"
)

// legacyInput holds the pre-expression parameters. They are translated into
// the conditions, key conditions, updates and projections the expressions
// parse into, so both forms behave alike. An operation reads only the
// parameters it has, as DynamoDB ignores the others.
type legacyInput struct {
	Expected            map[string]expectedAttributeValue `json:",omitempty"`
	AttributesToGet     []string                          `json:",omitempty"`
	KeyConditions       map[string]legacyCondition        `json:",omitempty"`
	QueryFilter         map[string]legacyCondition        `json:",omitempty"`
	ScanFilter          map[string]legacyCondition        `json:",omitempty"`
	AttributeUpdates    map[string]attributeValueUpdate   `json:",omitempty"`
	ConditionalOperator string                            `json:",omitempty"`
}

// expectedAttributeValue is one attribute's condition in Expected: either
// Value and Exists, or ComparisonOperator and AttributeValueList.
type expectedAttributeValue struct {
	Value              *attr.Value
	Exists             *bool
	ComparisonOperator string
	AttributeValueList []attr.Value
}

// legacyCondition is one attribute's condition in KeyConditions, QueryFilter
// and ScanFilter.
type legacyCondition struct {
	ComparisonOperator string
	AttributeValueList []attr.Value
}

// attributeValueUpdate is one attribute's entry in AttributeUpdates.
type attributeValueUpdate struct {
	Action string
	Value  *attr.Value
}

// The legacy parameters, in the order errors list them.
const (
	paramAttributesToGet     = "AttributesToGet"
	paramAttributeUpdates    = "AttributeUpdates"
	paramExpected            = "Expected"
	paramKeyConditions       = "KeyConditions"
	paramQueryFilter         = "QueryFilter"
	paramScanFilter          = "ScanFilter"
	paramConditionalOperator = "ConditionalOperator"
)

// used returns which of params the request has.
func (in legacyInput) used(params ...string) []string {
	set := map[string]bool{
		paramAttributesToGet:     in.AttributesToGet != nil,
		paramAttributeUpdates:    in.AttributeUpdates != nil,
		paramExpected:            in.Expected != nil,
		paramKeyConditions:       in.KeyConditions != nil,
		paramQueryFilter:         in.QueryFilter != nil,
		paramScanFilter:          in.ScanFilter != nil,
		paramConditionalOperator: in.ConditionalOperator != "",
	}
	var out []string
	for _, p := range params {
		if set[p] {
			out = append(out, p)
		}
	}
	return out
}

// expressionParam is an expression parameter of a request and whether the
// request has it.
type expressionParam struct {
	name string
	set  bool
}

// checkMixed rejects a request that has both legacy and expression
// parameters, as DynamoDB does.
func checkMixed(legacy []string, exprs ...expressionParam) error {
	var used []string
	for _, e := range exprs {
		if e.set {
			used = append(used, e.name)
		}
	}
	if len(legacy) == 0 || len(used) == 0 {
		return nil
	}
	return errValidation("Can not use both expression and non-expression parameters in the same request: "+
		"Non-expression parameters: {%s} Expression parameters: {%s}",
		strings.Join(legacy, ", "), strings.Join(used, ", "))
}

// or reads ConditionalOperator for the conditions it joins: AND, the
// default, or OR.
func (in legacyInput) or(conditions int) (bool, error) {
	switch in.ConditionalOperator {
	case "", "AND", "OR":
	default:
		return false, errValidation("1 validation error detected: Value '%s' at 'conditionalOperator' failed to "+
			"satisfy constraint: Member must satisfy enum value set: [OR, AND]", in.ConditionalOperator)
	}
	if in.ConditionalOperator != "" && conditions == 0 {
		return false, errValidation("One or more parameter values were invalid: ConditionalOperator can only " +
			"be used when Filter or Expected conditions are present")
	}
	return in.ConditionalOperator == "OR", nil
}

// expected builds the condition of Expected and ConditionalOperator; nil
// when there is none.
func (in legacyInput) expected() (*expr.Condition, error) {
	or, err := in.or(len(in.Expected))
	if err != nil {
		return nil, err
	}
	conds := make(map[string]expr.LegacyCondition, len(in.Expected))
	for name, e := range in.Expected {
		c, err := e.condition(name)
		if err != nil {
			return nil, err
		}
		conds[name] = c
	}
	return expr.LegacyConditions("expected", conds, or)
}

// condition translates the Value and Exists form to its operator: Exists
// false is NULL, a Value is EQ.
func (e expectedAttributeValue) condition(name string) (expr.LegacyCondition, error) {
	invalid := func(msg string) error {
		return errValidation("One or more parameter values were invalid: %s for Attribute: %s", msg, name)
	}
	if e.ComparisonOperator != "" {
		switch {
		case e.Exists != nil:
			return expr.LegacyCondition{}, invalid("Exists and ComparisonOperator cannot be used together")
		case e.Value != nil && e.AttributeValueList != nil:
			return expr.LegacyCondition{}, invalid("Value and AttributeValueList cannot be used together")
		case e.Value != nil:
			return expr.LegacyCondition{}, invalid("Value and ComparisonOperator cannot be used together")
		}
		return expr.LegacyCondition{Op: e.ComparisonOperator, Values: e.AttributeValueList}, nil
	}
	exists := e.Exists == nil || *e.Exists
	switch {
	case e.AttributeValueList != nil:
		return expr.LegacyCondition{}, invalid("AttributeValueList can only be used with a ComparisonOperator")
	case !exists && e.Value != nil:
		return expr.LegacyCondition{}, invalid("Value cannot be used when Exists is false")
	case exists && e.Value == nil:
		word := "null"
		if e.Exists != nil {
			word = "true"
		}
		return expr.LegacyCondition{}, invalid("Value must be provided when Exists is " + word)
	case !exists:
		return expr.LegacyCondition{Op: "NULL"}, nil
	}
	return expr.LegacyCondition{Op: "EQ", Values: []attr.Value{*e.Value}}, nil
}

func legacyConditions(m map[string]legacyCondition) map[string]expr.LegacyCondition {
	out := make(map[string]expr.LegacyCondition, len(m))
	for name, c := range m {
		out[name] = expr.LegacyCondition{Op: c.ComparisonOperator, Values: c.AttributeValueList}
	}
	return out
}

// filter builds the condition of QueryFilter or ScanFilter, named by param,
// with ConditionalOperator; nil when there is none.
func (in legacyInput) filter(param string) (*expr.Condition, error) {
	m := in.ScanFilter
	if param == paramQueryFilter {
		m = in.QueryFilter
	}
	or, err := in.or(len(m))
	if err != nil {
		return nil, err
	}
	return expr.LegacyConditions(strings.ToLower(param[:1])+param[1:], legacyConditions(m), or)
}

// keyCondition builds the key condition of KeyConditions.
func (in legacyInput) keyCondition(partitionKey, sortKey string) (expr.KeyCondition, error) {
	return expr.LegacyKeyCondition(legacyConditions(in.KeyConditions), partitionKey, sortKey)
}

// attributesToGet returns the projection of AttributesToGet: top-level
// attributes, named as they are. Nil means there is none.
func (in legacyInput) attributesToGet() ([]expr.Path, error) {
	if in.AttributesToGet == nil {
		return nil, nil
	}
	if len(in.AttributesToGet) == 0 {
		return nil, errValidation("1 validation error detected: Value '[]' at 'attributesToGet' failed to " +
			"satisfy constraint: Member must have length greater than or equal to 1")
	}
	paths := make([]expr.Path, 0, len(in.AttributesToGet))
	for i, name := range in.AttributesToGet {
		if slices.Contains(in.AttributesToGet[:i], name) {
			return nil, errValidation("One or more parameter values were invalid: Duplicate value in "+
				"attribute name: %s", name)
		}
		paths = append(paths, expr.Path{{Name: name}})
	}
	return paths, nil
}

// projection returns the paths of a ProjectionExpression or, when there is
// none, of AttributesToGet.
func (in legacyInput) projection(projection string, ctx *expr.Context) ([]expr.Path, error) {
	if projection != "" {
		return parseProjection(projection, ctx)
	}
	return in.attributesToGet()
}

// attributeUpdates builds the update of AttributeUpdates; nil when there is
// none.
func (t *table) attributeUpdates(updates map[string]attributeValueUpdate) (*expr.Update, error) {
	if len(updates) == 0 {
		return nil, nil
	}
	m := make(map[string]expr.LegacyUpdate, len(updates))
	names := make([]string, 0, len(updates))
	for name, u := range updates {
		m[name] = expr.LegacyUpdate{Action: u.Action, Value: u.Value}
		names = append(names, name)
	}
	slices.Sort(names)
	if err := t.checkUpdatedKey(names); err != nil {
		return nil, err
	}
	return expr.LegacyAttributeUpdates(m)
}

// checkSelectAttributesToGet applies Select's rules to AttributesToGet,
// which asks for SPECIFIC_ATTRIBUTES.
func checkSelectAttributesToGet(sel string) error {
	switch sel {
	case selectCount:
		return errValidation("Cannot specify the AttributesToGet when choosing to get only the Count")
	case selectAll, selectProjected:
		return errValidation("Cannot specify the AttributesToGet when choosing to get %s", sel)
	}
	return nil
}

// checkQueryFilterKeys rejects a QueryFilter on a key attribute of the
// index queried.
func checkQueryFilterKeys(filter map[string]legacyCondition, ix *index) error {
	for _, name := range []string{ix.pk, ix.sk} {
		if _, ok := filter[name]; ok && name != "" {
			return errValidation("QueryFilter can only contain non-primary key attributes: Primary key "+
				"attribute: %s", name)
		}
	}
	return nil
}
