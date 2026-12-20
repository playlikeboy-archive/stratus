package expr

import (
	"slices"

	"github.com/stratus-emulator/stratus/internal/dynamodb/attr"
)

const keyKind = "KeyConditionExpression"

// KeyCondition is a parsed KeyConditionExpression: an equality on every
// attribute of the partition key, and conditions on the first attributes of
// the sort key, of which only the last may be other than an equality. A
// table and a local index have one attribute of each; a global index may
// have up to four.
type KeyCondition struct {
	Partition []KeyPart // one per partition key attribute, in the key's order
	Sort      []KeyPart // in the sort key's order; empty: every sort key matches
}

// Match reports whether item satisfies the conditions on the sort key.
func (kc KeyCondition) Match(item attr.Item) bool {
	for _, p := range kc.Sort {
		if !p.Match(item[p.Name]) {
			return false
		}
	}
	return true
}

// KeyPart is the condition on one key attribute.
type KeyPart struct {
	Name  string
	Op    string // =, <, <=, >, >=, BETWEEN or begins_with
	Value attr.Value
	Upper attr.Value // the upper bound of a BETWEEN
}

// Match reports whether v satisfies the condition.
func (k KeyPart) Match(v attr.Value) bool {
	switch k.Op {
	case "begins_with":
		return attr.HasPrefix(v, k.Value)
	case "BETWEEN":
		lo, ok1 := attr.Compare(k.Value, v)
		hi, ok2 := attr.Compare(v, k.Upper)
		return ok1 && ok2 && lo <= 0 && hi <= 0
	}
	c, ok := attr.Compare(v, k.Value)
	if !ok {
		return false
	}
	return map[string]bool{"=": c == 0, "<": c < 0, "<=": c <= 0, ">": c > 0, ">=": c >= 0}[k.Op]
}

// ParseKeyCondition parses s against the key schema of the table or index
// queried: the attributes of its partition key and those of its sort key
// (none when it has no sort key).
func ParseKeyCondition(s string, ctx *Context, partitionKey, sortKey []string) (KeyCondition, error) {
	c, err := ParseCondition(keyKind, s, ctx)
	if err != nil {
		return KeyCondition{}, err
	}
	var parts []KeyPart
	if err := collectKeyParts(c.root, &parts); err != nil {
		return KeyCondition{}, err
	}
	return assignKeyParts(parts, partitionKey, sortKey)
}

// collectKeyParts flattens the ANDs of a key condition; anything else but
// simple conditions on a key is rejected.
func collectKeyParts(c cond, into *[]KeyPart) error {
	switch c := c.(type) {
	case logical:
		if !c.and {
			return errKeyOperator("OR")
		}
		if err := collectKeyParts(c.l, into); err != nil {
			return err
		}
		return collectKeyParts(c.r, into)
	case negation:
		return errKeyOperator("NOT")
	case in:
		return errKeyOperator("IN")
	case comparison:
		if c.op == "<>" {
			return errKeyOperator(c.op)
		}
		if _, ok := c.l.(valueOperand); ok {
			flipped := map[string]string{"=": "=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}[c.op]
			return addKeyPart(into, flipped, c.r, c.l, nil)
		}
		return addKeyPart(into, c.op, c.l, c.r, nil)
	case between:
		return addKeyPart(into, "BETWEEN", c.v, c.lo, c.hi)
	case function:
		if c.name != "begins_with" {
			return errKeyOperator(c.name)
		}
		return addKeyPart(into, c.name, c.args[0], c.args[1], nil)
	}
	return errKeyOperator("?")
}

func addKeyPart(into *[]KeyPart, op string, key, value, upper operand) error {
	path, ok := key.(pathOperand)
	if !ok {
		return attr.Errorf("Invalid KeyConditionExpression: The key condition must compare a key attribute with a value")
	}
	if len(path.path) != 1 {
		return attr.Errorf("KeyConditionExpressions cannot have conditions on nested attributes")
	}
	part := KeyPart{Name: path.path.Top(), Op: op}
	var vok bool
	if part.Value, vok = constant(value); !vok {
		return attr.Errorf("Invalid KeyConditionExpression: The key condition must compare a key attribute with a value")
	}
	if upper != nil {
		if part.Upper, vok = constant(upper); !vok {
			return attr.Errorf("Invalid KeyConditionExpression: The key condition must compare a key attribute with a value")
		}
	}
	*into = append(*into, part)
	return nil
}

func constant(o operand) (attr.Value, bool) {
	c, ok := o.(valueOperand)
	return c.v, ok
}

func errKeyOperator(op string) error {
	return attr.Errorf("Invalid operator used in KeyConditionExpression: %s", op)
}

// assignKeyParts gives each condition to the key attribute it is on and
// checks DynamoDB's rules: an equality on every partition key attribute; the
// sort key attributes left to right without a gap; nothing after a condition
// that is not an equality.
func assignKeyParts(parts []KeyPart, partitionKey, sortKey []string) (KeyCondition, error) {
	if len(parts) > len(partitionKey)+len(sortKey) {
		return KeyCondition{}, attr.Errorf("KeyConditionExpressions must only contain one condition per key")
	}
	partition := make([]*KeyPart, len(partitionKey))
	sort := make([]*KeyPart, len(sortKey))
	conditioned := func(name string) bool {
		return slices.ContainsFunc(parts, func(p KeyPart) bool { return p.Name == name })
	}
	for _, p := range parts {
		pi, si := slices.Index(partitionKey, p.Name), slices.Index(sortKey, p.Name)
		switch {
		case pi >= 0 && partition[pi] == nil:
			if p.Op != "=" {
				return KeyCondition{}, attr.Errorf("Query key condition not supported")
			}
			partition[pi] = &p
		case si >= 0 && sort[si] == nil:
			sort[si] = &p
		case pi >= 0 || si >= 0:
			return KeyCondition{}, attr.Errorf("KeyConditionExpressions must only contain one condition per key")
		default:
			// A condition on a non-key attribute: name the key it should be on.
			missing := partitionKey[0]
			for _, name := range slices.Concat(partitionKey, sortKey) {
				if !conditioned(name) {
					missing = name
					break
				}
			}
			return KeyCondition{}, attr.Errorf("Query condition missed key schema element: %s", missing)
		}
	}
	var kc KeyCondition
	for i, p := range partition {
		if p == nil {
			return KeyCondition{}, attr.Errorf("Query condition missed key schema element: %s", partitionKey[i])
		}
		kc.Partition = append(kc.Partition, *p)
	}
	last := -1
	for i, p := range sort {
		if p != nil {
			last = i
		}
	}
	for i := 0; i <= last; i++ {
		switch {
		case sort[i] == nil:
			// A later attribute has a condition: this one was skipped.
			return KeyCondition{}, attr.Errorf("Query condition missed key schema element: %s", sortKey[i])
		case i < last && sort[i].Op != "=":
			return KeyCondition{}, attr.Errorf("Query key condition not supported: a condition other than an "+
				"equality must be the last one on the sort key, and %s has a condition after that on %s",
				sortKey[i+1], sortKey[i])
		}
		kc.Sort = append(kc.Sort, *sort[i])
	}
	return kc, nil
}
