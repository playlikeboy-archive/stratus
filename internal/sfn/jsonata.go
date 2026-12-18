package sfn

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"

	"github.com/recolabs/gnata"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// JSONata, the second query language of Step Functions, is evaluated by
// gnata, a JSONata 2 implementation in Go. Step Functions adds functions of
// its own to the standard library and takes $eval away; jsonataEnv does
// the same.

const (
	queryJSONPath = "JSONPath"
	queryJSONata  = "JSONata"

	errQueryEvaluation = "States.QueryEvaluationError"
)

var jsonataEnv = sync.OnceValue(func() *gnata.CustomEnvironment {
	return gnata.NewCustomEnvironment(map[string]gnata.CustomFunc{
		"partition": jsonataFn(fnArrayPartition, 2, 2),
		"range":     jsonataFn(fnArrayRange, 3, 3),
		"hash":      jsonataFn(fnHash, 2, 2),
		"parse":     jsonataFn(fnStringToJSON, 1, 1),
		"uuid":      jsonataFn(func([]any) (any, error) { return awsapi.NewID(), nil }, 0, 0),
		"random":    jsonataFn(fnRandomFloat, 0, 1),
		"eval": func([]any, any) (any, error) {
			return nil, errors.New("the $eval function is not supported by Step Functions")
		},
	})
})

// jsonataFn adapts an intrinsic function to JSONata, with its arity.
func jsonataFn(fn func([]any) (any, error), lo, hi int) gnata.CustomFunc {
	return func(args []any, _ any) (any, error) {
		if len(args) < lo || len(args) > hi {
			return nil, fmt.Errorf("the function takes %d to %d arguments, got %d", lo, hi, len(args))
		}
		for _, a := range args {
			if a == nil && lo > 0 {
				return nil, nil // an undefined argument makes the result undefined, as in JSONata
			}
		}
		return fn(args)
	}
}

// fnRandomFloat is $random: a number from 0 to 1, or, given a seed, the same
// number for the same seed.
func fnRandomFloat(a []any) (any, error) {
	if len(a) == 0 {
		return rand.Float64(), nil //nolint:gosec // not security
	}
	seed, err := argInt("$random", a[0], "seed")
	if err != nil {
		return nil, err
	}
	return rand.New(rand.NewPCG(uint64(int64(seed)), 0)).Float64(), nil //nolint:gosec // seeded on purpose
}

// jexpr is one compiled {% %} expression.
type jexpr struct {
	src string
	x   *gnata.Expression
}

// exprText returns the expression of a "{% ... %}" string.
func exprText(s string) (string, bool) {
	t := strings.TrimSpace(s)
	if !strings.HasPrefix(t, "{%") || !strings.HasSuffix(t, "%}") || len(t) < 4 {
		return "", false
	}
	return strings.TrimSpace(t[2 : len(t)-2]), true
}

func compileExpr(src string) (*jexpr, error) {
	if src == "" {
		return nil, fmt.Errorf("the JSONata expression is empty")
	}
	x, err := gnata.Compile(src)
	if err != nil {
		return nil, fmt.Errorf("the JSONata expression %q is not valid: %v", src, err)
	}
	return &jexpr{src: src, x: x}, nil
}

// jenv is what a JSONata expression reads: $states (input, context, result,
// errorOutput) and the workflow variables.
type jenv struct {
	ctx    context.Context
	states map[string]any
	vars   map[string]any

	once  sync.Once
	input any
	bound map[string]any
	err   error
}

// prepare converts the bindings to gnata's values once per environment.
func (je *jenv) prepare() error {
	je.once.Do(func() {
		je.bound = make(map[string]any, len(je.vars)+1)
		for k, v := range je.vars {
			if je.bound[k], je.err = toJSONata(v); je.err != nil {
				return
			}
		}
		var states any
		if states, je.err = toJSONata(je.states); je.err != nil {
			return
		}
		je.bound["states"] = states
		je.input, je.err = toJSONata(je.states["input"])
	})
	return je.err
}

func toJSONata(v any) (any, error) { return gnata.DecodeJSON([]byte(encodeJSON(v))) }

// eval runs the expression; defined is false when its result is undefined.
func (x *jexpr) eval(je *jenv) (v any, defined bool, err error) {
	if err := je.prepare(); err != nil {
		return nil, false, queryError(x.src, err)
	}
	ctx := je.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	res, err := x.x.EvalWithCustomEnvironmentAndVars(ctx, je.input, jsonataEnv(), je.bound)
	if err != nil {
		var ie *IntegrationError
		if errors.As(err, &ie) {
			return nil, false, &IntegrationError{Name: errQueryEvaluation, Cause: ie.Cause}
		}
		return nil, false, queryError(x.src, err)
	}
	if res == nil {
		return nil, false, nil
	}
	out, err := decodeJSON(encodeJSON(gnata.NormalizeValue(res)))
	if err != nil {
		return nil, false, queryError(x.src, err)
	}
	return out, true, nil
}

func queryError(src string, err error) *IntegrationError {
	return &IntegrationError{Name: errQueryEvaluation, Cause: fmt.Sprintf("the JSONata expression %q failed: %v", src, err)}
}

// jtemplate is the value of a field of a JSONata state: JSON whose strings
// may be "{% %}" expressions, at any depth.
type jtemplate struct {
	kind  tkind
	lit   any
	x     *jexpr
	keys  []string
	vals  []*jtemplate
	elems []*jtemplate
}

func compileJSONata(v any) (*jtemplate, error) {
	switch n := v.(type) {
	case string:
		if src, ok := exprText(n); ok {
			x, err := compileExpr(src)
			if err != nil {
				return nil, err
			}
			return &jtemplate{x: x}, nil
		}
	case map[string]any:
		t := &jtemplate{kind: tObject}
		keys := make([]string, 0, len(n))
		for k := range n {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			c, err := compileJSONata(n[k])
			if err != nil {
				return nil, err
			}
			t.keys, t.vals = append(t.keys, k), append(t.vals, c)
		}
		return t, nil
	case []any:
		t := &jtemplate{kind: tArray}
		for _, e := range n {
			c, err := compileJSONata(e)
			if err != nil {
				return nil, err
			}
			t.elems = append(t.elems, c)
		}
		return t, nil
	}
	return &jtemplate{lit: v}, nil
}

// isExpr tells whether the template is a single expression.
func (t *jtemplate) isExpr() bool { return t != nil && t.x != nil }

// eval builds the value. A field whose whole value is undefined is an
// error; inside an object or an array, an undefined value is left out.
func (t *jtemplate) eval(je *jenv, what string) (any, error) {
	v, defined, err := t.evalPart(je)
	if err != nil {
		return nil, err
	}
	if !defined {
		return nil, &IntegrationError{Name: errQueryEvaluation,
			Cause: fmt.Sprintf("the JSONata expression of %s returned nothing", what)}
	}
	return v, nil
}

func (t *jtemplate) evalPart(je *jenv) (any, bool, error) {
	switch {
	case t.x != nil:
		return t.x.eval(je)
	case t.kind == tObject:
		out := make(map[string]any, len(t.keys))
		for i, k := range t.keys {
			v, defined, err := t.vals[i].evalPart(je)
			if err != nil {
				return nil, false, err
			}
			if defined {
				out[k] = v
			}
		}
		return out, true, nil
	case t.kind == tArray:
		out := make([]any, 0, len(t.elems))
		for _, el := range t.elems {
			v, defined, err := el.evalPart(je)
			if err != nil {
				return nil, false, err
			}
			if defined {
				out = append(out, v)
			}
		}
		return out, true, nil
	}
	return t.lit, true, nil
}
