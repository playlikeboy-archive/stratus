package sfn

import (
	"fmt"
	"strings"
)

// assigner is the Assign field of a state, a Choice rule or a Catch: the
// workflow variables to set, by name.
type assigner struct {
	path    *template  // JSONPath: "name" and "name.$" fields
	jsonata *jtemplate // JSONata: an object of values and expressions
	names   []string
}

// maxVariableName is the longest name a workflow variable may have.
const maxVariableName = 80

func validVariableName(name string) bool {
	if name == "" || len(name) > maxVariableName || !isNameStart(name[0]) || name == "states" {
		return false
	}
	for i := 1; i < len(name); i++ {
		if !isNameChar(name[i]) {
			return false
		}
	}
	return true
}

func parseAssign(m map[string]any, jsonata bool) (*assigner, error) {
	v, has := m["Assign"]
	if !has {
		return nil, nil
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("Assign must be an object")
	}
	a := &assigner{}
	for k := range obj {
		name := k
		if !jsonata {
			name = strings.TrimSuffix(k, ".$")
		}
		if !validVariableName(name) {
			return nil, fmt.Errorf("Assign: %q is not a valid variable name: it starts with a letter or _, holds letters, digits and _, is at most %d characters and is not states", name, maxVariableName)
		}
		a.names = append(a.names, name)
	}
	var err error
	if jsonata {
		a.jsonata, err = compileJSONata(obj)
	} else {
		a.path, err = compileTemplate(obj)
	}
	if err != nil {
		return nil, fmt.Errorf("Assign: %w", err)
	}
	return a, nil
}

// eval computes the values to assign. Every value reads the variables as
// they were before the assignment.
func (a *assigner) eval(ev *env, je *jenv) (map[string]any, error) {
	if a == nil {
		return nil, nil
	}
	if a.path != nil {
		v, err := a.path.eval(ev)
		if err != nil {
			return nil, err
		}
		out, _ := v.(map[string]any)
		return out, nil
	}
	out := make(map[string]any, len(a.jsonata.keys))
	for i, k := range a.jsonata.keys {
		v, err := a.jsonata.vals[i].eval(je, "Assign."+k)
		if err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, nil
}
