package ssm

import (
	"slices"
	"strings"
)

type parameterFilter struct {
	Key    string
	Option string
	Values []string
}

// Which operation a set of ParameterFilters is for: the two accept
// different keys and options (API_ParameterStringFilter).
const (
	forDescribe = iota // DescribeParameters
	forByPath          // GetParametersByPath
)

// validateFilters checks the keys, options and values of ParameterFilters
// against the rules of API_ParameterStringFilter for the given operation.
func validateFilters(fs []parameterFilter, op int) error {
	for _, f := range fs {
		if f.Key == "" {
			return errConstraint("parameterFilters.key", "Member must have length greater than or equal to 1")
		}
		if len(f.Key) > 132 {
			return errConstraint("parameterFilters.key", "Member must have length less than or equal to 132")
		}
		var options []string
		valid := true
		switch {
		case f.Key == "Name":
			options, valid = []string{"Equals", "BeginsWith", "Contains"}, op == forDescribe
		case f.Key == "Type" || f.Key == "KeyId":
			options = []string{"Equals", "BeginsWith"}
		case f.Key == "Path":
			options, valid = []string{"Recursive", "OneLevel"}, op == forDescribe
		case f.Key == "Label":
			options, valid = []string{"Equals"}, op == forByPath
		case f.Key == "Tier" || f.Key == "DataType" || strings.HasPrefix(f.Key, "tag:") && len(f.Key) > len("tag:"):
			options, valid = []string{"Equals", "BeginsWith"}, op == forDescribe
		default:
			return apiError("InvalidFilterKey", "The specified key isn't valid: "+f.Key+".")
		}
		if !valid {
			if op == forByPath {
				return apiError("InvalidFilterKey", "The following filter key is not valid: "+f.Key+". Valid filter keys include: [Type, KeyId, Label].")
			}
			return apiError("InvalidFilterKey", "The following filter key is not valid: "+f.Key+". Valid filter keys include: [Name, Type, KeyId, Path, Tier, DataType, tag:<key>].")
		}
		if len(f.Option) > 10 {
			return errConstraint("parameterFilters.option", "Member must have length less than or equal to 10")
		}
		if f.Option != "" && !slices.Contains(options, f.Option) {
			return apiError("InvalidFilterOption", "The following filter option is not valid: "+f.Option+". Valid options include: ["+strings.Join(options, ", ")+"].")
		}
		if len(f.Values) == 0 {
			return apiError("InvalidFilterValue", "The filter "+f.Key+" needs at least one value.")
		}
		if len(f.Values) > 50 {
			return errConstraint("parameterFilters.values", "Member must have length less than or equal to 50")
		}
		for _, v := range f.Values {
			if len(v) < 1 || len(v) > 1024 {
				return errConstraint("parameterFilters.values", "Member must have length between 1 and 1024")
			}
		}
		if f.Key == "Path" {
			for _, v := range f.Values {
				if err := checkPath(v); err != nil {
					return apiError("InvalidFilterValue", "The Path filter value "+v+" isn't valid: it must be a path of / and names, such as /app/db.")
				}
			}
		}
	}
	return nil
}

// matchesAll is true when the parameter satisfies every filter. The values of
// a filter are alternatives.
func matchesAll(p *parameter, fs []parameterFilter) bool {
	for _, f := range fs {
		if !matchesAny(p, f) {
			return false
		}
	}
	return true
}

func matchesAny(p *parameter, f parameterFilter) bool {
	latest := p.latest()
	for _, want := range f.Values {
		var ok bool
		switch {
		case f.Key == "Name":
			ok = compare(f.Option, p.name, want) || compare(f.Option, strings.TrimPrefix(p.name, "/"), strings.TrimPrefix(want, "/"))
		case f.Key == "Type":
			ok = compare(f.Option, latest.typ, want)
		case f.Key == "KeyId":
			ok = compare(f.Option, latest.keyID, want)
		case f.Key == "Tier":
			ok = compare(f.Option, latest.tier, want)
		case f.Key == "DataType":
			ok = compare(f.Option, latest.dataType, want)
		case f.Key == "Label":
			ok = p.byLabel(want) != nil
		case f.Key == "Path":
			ok = inPath(p.name, want, f.Option == "Recursive")
		case strings.HasPrefix(f.Key, "tag:"):
			v, has := p.tags[strings.TrimPrefix(f.Key, "tag:")]
			ok = has && compare(f.Option, v, want)
		}
		if ok {
			return true
		}
	}
	return false
}

func compare(option, have, want string) bool {
	switch option {
	case "BeginsWith":
		return strings.HasPrefix(have, want)
	case "Contains":
		return strings.Contains(have, want)
	}
	return have == want
}

func inPath(name, path string, recursive bool) bool {
	prefix := path
	if prefix != "/" {
		prefix += "/"
	}
	rest, ok := strings.CutPrefix(name, prefix)
	return ok && (recursive || !strings.Contains(rest, "/"))
}

// matchVersion is the version of p that satisfies the filters of
// GetParametersByPath, or nil when p does not. Without a Label filter it is
// the latest; with one, the version that has the label.
func matchVersion(p *parameter, fs []parameterFilter) *pversion {
	v := p.latest()
	var rest []parameterFilter
	for _, f := range fs {
		if f.Key != "Label" {
			rest = append(rest, f)
			continue
		}
		v = nil
		for _, label := range f.Values {
			if lv := p.byLabel(label); lv != nil {
				v = lv
				break
			}
		}
		if v == nil {
			return nil
		}
	}
	if !matchesAll(p, rest) {
		return nil
	}
	return v
}
