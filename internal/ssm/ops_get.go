package ssm

import (
	"encoding/json"
	"fmt"
	"strings"
)

type parameterOut struct {
	Name             string
	Type             string
	Value            string
	Version          int64
	Selector         string `json:",omitempty"`
	LastModifiedDate float64
	ARN              string
	DataType         string
}

func (s *Service) render(p *parameter, v *pversion, selector string, decrypt bool) parameterOut {
	return parameterOut{
		Name: p.name, Type: v.typ, Value: shown(v, decrypt), Version: v.version, Selector: selector,
		LastModifiedDate: epoch(v.modified), ARN: s.arn(p.name), DataType: v.dataType,
	}
}

type getParameterInput struct {
	Name           string
	WithDecryption bool
}

func (s *Service) getParameter(in getParameterInput) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, v, sel, err := s.lookup(in.Name)
	if err != nil {
		return nil, err
	}
	return map[string]any{"Parameter": s.render(p, v, sel, in.WithDecryption)}, nil
}

type getParametersInput struct {
	Names          []string
	WithDecryption bool
}

func (s *Service) getParameters(in getParametersInput) (any, error) {
	if len(in.Names) == 0 {
		return nil, errConstraint("names", "Member must have length greater than or equal to 1")
	}
	if len(in.Names) > 10 {
		return nil, errConstraint("names", "Member must have length less than or equal to 10")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	found := []parameterOut{}
	invalid := []string{}
	seen := map[string]bool{}
	for _, ref := range in.Names {
		if seen[ref] {
			continue
		}
		seen[ref] = true
		p, v, sel, err := s.lookup(ref)
		if err != nil {
			invalid = append(invalid, ref)
			continue
		}
		found = append(found, s.render(p, v, sel, in.WithDecryption))
	}
	return map[string]any{"Parameters": found, "InvalidParameters": invalid}, nil
}

type getByPathInput struct {
	Path             string
	Recursive        bool
	ParameterFilters []parameterFilter
	WithDecryption   bool
	MaxResults       *int
	NextToken        string
}

func (s *Service) getParametersByPath(in getByPathInput) (any, error) {
	if in.Path == "" {
		return nil, errConstraint("path", "Member must have length greater than or equal to 1")
	}
	if err := checkPath(in.Path); err != nil {
		return nil, err
	}
	max := 10
	if in.MaxResults != nil {
		max = *in.MaxResults
		if max < 1 || max > 10 {
			return nil, errConstraint("maxResults", "Member must have value between 1 and 10")
		}
	}
	for _, f := range in.ParameterFilters {
		switch f.Key {
		case "Type", "KeyId", "Label", "Tier", "DataType":
		case "Path", "Name":
			return nil, apiError("InvalidFilterKey", "The filter key "+f.Key+" isn't valid for GetParametersByPath. Use Type, KeyId, Label, Tier or DataType.")
		default:
			return nil, apiError("InvalidFilterKey", "The specified key isn't valid: "+f.Key+".")
		}
	}
	if err := validateFilters(in.ParameterFilters); err != nil {
		return nil, err
	}
	prefix := in.Path
	if prefix != "/" {
		prefix += "/"
	}
	type hit struct {
		p *parameter
		v *pversion
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var hits []hit
	for name, p := range s.params {
		rest, ok := strings.CutPrefix(name, prefix)
		if !ok || (!in.Recursive && strings.Contains(rest, "/")) {
			continue
		}
		if v := matchVersion(p, in.ParameterFilters); v != nil {
			hits = append(hits, hit{p, v})
		}
	}
	page, next, err := pageBy(hits, func(h hit) string { return h.p.name }, max, in.NextToken)
	if err != nil {
		return nil, err
	}
	out := make([]parameterOut, len(page))
	for i, h := range page {
		out[i] = s.render(h.p, h.v, "", in.WithDecryption)
	}
	res := map[string]any{"Parameters": out}
	if next != "" {
		res["NextToken"] = next
	}
	return res, nil
}

func checkPath(path string) error {
	if !strings.HasPrefix(path, "/") {
		return errValidation("The parameter doesn't meet the criteria: a path must begin with a forward slash (/).")
	}
	if path != "/" && strings.HasSuffix(path, "/") {
		return errValidation("The parameter doesn't meet the criteria: a path can't end with a forward slash (/).")
	}
	if strings.Contains(path, "//") {
		return errValidation("The parameter doesn't meet the criteria: a path can't contain an empty level.")
	}
	if !nameChars.MatchString(path) {
		return errValidation("The parameter doesn't meet the criteria: a path can contain only a-zA-Z0-9_.-/.")
	}
	return nil
}

type policyOut struct {
	PolicyText   string
	PolicyType   string
	PolicyStatus string
}

func policiesOf(text string) []policyOut {
	if text == "" {
		return nil
	}
	var docs []json.RawMessage
	if json.Unmarshal([]byte(text), &docs) != nil {
		return nil
	}
	out := make([]policyOut, 0, len(docs))
	for _, d := range docs {
		var head struct{ Type string }
		_ = json.Unmarshal(d, &head)
		out = append(out, policyOut{PolicyText: string(d), PolicyType: head.Type, PolicyStatus: "Finished"})
	}
	return out
}

type metadataOut struct {
	Name             string
	ARN              string
	Type             string
	KeyId            string `json:",omitempty"`
	LastModifiedDate float64
	LastModifiedUser string
	Description      string `json:",omitempty"`
	AllowedPattern   string `json:",omitempty"`
	Version          int64
	Tier             string
	Policies         []policyOut `json:",omitempty"`
	DataType         string
}

type describeInput struct {
	Filters          []legacyFilter
	ParameterFilters []parameterFilter
	Shared           bool
	MaxResults       *int
	NextToken        string
}

type legacyFilter struct {
	Key    string
	Values []string
}

func (s *Service) describeParameters(in describeInput) (any, error) {
	max := 10
	if in.MaxResults != nil {
		max = *in.MaxResults
		if max < 1 || max > 50 {
			return nil, errConstraint("maxResults", "Member must have value between 1 and 50")
		}
	}
	filters := in.ParameterFilters
	for _, f := range in.Filters {
		switch f.Key {
		case "Name", "Type", "KeyId":
		default:
			return nil, apiError("InvalidFilterKey", "The specified key isn't valid: "+f.Key+".")
		}
		filters = append(filters, parameterFilter{Key: f.Key, Option: "Equals", Values: f.Values})
	}
	if err := validateFilters(filters); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var ps []*parameter
	for _, p := range s.params {
		if matchesAll(p, filters) {
			ps = append(ps, p)
		}
	}
	page, next, err := pageBy(ps, func(p *parameter) string { return p.name }, max, in.NextToken)
	if err != nil {
		return nil, err
	}
	out := make([]metadataOut, len(page))
	for i, p := range page {
		v := p.latest()
		out[i] = metadataOut{
			Name: p.name, ARN: s.arn(p.name), Type: v.typ, KeyId: v.keyID, LastModifiedDate: epoch(v.modified),
			LastModifiedUser: s.modifiedBy(), Description: v.description, AllowedPattern: v.allowedPattern,
			Version: v.version, Tier: v.tier, Policies: policiesOf(v.policies), DataType: v.dataType,
		}
	}
	res := map[string]any{"Parameters": out}
	if next != "" {
		res["NextToken"] = next
	}
	return res, nil
}

type historyInput struct {
	Name           string
	WithDecryption bool
	MaxResults     *int
	NextToken      string
}

type historyOut struct {
	Name             string
	Type             string
	KeyId            string `json:",omitempty"`
	LastModifiedDate float64
	LastModifiedUser string
	Description      string `json:",omitempty"`
	Value            string
	AllowedPattern   string `json:",omitempty"`
	Version          int64
	Labels           []string `json:",omitempty"`
	Tier             string
	Policies         []policyOut `json:",omitempty"`
	DataType         string
}

func (s *Service) getParameterHistory(in historyInput) (any, error) {
	max := 50
	if in.MaxResults != nil {
		max = *in.MaxResults
		if max < 1 || max > 50 {
			return nil, errConstraint("maxResults", "Member must have value between 1 and 50")
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.find(in.Name)
	if err != nil {
		return nil, err
	}
	page, next, err := pageBy(append([]*pversion(nil), p.versions...), func(v *pversion) string { return fmt.Sprintf("%020d", v.version) }, max, in.NextToken)
	if err != nil {
		return nil, err
	}
	out := make([]historyOut, len(page))
	for i, v := range page {
		out[i] = historyOut{
			Name: p.name, Type: v.typ, KeyId: v.keyID, LastModifiedDate: epoch(v.modified), LastModifiedUser: s.modifiedBy(),
			Description: v.description, Value: shown(v, in.WithDecryption), AllowedPattern: v.allowedPattern,
			Version: v.version, Labels: v.labels, Tier: v.tier, Policies: policiesOf(v.policies), DataType: v.dataType,
		}
	}
	res := map[string]any{"Parameters": out}
	if next != "" {
		res["NextToken"] = next
	}
	return res, nil
}

type nameInput struct {
	Name string
}

func (s *Service) deleteParameter(in nameInput) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if in.Name == "" {
		return nil, errConstraint("name", "Member must have length greater than or equal to 1")
	}
	if _, ok := s.params[in.Name]; !ok {
		return nil, errParameterNotFound(in.Name)
	}
	delete(s.params, in.Name)
	return empty{}, nil
}

type deleteParametersInput struct {
	Names []string
}

func (s *Service) deleteParameters(in deleteParametersInput) (any, error) {
	if len(in.Names) == 0 {
		return nil, errConstraint("names", "Member must have length greater than or equal to 1")
	}
	if len(in.Names) > 10 {
		return nil, errConstraint("names", "Member must have length less than or equal to 10")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	deleted := []string{}
	invalid := []string{}
	for _, name := range in.Names {
		if _, ok := s.params[name]; ok {
			delete(s.params, name)
			deleted = append(deleted, name)
		} else {
			invalid = append(invalid, name)
		}
	}
	return map[string]any{"DeletedParameters": deleted, "InvalidParameters": invalid}, nil
}
