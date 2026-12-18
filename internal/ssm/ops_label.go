package ssm

import (
	"slices"
	"sort"
	"strings"
)

type labelInput struct {
	Name             string
	ParameterVersion *int64
	Labels           []string
}

// validLabel applies the rules of a label: up to 100 of letters, digits,
// period, hyphen and underscore, not starting with a digit, "aws" or "ssm".
func validLabel(label string) bool {
	if len(label) < 1 || len(label) > 100 || !labelChars.MatchString(label) {
		return false
	}
	if label[0] >= '0' && label[0] <= '9' {
		return false
	}
	lower := strings.ToLower(label)
	return !strings.HasPrefix(lower, "aws") && !strings.HasPrefix(lower, "ssm")
}

func (s *Service) labelParameterVersion(in labelInput) (any, error) {
	if len(in.Labels) < 1 || len(in.Labels) > maxLabelsPerVersion {
		return nil, errConstraint("labels", "Member must have length between 1 and 10")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.find(in.Name)
	if err != nil {
		return nil, err
	}
	v := p.latest()
	if in.ParameterVersion != nil {
		if v = p.version(*in.ParameterVersion); v == nil {
			return nil, errVersionNotFound("Systems Manager could not find the version of " + p.name + ". Verify the version and try again.")
		}
	}
	invalid := []string{}
	var valid []string
	for _, l := range in.Labels {
		if validLabel(l) {
			if !slices.Contains(valid, l) {
				valid = append(valid, l)
			}
		} else {
			invalid = append(invalid, l)
		}
	}
	// A label moves from the version that has it; the limit counts what the
	// version keeps and gains.
	gained := 0
	for _, l := range valid {
		if !slices.Contains(v.labels, l) {
			gained++
		}
	}
	if len(v.labels)+gained > maxLabelsPerVersion {
		return nil, apiError("ParameterVersionLabelLimitExceeded",
			"A parameter version can have a maximum of 10 labels. Move one or more labels to another version and try again.")
	}
	for _, l := range valid {
		for _, o := range p.versions {
			o.labels = slices.DeleteFunc(o.labels, func(x string) bool { return x == l })
		}
		v.labels = append(v.labels, l)
	}
	sort.Strings(v.labels)
	return map[string]any{"InvalidLabels": invalid, "ParameterVersion": v.version}, nil
}

func (s *Service) unlabelParameterVersion(in labelInput) (any, error) {
	if len(in.Labels) < 1 || len(in.Labels) > maxLabelsPerVersion {
		return nil, errConstraint("labels", "Member must have length between 1 and 10")
	}
	if in.ParameterVersion == nil {
		return nil, errConstraint("parameterVersion", "Member must not be null")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.find(in.Name)
	if err != nil {
		return nil, err
	}
	v := p.version(*in.ParameterVersion)
	if v == nil {
		return nil, errVersionNotFound("Systems Manager could not find the version of " + p.name + ". Verify the version and try again.")
	}
	removed := []string{}
	invalid := []string{}
	for _, l := range in.Labels {
		if slices.Contains(v.labels, l) {
			v.labels = slices.DeleteFunc(v.labels, func(x string) bool { return x == l })
			removed = append(removed, l)
		} else {
			invalid = append(invalid, l)
		}
	}
	return map[string]any{"RemovedLabels": removed, "InvalidLabels": invalid}, nil
}

// ---- tags ----

type tagsInput struct {
	ResourceType string
	ResourceId   string
	Tags         []tagKV
	TagKeys      []string
}

// taggedParameter resolves the parameter a tagging call names. Only
// parameters can be tagged here.
func (s *Service) taggedParameter(in tagsInput) (*parameter, error) {
	switch in.ResourceType {
	case "Parameter":
	case "":
		return nil, errConstraint("resourceType", "Member must not be null")
	default:
		return nil, apiError("InvalidResourceType", "stratus tags only resources of the type Parameter, not "+in.ResourceType+".")
	}
	if in.ResourceId == "" {
		return nil, errConstraint("resourceId", "Member must have length greater than or equal to 1")
	}
	names, sel, err := s.split(in.ResourceId)
	if err != nil || sel != "" {
		return nil, errInvalidResourceID()
	}
	for _, n := range names {
		if p := s.params[n]; p != nil {
			return p, nil
		}
	}
	return nil, errInvalidResourceID()
}

func (s *Service) addTagsToResource(in tagsInput) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.taggedParameter(in)
	if err != nil {
		return nil, err
	}
	if len(in.Tags) == 0 {
		return nil, errConstraint("tags", "Member must have length greater than or equal to 1")
	}
	if err := mergeTags(p.tags, in.Tags); err != nil {
		return nil, err
	}
	return empty{}, nil
}

func (s *Service) removeTagsFromResource(in tagsInput) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.taggedParameter(in)
	if err != nil {
		return nil, err
	}
	for _, k := range in.TagKeys {
		delete(p.tags, k)
	}
	return empty{}, nil
}

func (s *Service) listTagsForResource(in tagsInput) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.taggedParameter(in)
	if err != nil {
		return nil, err
	}
	return map[string]any{"TagList": tagList(p.tags)}, nil
}
