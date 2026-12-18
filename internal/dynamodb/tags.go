package dynamodb

import (
	"maps"
	"slices"
	"strings"
	"unicode/utf8"
)

const maxTags = 50

type tag struct {
	Key   string
	Value string
}

// tagMap turns the wire list of tags into a map, checking each.
func tagMap(tags []tag) (map[string]string, error) {
	out := make(map[string]string, len(tags))
	for _, t := range tags {
		out[t.Key] = t.Value
	}
	return out, checkTags(out)
}

// checkTags checks tags as DynamoDB does: keys of 1 to 128 characters not
// starting with the reserved "aws:", values of up to 256, at most 50 tags.
func checkTags(tags map[string]string) error {
	if len(tags) > maxTags {
		return errValidation("One or more parameter values were invalid: The number of tags exceeds the "+
			"limit of %d", maxTags)
	}
	for k, v := range tags {
		if n := utf8.RuneCountInString(k); n < 1 || n > 128 {
			return errValidation("1 validation error detected: Value '%s' at 'tags.member.key' failed to "+
				"satisfy constraint: Member must have length less than or equal to 128 and greater than or "+
				"equal to 1", k)
		}
		if utf8.RuneCountInString(v) > 256 {
			return errValidation("1 validation error detected: Value '%s' at 'tags.member.value' failed to "+
				"satisfy constraint: Member must have length less than or equal to 256", v)
		}
		if strings.HasPrefix(k, "aws:") {
			return errValidation("One or more parameter values were invalid: The tag key %s uses the "+
				"reserved prefix aws:", k)
		}
	}
	return nil
}

// taggedTable finds the table of a resource ARN; the caller holds the lock.
// Only tables can be tagged.
func (s *Service) taggedTable(arn string) (*table, error) {
	if arn == "" {
		return nil, errValidation("1 validation error detected: Value null at 'resourceArn' failed to " +
			"satisfy constraint: Member must not be null")
	}
	prefix := s.identity.ARN("dynamodb", "table/")
	name, ok := strings.CutPrefix(arn, prefix)
	if !ok || name == "" || strings.Contains(name, "/") {
		if !strings.HasPrefix(arn, "arn:") {
			return nil, errValidation("Invalid TableArn: Invalid ResourceArn provided as input %s", arn)
		}
		return nil, errResourceNotFound("Requested resource not found: ResourcArn: " + arn + " not found")
	}
	t, ok := s.tables[name]
	if !ok {
		return nil, errResourceNotFound("Requested resource not found: ResourcArn: " + arn + " not found")
	}
	return t, nil
}

type tagResourceInput struct {
	ResourceArn string
	Tags        []tag
}

func (s *Service) tagResourceOp(in tagResourceInput) (any, error) {
	if len(in.Tags) == 0 {
		return nil, errValidation("1 validation error detected: Value null at 'tags' failed to satisfy " +
			"constraint: Member must not be null")
	}
	add, err := tagMap(in.Tags)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.taggedTable(in.ResourceArn)
	if err != nil {
		return nil, err
	}
	merged := maps.Clone(t.tags)
	maps.Copy(merged, add)
	if err := checkTags(merged); err != nil {
		return nil, err
	}
	t.tags = merged
	return empty{}, nil
}

type untagResourceInput struct {
	ResourceArn string
	TagKeys     []string
}

func (s *Service) untagResourceOp(in untagResourceInput) (any, error) {
	if in.TagKeys == nil {
		return nil, errValidation("1 validation error detected: Value null at 'tagKeys' failed to satisfy " +
			"constraint: Member must not be null")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.taggedTable(in.ResourceArn)
	if err != nil {
		return nil, err
	}
	for _, k := range in.TagKeys {
		delete(t.tags, k)
	}
	return empty{}, nil
}

type listTagsOfResourceInput struct {
	ResourceArn string
	NextToken   string
}

type listTagsOfResourceOutput struct {
	Tags []tag
}

// listTagsOfResourceOp lists every tag in one page, by key.
func (s *Service) listTagsOfResourceOp(in listTagsOfResourceInput) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.taggedTable(in.ResourceArn)
	if err != nil {
		return nil, err
	}
	out := listTagsOfResourceOutput{Tags: []tag{}}
	for _, k := range slices.Sorted(maps.Keys(t.tags)) {
		out.Tags = append(out.Tags, tag{Key: k, Value: t.tags[k]})
	}
	return out, nil
}
