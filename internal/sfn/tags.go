package sfn

import "sort"

// Tags of state machines and activities, by resource ARN.

// tag is a tag as the API carries it.
type tag struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

const maxTags = 50

func checkTags(tags []tag) error {
	for _, t := range tags {
		if t.Key == "" || len(t.Key) > 128 || len(t.Value) > 256 {
			return errValidation("A tag key must have 1 to 128 characters and a tag value at most 256.")
		}
	}
	return nil
}

func (s *Service) setTagsLocked(arn string, tags []tag) {
	if len(tags) == 0 {
		return
	}
	if s.tags[arn] == nil {
		s.tags[arn] = map[string]string{}
	}
	for _, t := range tags {
		s.tags[arn][t.Key] = t.Value
	}
}

// taggableLocked tells whether the ARN names a state machine or an activity
// that exists.
func (s *Service) taggableLocked(arn string) bool {
	if name, err := s.machineName(arn); err == nil {
		_, ok := s.machines[name]
		return ok
	}
	if name, err := s.activityName(arn); err == nil {
		_, ok := s.activities[name]
		return ok
	}
	return false
}

func (s *Service) tagResource(arn string, tags []tag) error {
	if err := checkTags(tags); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.taggableLocked(arn) {
		return errResourceNotFound(arn)
	}
	merged := map[string]bool{}
	for k := range s.tags[arn] {
		merged[k] = true
	}
	for _, t := range tags {
		merged[t.Key] = true
	}
	if len(merged) > maxTags {
		return errTooManyTags(arn)
	}
	s.setTagsLocked(arn, tags)
	return nil
}

func (s *Service) untagResource(arn string, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.taggableLocked(arn) {
		return errResourceNotFound(arn)
	}
	for _, k := range keys {
		delete(s.tags[arn], k)
	}
	if len(s.tags[arn]) == 0 {
		delete(s.tags, arn)
	}
	return nil
}

func (s *Service) listTags(arn string) ([]tag, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.taggableLocked(arn) {
		return nil, errResourceNotFound(arn)
	}
	out := []tag{}
	for k, v := range s.tags[arn] {
		out = append(out, tag{Key: k, Value: v})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}
