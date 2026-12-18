package sns

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

const (
	defaultDeliveryPolicy = `{"http":{"defaultHealthyRetryPolicy":{"minDelayTarget":20,"maxDelayTarget":20,` +
		`"numRetries":3,"numMaxDelayRetries":0,"numNoDelayRetries":0,"numMinDelayRetries":0,"backoffFunction":"linear"},` +
		`"disableSubscriptionOverrides":false,"defaultRequestPolicy":{"headerContentType":"text/plain; charset=UTF-8"}}}`

	maxDisplayName = 100
	listPageSize   = 100
)

// topicAttributes are the attributes CreateTopic and SetTopicAttributes take,
// with the check of a value; fifoOnly ones are refused on a standard topic.
var topicAttributes = map[string]struct {
	fifoOnly bool
	check    func(string) bool
}{
	"DisplayName":               {check: func(v string) bool { return len(v) <= maxDisplayName }},
	"Policy":                    {check: isJSONObjectOrEmpty},
	"DeliveryPolicy":            {check: isJSONObjectOrEmpty},
	"KmsMasterKeyId":            {check: func(string) bool { return true }},
	"SignatureVersion":          {check: func(v string) bool { return v == "1" || v == "2" }},
	"TracingConfig":             {check: func(v string) bool { return v == "PassThrough" || v == "Active" }},
	"ContentBasedDeduplication": {fifoOnly: true, check: isBool},
	"FifoThroughputScope":       {fifoOnly: true, check: func(v string) bool { return v == "Topic" || v == "MessageGroup" }},
	"ArchivePolicy":             {fifoOnly: true, check: isJSONObjectOrEmpty},
}

func isBool(v string) bool { return v == "true" || v == "false" }

func isJSONObjectOrEmpty(v string) bool {
	if v == "" {
		return true
	}
	var m map[string]any
	return json.Unmarshal([]byte(v), &m) == nil
}

// checkTopicAttributes validates attributes for a topic of the kind; FifoTopic
// is accepted only by CreateTopic (create).
func checkTopicAttributes(attrs map[string]string, fifo, create bool) error {
	for name, value := range attrs {
		if name == "FifoTopic" && create {
			continue
		}
		spec, ok := topicAttributes[name]
		if !ok {
			return errInvalidParameter("AttributeName")
		}
		if spec.fifoOnly && !fifo {
			return errInvalidParameter("Attributes Reason: " + name + " is only valid for FIFO topics")
		}
		if !spec.check(value) {
			return errInvalidParameter("Attributes Reason: invalid value for " + name)
		}
	}
	return nil
}

// CreateTopic creates a topic and returns its ARN, or returns the ARN of the
// topic of that name when it has these attributes and tags already.
func (s *Service) CreateTopic(name string, attrs, tags map[string]string) (string, error) {
	fifo, err := topicKind(name, attrs)
	if err != nil {
		return "", err
	}
	if err := checkTopicAttributes(attrs, fifo, true); err != nil {
		return "", err
	}
	if err := checkTags(tags); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, ok := s.topics[name]; ok {
		current := s.topicAttributesLocked(t)
		for key, value := range attrs {
			if current[key] != value && !(key == "FifoTopic" && value == "false" && !t.fifo) {
				return "", errInvalidParameter("Attributes Reason: Topic already exists with different attributes")
			}
		}
		if len(tags) > 0 && !maps.Equal(tags, t.tags) {
			return "", errInvalidParameter("Tags Reason: Topic already exists with different tags")
		}
		return t.arn, nil
	}
	t := newTopic(s.TopicARN(name), name, fifo, s.clock.Now())
	for key, value := range attrs {
		if key != "FifoTopic" {
			t.attrs[key] = value
		}
	}
	maps.Copy(t.tags, tags)
	s.topics[name] = t
	return t.arn, nil
}

// DeleteTopic deletes a topic and its subscriptions. A topic that does not
// exist is not an error, as in SNS.
func (s *Service) DeleteTopic(arn string) error {
	name, err := s.topicName(arn)
	if err != nil {
		var apiErr *awsapi.Error
		if errors.As(err, &apiErr) && apiErr.Code == "NotFoundException" {
			return nil
		}
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.topics[name]
	if !ok {
		return nil
	}
	for subARN, sub := range s.subs {
		if sub.topicARN == t.arn {
			delete(s.subs, subARN)
		}
	}
	delete(s.topics, name)
	return nil
}

// TopicExists reports whether the topic with the ARN exists.
func (s *Service) TopicExists(arn string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.topicByARNLocked(arn)
	return err == nil
}

// ListTopics returns a page of topic ARNs in name order, and the token of
// the next page.
func (s *Service) ListTopics(token string) ([]string, string, error) {
	s.mu.Lock()
	arns := make([]string, 0, len(s.topics))
	for _, t := range s.topics {
		arns = append(arns, t.arn)
	}
	s.mu.Unlock()
	slices.Sort(arns)
	return page(arns, func(a string) string { return a }, token)
}

// TopicAttributes returns every attribute of the topic.
func (s *Service) TopicAttributes(arn string) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.topicByARNLocked(arn)
	if err != nil {
		return nil, err
	}
	return s.topicAttributesLocked(t), nil
}

func (s *Service) topicAttributesLocked(t *topic) map[string]string {
	confirmed, pending := 0, 0
	for _, sub := range s.subs {
		if sub.topicARN != t.arn {
			continue
		}
		if sub.pending {
			pending++
		} else {
			confirmed++
		}
	}
	attrs := map[string]string{
		"TopicArn":                t.arn,
		"Owner":                   s.identity.Account,
		"Policy":                  s.defaultPolicy(t.arn),
		"DisplayName":             "",
		"SubscriptionsConfirmed":  strconv.Itoa(confirmed),
		"SubscriptionsPending":    strconv.Itoa(pending),
		"SubscriptionsDeleted":    strconv.Itoa(t.deleted),
		"EffectiveDeliveryPolicy": defaultDeliveryPolicy,
	}
	if t.fifo {
		attrs["FifoTopic"] = "true"
		attrs["ContentBasedDeduplication"] = "false"
		attrs["FifoThroughputScope"] = "Topic"
	}
	for key, value := range t.attrs {
		if value == "" && (key == "Policy" || key == "DeliveryPolicy") {
			continue
		}
		attrs[key] = value
	}
	if p := t.attrs["DeliveryPolicy"]; p != "" {
		attrs["EffectiveDeliveryPolicy"] = p
	}
	return attrs
}

func (s *Service) defaultPolicy(arn string) string {
	policy := map[string]any{
		"Version": "2008-10-17",
		"Id":      "__default_policy_ID",
		"Statement": []any{map[string]any{
			"Sid":       "__default_statement_ID",
			"Effect":    "Allow",
			"Principal": map[string]string{"AWS": "*"},
			"Action": []string{
				"SNS:GetTopicAttributes", "SNS:SetTopicAttributes", "SNS:AddPermission", "SNS:RemovePermission",
				"SNS:DeleteTopic", "SNS:Subscribe", "SNS:ListSubscriptionsByTopic", "SNS:Publish",
			},
			"Resource":  arn,
			"Condition": map[string]any{"StringEquals": map[string]string{"AWS:SourceOwner": s.identity.Account}},
		}},
	}
	out, _ := json.Marshal(policy) // plain maps always marshal
	return string(out)
}

// SetTopicAttribute sets one attribute of the topic.
func (s *Service) SetTopicAttribute(arn, name, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.topicByARNLocked(arn)
	if err != nil {
		return err
	}
	if err := checkTopicAttributes(map[string]string{name: value}, t.fifo, false); err != nil {
		return err
	}
	t.attrs[name] = value
	return nil
}

// contentBasedDedup reports whether a FIFO topic deduplicates by content.
func (t *topic) contentBasedDedup() bool { return t.attrs["ContentBasedDeduplication"] == "true" }

func (t *topic) signatureVersion() string {
	if v := t.attrs["SignatureVersion"]; v != "" {
		return v
	}
	return "1"
}
