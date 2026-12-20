package sns

import (
	"errors"
	"maps"
	"strings"
)

// ErrKindMismatch is returned by EnsureTopic for a topic that exists with
// the other kind (standard or FIFO) than its name says.
var ErrKindMismatch = errors.New("the topic exists as the other kind (standard or FIFO)")

// EnsureTopic creates the topic, or gives the topic of that name, as after a
// restore, these attributes. A name ending in .fifo makes a FIFO topic. A
// MaximumMessageSize of "" leaves the topic at the default size.
func (s *Service) EnsureTopic(name string, attrs map[string]string) (string, error) {
	fifo := strings.HasSuffix(name, fifoSuffix)
	create := map[string]string{}
	for key, value := range attrs {
		if key != attrMaxMessageSize || value != "" {
			create[key] = value
		}
	}
	if fifo {
		create["FifoTopic"] = "true"
	}
	if _, err := topicKind(name, create); err != nil {
		return "", err
	}
	if err := checkTopicAttributes(create, fifo, true); err != nil {
		return "", err
	}
	s.mu.Lock()
	t, ok := s.topics[name]
	if ok {
		defer s.mu.Unlock()
		if t.fifo != fifo {
			return "", ErrKindMismatch
		}
		if size, set := create[attrMaxMessageSize]; set {
			if err := s.checkLargeMessagesLocked(t, size); err != nil {
				return "", err
			}
		} else if _, unset := attrs[attrMaxMessageSize]; unset {
			delete(t.attrs, attrMaxMessageSize)
		}
		maps.Copy(t.attrs, create)
		delete(t.attrs, "FifoTopic")
		return t.arn, nil
	}
	s.mu.Unlock()
	return s.CreateTopic(name, create, nil)
}

// EnsureSubscription subscribes the endpoint to the topic, or gives the
// subscription it has these attributes; an attribute set to "" is removed.
// It returns the subscription's ARN. A subscription made this way is
// confirmed at once, whatever its protocol: it is declared, not requested.
func (s *Service) EnsureSubscription(topicARN, protocol, endpoint string, attrs map[string]string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.topicByARNLocked(topicARN)
	if err != nil {
		return "", err
	}
	for _, sub := range s.subsOfLocked(t) {
		if sub.protocol != protocol || sub.endpoint != endpoint {
			continue
		}
		next := *sub
		next.attrs = maps.Clone(sub.attrs)
		for _, name := range attributeOrder(attrs) {
			value := attrs[name]
			if name == attrFilterScope && value == "" {
				next.filterScope = ""
				continue
			}
			if err := s.setSubscriptionAttribute(&next, name, value); err != nil {
				return "", err
			}
		}
		next.pending = false
		*sub = next
		return sub.arn, nil
	}
	create := map[string]string{}
	for name, value := range attrs {
		if value != "" {
			create[name] = value
		}
	}
	arn, _, err := s.subscribeLocked(SubscribeInput{TopicARN: topicARN, Protocol: protocol, Endpoint: endpoint, Attributes: create, ReturnARN: true})
	if err != nil {
		return "", err
	}
	s.subs[arn].pending = false
	return arn, nil
}
