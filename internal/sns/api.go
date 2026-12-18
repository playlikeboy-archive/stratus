package sns

import (
	"cmp"
	"context"
	"encoding/base64"
	"maps"
	"slices"
	"strings"
)

// DeliverFunc delivers one message to an endpoint of a protocol another
// service of the emulator provides, such as "sqs" or "lambda". It runs before
// Publish returns, without the SNS lock held, so it may call back into SNS.
// An error sends the message to the subscription's dead-letter queue, if its
// RedrivePolicy names one; SNS does not retry.
type DeliverFunc func(ctx context.Context, d Delivery) error

// RegisterProtocol makes fn the delivery of protocol: Subscribe then accepts
// it, a subscription of it is confirmed at once, and each message that
// passes the subscription's filter policy is handed to fn. Registering again
// replaces it. "http" and "https" are SNS's own and cannot be registered.
func (s *Service) RegisterProtocol(protocol string, fn DeliverFunc) {
	if protocol == protocolHTTP || protocol == protocolHTTPS {
		panic("sns: " + protocol + " is delivered by SNS itself")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.protocols[protocol] = fn
}

const (
	maxTags     = 50
	maxTagKey   = 128
	maxTagValue = 256
)

func checkTags(tags map[string]string) error {
	if len(tags) > maxTags {
		return errTagLimitExceeded()
	}
	for key, value := range tags {
		if key == "" || len(key) > maxTagKey || strings.HasPrefix(strings.ToLower(key), "aws:") {
			return errInvalidParameter("Tags Reason: a tag key is 1 to 128 characters and does not start with aws:")
		}
		if len(value) > maxTagValue {
			return errInvalidParameter("Tags Reason: a tag value is at most 256 characters")
		}
	}
	return nil
}

// TagResource adds tags to a topic, replacing the value of a key it has.
func (s *Service) TagResource(arn string, tags map[string]string) error {
	if err := checkTags(tags); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.taggedLocked(arn)
	if err != nil {
		return err
	}
	next := maps.Clone(t.tags)
	maps.Copy(next, tags)
	if len(next) > maxTags {
		return errTagLimitExceeded()
	}
	t.tags = next
	return nil
}

// UntagResource removes the tags of these keys from a topic.
func (s *Service) UntagResource(arn string, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.taggedLocked(arn)
	if err != nil {
		return err
	}
	for _, key := range keys {
		delete(t.tags, key)
	}
	return nil
}

// Tags returns the tags of a topic.
func (s *Service) Tags(arn string) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.taggedLocked(arn)
	if err != nil {
		return nil, err
	}
	return maps.Clone(t.tags), nil
}

// taggedLocked finds the topic a tagging operation names; tags exist on
// topics only.
func (s *Service) taggedLocked(arn string) (*topic, error) {
	name, err := s.topicName(arn)
	if err != nil {
		return nil, errResourceNotFound()
	}
	t, ok := s.topics[name]
	if !ok {
		return nil, errResourceNotFound()
	}
	return t, nil
}

// page returns the items after the one whose key is in the token, at most
// listPageSize of them, and the token of the next page. items are sorted by
// key.
func page[T any](items []T, key func(T) string, token string) ([]T, string, error) {
	start := 0
	if token != "" {
		after, err := base64.RawURLEncoding.DecodeString(token)
		if err != nil {
			return nil, "", errInvalidParameter("NextToken")
		}
		start, _ = slices.BinarySearchFunc(items, string(after), func(item T, target string) int {
			return cmp.Compare(key(item), target)
		})
		for start < len(items) && key(items[start]) <= string(after) {
			start++
		}
	}
	end := min(start+listPageSize, len(items))
	next := ""
	if end < len(items) {
		next = base64.RawURLEncoding.EncodeToString([]byte(key(items[end-1])))
	}
	return items[start:end], next, nil
}

func sortSubscriptions(subs []*subscription) {
	slices.SortFunc(subs, func(a, b *subscription) int { return cmp.Compare(a.seq, b.seq) })
}
