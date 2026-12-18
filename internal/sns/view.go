package sns

import (
	"cmp"
	"slices"
)

// SubscriptionView is a subscription as the web panel shows it: unlike the
// lists, it names a subscription that waits for confirmation by its ARN.
type SubscriptionView struct {
	ARN        string
	Protocol   string
	Endpoint   string
	Pending    bool
	Attributes map[string]string // as GetSubscriptionAttributes returns them
}

// TopicSubscriptions returns the subscriptions of a topic, oldest first,
// pending ones included under their own ARN.
func (s *Service) TopicSubscriptions(topicARN string) ([]SubscriptionView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.topicByARNLocked(topicARN); err != nil {
		return nil, err
	}
	var subs []*subscription
	for _, sub := range s.subs {
		if sub.topicARN == topicARN {
			subs = append(subs, sub)
		}
	}
	slices.SortFunc(subs, func(a, b *subscription) int { return cmp.Compare(a.seq, b.seq) })
	out := make([]SubscriptionView, len(subs))
	for i, sub := range subs {
		out[i] = SubscriptionView{ARN: sub.arn, Protocol: sub.protocol, Endpoint: sub.endpoint, Pending: sub.pending, Attributes: sub.attributes()}
	}
	return out, nil
}
