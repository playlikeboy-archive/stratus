package s3

import "encoding/json"

// TopicNotification sends a bucket's events to an SNS topic, as a
// TopicConfiguration of its notification configuration does.
type TopicNotification struct {
	ID       string
	TopicARN string
	// Events are S3 event types; empty means "s3:ObjectCreated:*".
	Events []string
	// Prefix and Suffix filter the object keys; empty matches every key.
	Prefix string
	Suffix string
}

// SetTopicNotifier sets the function that publishes an S3 event message to
// an SNS topic. It is called outside the service's lock, once per matching
// topic configuration; its error is ignored, as S3 delivers events
// asynchronously.
func (s *Service) SetTopicNotifier(fn func(topicARN, messageBody string) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.topicNotifier = fn
}

// notificationsFromOptions turns the Go API's queue and topic notifications
// into the wire form.
func notificationsFromOptions(opts BucketOptions) (notificationConfiguration, error) {
	cfg, err := notificationsFromQueues(opts.Notifications)
	cfg.EventBridge = eventBridgeConfig(opts)
	if err != nil || len(opts.TopicNotifications) == 0 {
		return cfg, err
	}
	asQueues := make([]QueueNotification, len(opts.TopicNotifications))
	for i, t := range opts.TopicNotifications {
		asQueues[i] = QueueNotification{ID: t.ID, QueueARN: t.TopicARN, Events: t.Events, Prefix: t.Prefix, Suffix: t.Suffix}
	}
	topics, err := notificationsFromQueues(asQueues)
	if err != nil {
		return cfg, err
	}
	for _, t := range topics.Queues {
		t.Topic, t.Queue = t.Queue, ""
		cfg.Topics = append(cfg.Topics, t)
	}
	return cfg, validateNotifications(&cfg)
}

// topicEventsLocked builds the messages for the topics that want an event
// about o; the caller holds s.mu for writing.
func (s *Service) topicEventsLocked(b *bucket, o *object, eventName string, src eventSource) []delivery {
	if s.topicNotifier == nil {
		return nil
	}
	var out []delivery
	for _, t := range b.notifications.Topics {
		if !t.matches(eventName, o.key) {
			continue
		}
		s.sequence++
		body, _ := json.Marshal(s.eventRecord(b, o, eventName, t.ID, src)) // plain structs always marshal
		out = append(out, delivery{queueARN: t.Topic, body: string(body), notifier: s.topicNotifier})
	}
	return out
}
