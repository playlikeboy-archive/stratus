package s3

import "encoding/json"

// FunctionNotification sends a bucket's events to a Lambda function, as a
// LambdaFunctionConfiguration of its notification configuration does.
type FunctionNotification struct {
	ID          string
	FunctionARN string
	// Events are S3 event types; empty means "s3:ObjectCreated:*".
	Events []string
	// Prefix and Suffix filter the object keys; empty matches every key.
	Prefix string
	Suffix string
}

// SetFunctionNotifier sets the function that invokes a Lambda function,
// asynchronously, with an S3 event message. It is called outside the
// service's lock, once per matching function configuration; its error is
// ignored, as S3 delivers events asynchronously.
func (s *Service) SetFunctionNotifier(fn func(functionARN, messageBody string) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.functionNotifier = fn
}

// SetFunctionValidator sets the function that tells whether a Lambda
// function exists, which PutBucketNotificationConfiguration checks for each
// function destination.
func (s *Service) SetFunctionValidator(exists func(functionARN string) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.functionExists = exists
}

// notificationsWithFunctions turns the Go API's queue, topic and function
// notifications into the wire form.
func notificationsWithFunctions(opts BucketOptions) (notificationConfiguration, error) {
	cfg, err := notificationsFromOptions(opts)
	if err != nil || len(opts.FunctionNotifications) == 0 {
		return cfg, err
	}
	asQueues := make([]QueueNotification, len(opts.FunctionNotifications))
	for i, f := range opts.FunctionNotifications {
		asQueues[i] = QueueNotification{ID: f.ID, QueueARN: f.FunctionARN, Events: f.Events, Prefix: f.Prefix, Suffix: f.Suffix}
	}
	functions, err := notificationsFromQueues(asQueues)
	if err != nil {
		return cfg, err
	}
	for _, t := range functions.Queues {
		t.CloudFunction, t.Queue = t.Queue, ""
		cfg.Functions = append(cfg.Functions, t)
	}
	return cfg, validateNotifications(&cfg)
}

// functionEventsLocked builds the invocations for the functions that want
// an event about o; the caller holds s.mu for writing.
func (s *Service) functionEventsLocked(b *bucket, o *object, eventName string, src eventSource) []delivery {
	if s.functionNotifier == nil {
		return nil
	}
	var out []delivery
	for _, t := range b.notifications.Functions {
		if !t.matches(eventName, o.key) {
			continue
		}
		s.sequence++
		body, _ := json.Marshal(s.eventRecord(b, o, eventName, t.ID, src)) // plain structs always marshal
		out = append(out, delivery{queueARN: t.CloudFunction, body: string(body), notifier: s.functionNotifier})
	}
	return out
}
