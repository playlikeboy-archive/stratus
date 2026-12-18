package kinesis

import (
	"encoding/base64"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// maxConsumersPerStream is Kinesis's limit of enhanced fan-out consumers.
const maxConsumersPerStream = 20

var (
	consumerNamePattern = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,128}$`)
	consumerARNPattern  = regexp.MustCompile(`^arn:aws.*:kinesis:.*:\d{12}:.*stream/[a-zA-Z0-9_.-]+/consumer/[a-zA-Z0-9_.-]+:[0-9]+$`)
)

// consumer is an enhanced fan-out consumer of a stream. Its stream's lock
// guards it. It is ACTIVE from the moment it is registered.
type consumer struct {
	name    string
	arn     string
	created time.Time
	tags    map[string]string
	policy  string
	// subs is the latest subscription of each shard, by shard id.
	subs map[string]*subscription
}

// subscription is one SubscribeToShard call of a consumer on a shard.
type subscription struct {
	started time.Time
	// ended is closed when a newer subscription, or the consumer's
	// deregistration, ends this one.
	ended chan struct{}
}

func (c *consumer) endSubscriptions() {
	for id, sub := range c.subs {
		close(sub.ended)
		delete(c.subs, id)
	}
}

// findConsumer is the consumer of the ARN, or nil. The caller holds st.mu.
func (st *stream) findConsumer(arn string) *consumer {
	for _, c := range st.consumers {
		if c.arn == arn {
			return c
		}
	}
	return nil
}

func (st *stream) consumerNamed(name string) *consumer {
	for _, c := range st.consumers {
		if c.name == name {
			return c
		}
	}
	return nil
}

// consumerRef is how the consumer operations name a consumer: by its ARN, or
// by its stream's ARN and its name.
type consumerRef struct {
	StreamARN    string
	ConsumerName string
	ConsumerARN  string
}

// resolveConsumer finds the stream and the consumer of ref. The consumer may
// be deregistered a moment later; callers check again under st.mu.
func (s *Service) resolveConsumer(ref consumerRef) (*stream, string, error) {
	if ref.ConsumerARN != "" {
		name, err := s.streamOfConsumerARN(ref.ConsumerARN)
		if err != nil {
			return nil, "", err
		}
		st, err := s.lookup(name, "")
		if err != nil {
			return nil, "", s.consumerNotFound(ref.ConsumerARN)
		}
		return st, ref.ConsumerARN, nil
	}
	if ref.StreamARN == "" || ref.ConsumerName == "" {
		return nil, "", errInvalidArgument("Either ConsumerARN, or both StreamARN and ConsumerName, must be provided.")
	}
	st, err := s.lookup("", ref.StreamARN)
	if err != nil {
		return nil, "", err
	}
	st.mu.RLock()
	defer st.mu.RUnlock()
	c := st.consumerNamed(ref.ConsumerName)
	if c == nil {
		return nil, "", errNotFound("Consumer " + ref.ConsumerName + " under stream " + st.name + " under account " +
			s.identity.Account + " not found.")
	}
	return st, c.arn, nil
}

// streamOfConsumerARN is the stream name in a consumer ARN of this account
// and region.
func (s *Service) streamOfConsumerARN(arn string) (string, error) {
	if !consumerARNPattern.MatchString(arn) {
		return "", errConstraint("consumerARN", "Member must satisfy regular expression pattern: "+
			"^(arn):aws.*:kinesis:.*:\\d{12}:.*stream\\/[a-zA-Z0-9_.-]+\\/consumer\\/[a-zA-Z0-9_.-]+:[0-9]+")
	}
	rest, ok := strings.CutPrefix(arn, s.identity.ARN("kinesis", "stream/"))
	name, _, found := strings.Cut(rest, "/consumer/")
	if !ok || !found {
		return "", s.consumerNotFound(arn)
	}
	return name, nil
}

func (s *Service) consumerNotFound(arn string) *awsapi.Error {
	return errNotFound("Consumer " + arn + " under account " + s.identity.Account + " not found.")
}

type consumerView struct {
	ConsumerName              string
	ConsumerARN               string
	ConsumerStatus            string
	ConsumerCreationTimestamp float64
}

func (c *consumer) view() consumerView {
	return consumerView{ConsumerName: c.name, ConsumerARN: c.arn, ConsumerStatus: "ACTIVE", ConsumerCreationTimestamp: epoch(c.created)}
}

type registerConsumerInput struct {
	StreamARN    string
	ConsumerName string
	Tags         map[string]string
}

func (s *Service) registerStreamConsumer(in registerConsumerInput) (any, error) {
	if in.StreamARN == "" {
		return nil, errConstraint("streamARN", "Member must not be null")
	}
	if !consumerNamePattern.MatchString(in.ConsumerName) {
		return nil, errConstraint("consumerName", "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+ and have length between 1 and 128")
	}
	if len(in.Tags) > maxTags {
		return nil, errLimitExceeded("A consumer can have at most 50 tags.")
	}
	st, err := s.lookup("", in.StreamARN)
	if err != nil {
		return nil, err
	}
	now := s.clock.Now().Truncate(time.Millisecond)
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.deleted {
		return nil, s.gone(st)
	}
	if st.consumerNamed(in.ConsumerName) != nil {
		return nil, errInUse("Consumer " + in.ConsumerName + " under stream " + st.name + " under account " +
			s.identity.Account + " already exists.")
	}
	if len(st.consumers) >= maxConsumersPerStream {
		return nil, errLimitExceeded("Stream " + st.name + " under account " + s.identity.Account +
			" already has the maximum of 20 registered consumers.")
	}
	c := &consumer{
		name: in.ConsumerName, created: now,
		arn:  st.arn + "/consumer/" + in.ConsumerName + ":" + strconv.FormatInt(now.Unix(), 10),
		subs: map[string]*subscription{},
	}
	if len(in.Tags) > 0 {
		c.tags = map[string]string{}
		for k, v := range in.Tags {
			c.tags[k] = v
		}
	}
	st.consumers = append(st.consumers, c)
	return map[string]any{"Consumer": c.view()}, nil
}

func (s *Service) deregisterStreamConsumer(in consumerRef) (any, error) {
	st, arn, err := s.resolveConsumer(in)
	if err != nil {
		return nil, err
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	for i, c := range st.consumers {
		if c.arn == arn && !st.deleted {
			c.endSubscriptions()
			st.consumers = append(st.consumers[:i:i], st.consumers[i+1:]...)
			return empty{}, nil
		}
	}
	return nil, s.consumerNotFound(arn)
}

func (s *Service) describeStreamConsumer(in consumerRef) (any, error) {
	st, arn, err := s.resolveConsumer(in)
	if err != nil {
		return nil, err
	}
	st.mu.RLock()
	defer st.mu.RUnlock()
	c := st.findConsumer(arn)
	if c == nil || st.deleted {
		return nil, s.consumerNotFound(arn)
	}
	return map[string]any{"ConsumerDescription": struct {
		consumerView
		StreamARN string
	}{c.view(), st.arn}}, nil
}

type listConsumersInput struct {
	StreamARN               string
	MaxResults              *int
	NextToken               string
	StreamCreationTimestamp *float64
}

func (s *Service) listStreamConsumers(in listConsumersInput) (any, error) {
	if in.StreamARN == "" {
		return nil, errConstraint("streamARN", "Member must not be null")
	}
	limit := defaultDescribeLimit
	if in.MaxResults != nil {
		limit = *in.MaxResults
	}
	if limit < 1 || limit > maxListLimit {
		return nil, errConstraint("maxResults", "Member must have value between 1 and 10000")
	}
	from := 0
	if in.NextToken != "" {
		raw, err := base64.RawURLEncoding.DecodeString(in.NextToken)
		n, perr := strconv.Atoi(string(raw))
		if err != nil || perr != nil || n < 0 {
			return nil, errInvalidArgument("Invalid NextToken.")
		}
		from = n
	}
	st, err := s.lookup("", in.StreamARN)
	if err != nil {
		return nil, err
	}
	st.mu.RLock()
	defer st.mu.RUnlock()
	if st.deleted {
		return nil, s.gone(st)
	}
	from = min(from, len(st.consumers))
	end := min(from+limit, len(st.consumers))
	views := make([]consumerView, 0, end-from)
	for _, c := range st.consumers[from:end] {
		views = append(views, c.view())
	}
	out := map[string]any{"Consumers": views}
	if end < len(st.consumers) {
		out["NextToken"] = base64.RawURLEncoding.EncodeToString([]byte(strconv.Itoa(end)))
	}
	return out, nil
}
