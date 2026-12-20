package sns

import (
	"context"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

const (
	maxSubjectChars = 99
	maxAttrName     = 256
	structureJSON   = "json"
	typeNotify      = "Notification"
)

var (
	validAttributeName = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,256}$`)
	validFifoID        = regexp.MustCompile("^[\\x21-\\x7e]{1,128}$")
)

// MessageAttribute is a message attribute, in its wire form. It has the shape
// of SQS's, so one converts to the other.
type MessageAttribute struct {
	DataType    string  `json:"DataType"`
	StringValue *string `json:"StringValue,omitempty"`
	BinaryValue []byte  `json:"BinaryValue,omitempty"`
}

// PublishInput is one message to publish.
type PublishInput struct {
	Message string
	Subject string
	// MessageStructure "json" makes Message a JSON object with a message per
	// protocol and a "default" one.
	MessageStructure string
	Attributes       map[string]MessageAttribute
	// GroupID is required on a FIFO topic.
	GroupID string
	// DeduplicationID is required on a FIFO topic without content-based
	// deduplication, and refused on a standard topic.
	DeduplicationID string
	// BaseURL is the address of the emulator as the publisher sees it, for the
	// URLs in the message; empty: DefaultBaseURL.
	BaseURL string
}

// PublishOutput describes a published message.
type PublishOutput struct {
	MessageID      string
	SequenceNumber string // FIFO topics only
}

// job is one message for one subscription, prepared under the lock and
// delivered once it is released.
type job struct {
	delivery Delivery
	dlq      string // the subscription's dead-letter queue, if any
}

// Publish publishes a message to the topic with the ARN and delivers it to
// the topic's subscriptions whose filter policy it passes. Queues and the
// protocols of other services receive it before Publish returns; HTTP(S)
// endpoints in the background, as SNS does. A failed delivery never fails the
// publish.
func (s *Service) Publish(topicARN string, in PublishInput) (PublishOutput, error) {
	s.mu.Lock()
	t, err := s.topicByARNLocked(topicARN)
	if err != nil {
		s.mu.Unlock()
		return PublishOutput{}, err
	}
	out, jobs, err := s.publishLocked(t, in)
	if err != nil || jobs == nil {
		s.mu.Unlock()
		return out, err
	}
	ticket := uint64(0)
	if t.order != nil {
		ticket = t.order.ticketLocked()
	}
	order := t.order
	s.mu.Unlock()
	s.dispatch(order, ticket, [][]job{jobs})
	return out, nil
}

// dispatch delivers the jobs, in turn on a FIFO topic.
func (s *Service) dispatch(order *deliveryOrder, ticket uint64, batches [][]job) {
	run := func() {
		for _, jobs := range batches {
			for _, j := range jobs {
				s.deliver(j)
			}
		}
	}
	if order == nil {
		run()
		return
	}
	order.run(ticket, run)
}

// publishLocked checks a message, assigns it its id (and sequence number on
// a FIFO topic) and prepares its deliveries. A duplicate on a FIFO topic is
// answered with the first one's output and delivers nothing (nil jobs).
func (s *Service) publishLocked(t *topic, in PublishInput) (PublishOutput, []job, error) {
	messages, err := checkPublish(t, &in)
	if err != nil {
		return PublishOutput{}, nil, err
	}
	now := s.clock.Now()
	out := PublishOutput{MessageID: awsapi.NewID()}
	var dedupKey string
	if t.fifo {
		dedupKey = in.DeduplicationID
		if t.attrs["FifoThroughputScope"] == "MessageGroup" {
			dedupKey = in.GroupID + "\x00" + dedupKey
		}
		if first, dup := t.dedup.duplicate(dedupKey, now); dup {
			return first, nil, nil
		}
		out.SequenceNumber = t.nextSequence()
		t.dedup.remember(dedupKey, out, now)
	}
	jobs := []job{}
	for _, sub := range s.subsOfLocked(t) {
		if sub.pending {
			continue
		}
		message := messages.forProtocol(sub.protocol)
		if !sub.passes(message, in.Attributes) {
			continue
		}
		jobs = append(jobs, job{
			dlq: sub.deadLetterQueue(),
			delivery: Delivery{
				Type: typeNotify, TopicARN: t.arn, SubscriptionARN: sub.arn, Protocol: sub.protocol,
				Endpoint: sub.endpoint, Raw: sub.raw, MessageID: out.MessageID, Subject: in.Subject,
				Message: message, Attributes: in.Attributes, Timestamp: now,
				GroupID: in.GroupID, DeduplicationID: in.DeduplicationID, SequenceNumber: out.SequenceNumber,
				SignatureVersion: t.signatureVersion(),
				SigningCertURL:   certURL(in.BaseURL),
				UnsubscribeURL:   controlURL(in.BaseURL, "Unsubscribe", "SubscriptionArn", sub.arn),
			},
		})
	}
	return out, jobs, nil
}

// subsOfLocked lists the topic's subscriptions, oldest first.
func (s *Service) subsOfLocked(t *topic) []*subscription {
	var subs []*subscription
	for _, sub := range s.subs {
		if sub.topicARN == t.arn {
			subs = append(subs, sub)
		}
	}
	sortSubscriptions(subs)
	return subs
}

func (sub *subscription) passes(message string, attrs map[string]MessageAttribute) bool {
	if sub.filter == nil {
		return true
	}
	if sub.filterScope == scopeMessageBody {
		return sub.filter.matchBody(message)
	}
	return sub.filter.matchAttributes(attrs)
}

// messageSet is the message of each protocol: one for all, or one per
// protocol with a default.
type messageSet struct {
	fallback    string
	perProtocol map[string]string
}

func (m messageSet) forProtocol(protocol string) string {
	if v, ok := m.perProtocol[protocol]; ok {
		return v
	}
	return m.fallback
}

// checkPublish validates a message against the topic and fills in the
// deduplication id of a topic with content-based deduplication.
func checkPublish(t *topic, in *PublishInput) (messageSet, error) {
	if in.Message == "" {
		return messageSet{}, errInvalidParameter("Empty message")
	}
	if err := checkSubject(in.Subject); err != nil {
		return messageSet{}, err
	}
	if err := checkMessageAttributes(in.Attributes); err != nil {
		return messageSet{}, err
	}
	if messageSize(in.Message, in.Attributes) > t.maxMessageBytes() {
		return messageSet{}, errInvalidParameter("Message too long")
	}
	messages := messageSet{fallback: in.Message}
	switch in.MessageStructure {
	case "":
	case structureJSON:
		var object map[string]any
		if err := json.Unmarshal([]byte(in.Message), &object); err != nil {
			return messageSet{}, errInvalidParameter("Message Structure - JSON message body failed to parse")
		}
		def, ok := object["default"].(string)
		if !ok {
			return messageSet{}, errInvalidParameter("Message Structure - No default entry in JSON message body")
		}
		messages = messageSet{fallback: def, perProtocol: map[string]string{}}
		for protocol, v := range object {
			if text, ok := v.(string); ok && protocol != "default" {
				messages.perProtocol[protocol] = text
			}
		}
	default:
		return messageSet{}, errInvalidParameter("MessageStructure")
	}
	if !t.fifo {
		if in.DeduplicationID != "" {
			return messageSet{}, errInvalidParameter("MessageDeduplicationId Reason: The request includes MessageDeduplicationId parameter that is not valid for this topic type")
		}
		if in.GroupID != "" && !validFifoID.MatchString(in.GroupID) {
			return messageSet{}, errInvalidParameter("MessageGroupId Reason: MessageGroupId can only include alphanumeric and punctuation characters. 1 to 128 in length.")
		}
		return messages, nil
	}
	if in.GroupID == "" {
		return messageSet{}, errInvalidParameter("The MessageGroupId parameter is required for FIFO topics")
	}
	if !validFifoID.MatchString(in.GroupID) {
		return messageSet{}, errInvalidParameter("MessageGroupId Reason: MessageGroupId can only include alphanumeric and punctuation characters. 1 to 128 in length.")
	}
	if in.DeduplicationID == "" {
		if !t.contentBasedDedup() {
			return messageSet{}, errInvalidParameter("The topic should either have ContentBasedDeduplication enabled or MessageDeduplicationId provided explicitly")
		}
		in.DeduplicationID = contentDedupID(in.Message)
	} else if !validFifoID.MatchString(in.DeduplicationID) {
		return messageSet{}, errInvalidParameter("MessageDeduplicationId Reason: MessageDeduplicationId can only include alphanumeric and punctuation characters. 1 to 128 in length.")
	}
	return messages, nil
}

// checkSubject applies SNS's rules for a subject: UTF-8 text with no line
// breaks or control characters, less than 100 characters (not bytes) long.
func checkSubject(subject string) error {
	if !utf8.ValidString(subject) {
		return errInvalidParameter("Subject Reason: must be UTF-8 text")
	}
	if utf8.RuneCountInString(subject) > maxSubjectChars {
		return errInvalidParameter("Subject Reason: must be less than " + strconv.Itoa(maxSubjectChars+1) + " characters long")
	}
	for _, r := range subject {
		if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' {
			return errInvalidParameter("Subject Reason: must not contain line breaks or control characters")
		}
	}
	return nil
}

func checkMessageAttributes(attrs map[string]MessageAttribute) error {
	for name, a := range attrs {
		if !validAttributeName.MatchString(name) || len(name) > maxAttrName || strings.Contains(name, "..") ||
			strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".") ||
			strings.HasPrefix(strings.ToLower(name), "aws.") || strings.HasPrefix(strings.ToLower(name), "amazon.") {
			return errInvalidParameterValue("The message attribute name '" + name + "' is invalid.")
		}
		kind, _, _ := strings.Cut(a.DataType, ".")
		switch kind {
		case "String", "Number":
			if a.StringValue == nil {
				return errInvalidParameterValue("The message attribute '" + name + "' must contain non-empty message attribute value for message attribute type '" + a.DataType + "'.")
			}
		case "Binary":
			if a.BinaryValue == nil {
				return errInvalidParameterValue("The message attribute '" + name + "' must contain non-empty message attribute value for message attribute type '" + a.DataType + "'.")
			}
			continue
		default:
			return errInvalidParameterValue("The message attribute '" + name + "' has an invalid message attribute type, " +
				"the set of supported type prefixes is Binary, Number, and String.")
		}
		value := *a.StringValue
		switch {
		case kind == "Number":
			if _, err := strconv.ParseFloat(value, 64); err != nil {
				return errInvalidParameterValue("Could not cast message attribute '" + name + "' value to number.")
			}
		case a.DataType == "String.Array":
			var items []any
			if err := json.Unmarshal([]byte(value), &items); err != nil {
				return errInvalidParameterValue("The message attribute '" + name + "' with type 'String.Array' must be a valid JSON array.")
			}
			for _, item := range items {
				switch item.(type) {
				case string, float64, bool, nil:
				default:
					return errInvalidParameterValue("The message attribute '" + name + "' with type 'String.Array' may hold only strings, numbers, true, false and null.")
				}
			}
		}
	}
	return nil
}

// messageSize is what counts against the message size limit: the message
// and the names, types and values of its attributes.
func messageSize(message string, attrs map[string]MessageAttribute) int {
	size := len(message)
	for name, a := range attrs {
		size += len(name) + len(a.DataType) + len(a.BinaryValue)
		if a.StringValue != nil {
			size += len(*a.StringValue)
		}
	}
	return size
}

// deliver sends one message to its endpoint; the lock must not be held. A
// failure goes to the subscription's dead-letter queue, if it has one.
func (s *Service) deliver(j job) {
	d := j.delivery
	switch d.Protocol {
	case protocolHTTP, protocolHTTPS:
		go func() {
			if err := s.postNotification(d); err != nil {
				s.deadLetter(j)
			}
		}()
		return
	}
	s.mu.Lock()
	fn := s.protocols[d.Protocol]
	s.mu.Unlock()
	if fn == nil {
		s.deadLetter(j)
		return
	}
	d.Body = d.render()
	if err := fn(context.Background(), d); err != nil {
		s.deadLetter(j)
	}
}

// deadLetter sends a message that could not be delivered to the dead-letter
// queue of its subscription's RedrivePolicy.
func (s *Service) deadLetter(j job) {
	if j.dlq == "" {
		return
	}
	s.mu.Lock()
	fn := s.protocols[protocolSQS]
	s.mu.Unlock()
	if fn == nil {
		return
	}
	d := j.delivery
	d.Body = d.render()
	d.Protocol, d.Endpoint = protocolSQS, j.dlq
	_ = fn(context.Background(), d) // nowhere left to report a failure to
}
