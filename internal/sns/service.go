// Package sns emulates Amazon SNS topics over the query protocol: standard and
// FIFO topics, subscriptions of SQS queues, HTTP(S) endpoints and protocols
// registered by other services of the emulator, filter policies and the
// message envelope SNS delivers.
package sns

import (
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
)

const (
	fifoSuffix = ".fifo"

	// DefaultBaseURL is the address put in the URLs of a message (SubscribeURL,
	// UnsubscribeURL, SigningCertURL) when no request tells the emulator the
	// host its clients use.
	DefaultBaseURL = "http://localhost:4566"

	// ControlPath is the path, on the emulator's port, of the URLs SNS hands to
	// endpoints: confirming and cancelling a subscription and the signing
	// certificate. They are fetched without signing, so they cannot go through
	// the gateway.
	ControlPath = "/_stratus/sns/"
)

var (
	validTopicName     = regexp.MustCompile(`^[A-Za-z0-9_-]{1,256}$`)
	validFifoTopicName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,251}\.fifo$`)
)

// Service holds every topic and subscription of one emulator.
type Service struct {
	identity awsapi.Identity
	clock    clock.Clock
	// authz is set when IAM enforcement is on; nil checks nothing.
	authz awsapi.Authorizer
	// faults is set when faults can be injected; nil injects none.
	faults awsapi.FaultInjector

	mu        sync.Mutex
	topics    map[string]*topic        // by name
	subs      map[string]*subscription // by ARN
	subSeq    uint64                   // orders subscriptions by creation
	protocols map[string]DeliverFunc   // protocols other services deliver
	client    *http.Client             // for HTTP(S) endpoints
}

type topic struct {
	name      string
	arn       string
	fifo      bool
	createdAt time.Time
	// attrs are the settable attributes as they were set; the others are
	// computed when read.
	attrs   map[string]string
	tags    map[string]string
	deleted int // subscriptions removed, for SubscriptionsDeleted

	sequence uint64 // FIFO topics: the next sequence number, from firstSequence
	dedup    dedupCache
	// order serialises the deliveries of a FIFO topic, so that its queues
	// receive the messages in sequence order; nil on a standard topic.
	order *deliveryOrder
}

type subscription struct {
	seq      uint64
	arn      string
	topicARN string
	protocol string
	endpoint string
	owner    string

	pending       bool
	token         string // the confirmation token of an HTTP(S) subscription
	authenticated bool   // ConfirmationWasAuthenticated
	raw           bool
	filter        *filterPolicy // nil: every message
	filterJSON    string
	filterScope   string            // "" (MessageAttributes) or MessageBody
	attrs         map[string]string // stored as set: DeliveryPolicy, RedrivePolicy, ...
}

func New(identity awsapi.Identity, c clock.Clock) *Service {
	return &Service{
		identity:  identity,
		clock:     c,
		topics:    map[string]*topic{},
		subs:      map[string]*subscription{},
		protocols: map[string]DeliverFunc{},
		client:    &http.Client{Timeout: httpTimeout},
	}
}

func (s *Service) Name() string         { return "sns" }
func (s *Service) TargetPrefix() string { return "" }

// Reset drops every topic and subscription. Registered protocols stay: they
// are wiring, not state.
func (s *Service) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.topics = map[string]*topic{}
	s.subs = map[string]*subscription{}
}

// TopicARN is the ARN of the topic of this name.
func (s *Service) TopicARN(name string) string { return s.identity.ARN("sns", name) }

// topicByARNLocked finds a topic by its ARN.
func (s *Service) topicByARNLocked(arn string) (*topic, error) {
	name, err := s.topicName(arn)
	if err != nil {
		return nil, err
	}
	t, ok := s.topics[name]
	if !ok {
		return nil, errTopicNotFound()
	}
	return t, nil
}

// topicName takes the name out of a topic ARN of this emulator's account and
// region; another account or region has no topics.
func (s *Service) topicName(arn string) (string, error) {
	parts := strings.Split(arn, ":")
	if len(parts) != 6 || parts[0] != "arn" || parts[2] != "sns" || parts[5] == "" {
		return "", errInvalidParameter("TopicArn")
	}
	if parts[3] != s.identity.Region || parts[4] != s.identity.Account {
		return "", errTopicNotFound()
	}
	return parts[5], nil
}

func newTopic(arn, name string, fifo bool, now time.Time) *topic {
	t := &topic{name: name, arn: arn, fifo: fifo, createdAt: now, attrs: map[string]string{}, tags: map[string]string{}}
	if fifo {
		t.order = newDeliveryOrder()
	}
	return t
}

// topicKind checks a name against the FifoTopic attribute.
func topicKind(name string, attrs map[string]string) (bool, error) {
	v, set := attrs["FifoTopic"]
	if set && v != "true" && v != "false" {
		return false, errInvalidParameter("Attributes Reason: FifoTopic must be true or false")
	}
	fifo := v == "true"
	if fifo {
		if !validFifoTopicName.MatchString(name) {
			return false, errInvalidParameter("Fifo Topic names must end with .fifo and must be made up of only " +
				"uppercase and lowercase ASCII letters, numbers, underscores, and hyphens, and must be between 1 and 256 characters long.")
		}
		return true, nil
	}
	if !validTopicName.MatchString(name) {
		return false, errInvalidParameter("Topic Name")
	}
	return false, nil
}
