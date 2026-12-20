package sns

import (
	"cmp"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

const (
	protocolSQS   = "sqs"
	protocolHTTP  = "http"
	protocolHTTPS = "https"

	pendingConfirmation  = "pending confirmation" // what Subscribe answers
	listedAsPending      = "PendingConfirmation"  // what the lists show
	scopeMessageBody     = "MessageBody"
	scopeMessageAttrs    = "MessageAttributes"
	attrFilterPolicy     = "FilterPolicy"
	attrFilterScope      = "FilterPolicyScope"
	attrRawDelivery      = "RawMessageDelivery"
	attrRedrivePolicy    = "RedrivePolicy"
	maxSubscriptionAttrs = 256 * 1024
)

// subscriptionAttributes are the attributes Subscribe and
// SetSubscriptionAttributes take.
var subscriptionAttributes = map[string]bool{
	"DeliveryPolicy": true, attrFilterPolicy: true, attrFilterScope: true, attrRawDelivery: true,
	attrRedrivePolicy: true, "SubscriptionRoleArn": true, "ReplayPolicy": true,
}

// SubscribeInput is one Subscribe call.
type SubscribeInput struct {
	TopicARN   string
	Protocol   string
	Endpoint   string
	Attributes map[string]string
	// ReturnARN answers the subscription's ARN even while it waits for
	// confirmation, instead of "pending confirmation".
	ReturnARN bool
	// BaseURL is the address of the emulator as the caller sees it, for the
	// SubscribeURL of a confirmation; empty: DefaultBaseURL.
	BaseURL string
}

// Subscribe subscribes an endpoint to a topic. A queue, or a protocol another
// service registered, is subscribed at once; an HTTP(S) endpoint is sent a
// SubscriptionConfirmation and waits for ConfirmSubscription. Subscribing the
// same endpoint again returns the subscription it has.
func (s *Service) Subscribe(in SubscribeInput) (string, error) {
	s.mu.Lock()
	arn, send, err := s.subscribeLocked(in)
	s.mu.Unlock()
	if send != nil {
		go send()
	}
	return arn, err
}

func (s *Service) subscribeLocked(in SubscribeInput) (string, func(), error) {
	t, err := s.topicByARNLocked(in.TopicARN)
	if err != nil {
		return "", nil, err
	}
	if err := s.checkEndpoint(t, in.Protocol, in.Endpoint); err != nil {
		return "", nil, err
	}
	for _, sub := range s.subs {
		if sub.topicARN != t.arn || sub.protocol != in.Protocol || sub.endpoint != in.Endpoint {
			continue
		}
		current := sub.attributes()
		for name, value := range in.Attributes {
			if current[name] != value {
				return "", nil, errInvalidParameter("Attributes Reason: Subscription already exists with different attributes")
			}
		}
		if !sub.pending {
			return sub.arn, nil, nil
		}
		send := s.confirmationLocked(t, sub, in.BaseURL)
		if in.ReturnARN {
			return sub.arn, send, nil
		}
		return pendingConfirmation, send, nil
	}
	if err := s.checkLargeSubscriptionLocked(t, in.Protocol); err != nil {
		return "", nil, err
	}
	sub := &subscription{
		arn: t.arn + ":" + awsapi.NewID(), topicARN: t.arn, protocol: in.Protocol, endpoint: in.Endpoint,
		owner: s.identity.Account, authenticated: true, attrs: map[string]string{},
	}
	for _, name := range attributeOrder(in.Attributes) {
		if err := s.setSubscriptionAttribute(sub, name, in.Attributes[name]); err != nil {
			return "", nil, err
		}
	}
	s.subSeq++
	sub.seq = s.subSeq
	s.subs[sub.arn] = sub
	if in.Protocol != protocolHTTP && in.Protocol != protocolHTTPS {
		return sub.arn, nil, nil
	}
	sub.pending, sub.authenticated, sub.token = true, false, newToken()
	send := s.confirmationLocked(t, sub, in.BaseURL)
	if in.ReturnARN {
		return sub.arn, send, nil
	}
	return pendingConfirmation, send, nil
}

// attributeOrder names the attributes with FilterPolicyScope first, since
// it decides how FilterPolicy is read.
func attributeOrder(attrs map[string]string) []string {
	names := slices.Sorted(maps.Keys(attrs))
	slices.SortStableFunc(names, func(a, b string) int {
		return cmp.Compare(boolRank(b == attrFilterScope), boolRank(a == attrFilterScope))
	})
	return names
}

func boolRank(b bool) int {
	if b {
		return 1
	}
	return 0
}

func newToken() string {
	var b [64]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// checkEndpoint checks that the topic can deliver to the endpoint with the protocol.
func (s *Service) checkEndpoint(t *topic, protocol, endpoint string) error {
	if protocol == "" {
		return errInvalidParameter("Protocol")
	}
	if endpoint == "" {
		return errInvalidParameter("Endpoint")
	}
	switch protocol {
	case protocolSQS:
		parts := strings.Split(endpoint, ":")
		if len(parts) != 6 || parts[0] != "arn" || parts[2] != "sqs" || parts[5] == "" {
			return errInvalidParameter("SQS endpoint ARN")
		}
		if strings.HasSuffix(parts[5], fifoSuffix) && !t.fifo {
			return errInvalidParameter("Endpoint Reason: FIFO SQS Queues can not be subscribed to standard SNS topics")
		}
		return nil
	case protocolHTTP, protocolHTTPS:
		if t.fifo {
			return errInvalidParameter("Invalid protocol type: " + protocol + " for a FIFO topic")
		}
		if !strings.HasPrefix(strings.ToLower(endpoint), protocol+"://") {
			return errInvalidParameter("Endpoint must match the specified protocol")
		}
		return nil
	}
	if _, ok := s.protocols[protocol]; ok {
		return nil
	}
	return errInvalidParameter("Amazon SNS does not support this protocol string: " + protocol +
		" (stratus delivers to sqs, http, https and the protocols other services of the emulator register)")
}

// setSubscriptionAttribute checks and sets one attribute.
func (s *Service) setSubscriptionAttribute(sub *subscription, name, value string) error {
	if !subscriptionAttributes[name] {
		return errInvalidParameter("AttributeName")
	}
	switch name {
	case attrRawDelivery:
		if !isBool(value) {
			return errInvalidParameter("Attributes Reason: RawMessageDelivery: Invalid value [" + value + "]. Must be true or false.")
		}
		if value == "true" && sub.protocol == "lambda" {
			return errInvalidParameter("Attributes Reason: Delivery protocol [lambda] does not support raw message delivery.")
		}
		sub.raw = value == "true"
	case attrFilterPolicy:
		if value == "" {
			sub.filter, sub.filterJSON = nil, ""
			return nil
		}
		policy, err := parseFilterPolicy(value, sub.filterScope == scopeMessageBody)
		if err != nil {
			return err
		}
		sub.filter, sub.filterJSON = policy, value
	case attrFilterScope:
		if value != scopeMessageAttrs && value != scopeMessageBody {
			return errInvalidParameter("Attributes Reason: FilterPolicyScope: Invalid value [" + value +
				"]. Please use either MessageBody or MessageAttributes")
		}
		if sub.filterJSON != "" {
			policy, err := parseFilterPolicy(sub.filterJSON, value == scopeMessageBody)
			if err != nil {
				return err
			}
			sub.filter = policy
		}
		sub.filterScope = value
	case attrRedrivePolicy:
		if value != "" {
			var policy struct{ DeadLetterTargetArn string } //nolint:revive // the wire name
			if err := json.Unmarshal([]byte(value), &policy); err != nil || !strings.HasPrefix(policy.DeadLetterTargetArn, "arn:aws:sqs:") {
				return errInvalidParameter("RedrivePolicy: deadLetterTargetArn must be the ARN of an SQS queue")
			}
		}
		sub.attrs[name] = value
	default:
		if len(value) > maxSubscriptionAttrs {
			return errInvalidParameter("Attributes Reason: " + name + " is too long")
		}
		if (name == "DeliveryPolicy" || name == "ReplayPolicy") && !isJSONObjectOrEmpty(value) {
			return errInvalidParameter(name + ": not a JSON object")
		}
		sub.attrs[name] = value
	}
	return nil
}

// deadLetterQueue is the ARN of the queue of the subscription's RedrivePolicy.
func (sub *subscription) deadLetterQueue() string {
	var policy struct{ DeadLetterTargetArn string } //nolint:revive // the wire name
	_ = json.Unmarshal([]byte(sub.attrs[attrRedrivePolicy]), &policy)
	return policy.DeadLetterTargetArn
}

// attributes are the subscription's attributes as GetSubscriptionAttributes
// returns them.
func (sub *subscription) attributes() map[string]string {
	attrs := map[string]string{
		"SubscriptionArn":              sub.arn,
		"TopicArn":                     sub.topicARN,
		"Owner":                        sub.owner,
		"Protocol":                     sub.protocol,
		"Endpoint":                     sub.endpoint,
		"ConfirmationWasAuthenticated": strconv.FormatBool(sub.authenticated),
		"PendingConfirmation":          strconv.FormatBool(sub.pending),
		attrRawDelivery:                strconv.FormatBool(sub.raw),
	}
	if sub.filterJSON != "" {
		attrs[attrFilterPolicy] = sub.filterJSON
		attrs[attrFilterScope] = scopeMessageAttrs
	}
	if sub.filterScope != "" {
		attrs[attrFilterScope] = sub.filterScope
	}
	for name, value := range sub.attrs {
		if value != "" {
			attrs[name] = value
		}
	}
	if sub.protocol == protocolHTTP || sub.protocol == protocolHTTPS {
		attrs["EffectiveDeliveryPolicy"] = defaultDeliveryPolicy
		if p := sub.attrs["DeliveryPolicy"]; p != "" {
			attrs["EffectiveDeliveryPolicy"] = p
		}
	}
	return attrs
}

// ConfirmSubscription confirms the subscription of the topic that was sent
// the token. authenticated is AuthenticateOnUnsubscribe: only a signed
// Unsubscribe can then remove it.
func (s *Service) ConfirmSubscription(topicARN, token string, authenticated bool) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.topicByARNLocked(topicARN)
	if err != nil {
		return "", err
	}
	if token == "" {
		return "", errInvalidParameter("Token")
	}
	for _, sub := range s.subs {
		if sub.topicARN == t.arn && sub.token == token {
			if sub.pending {
				sub.pending = false
				sub.authenticated = authenticated
			}
			return sub.arn, nil
		}
	}
	return "", errInvalidParameter("Invalid token")
}

// Unsubscribe deletes a subscription. signed says whether the request was
// signed: a subscription confirmed with AuthenticateOnUnsubscribe cannot be
// removed through its UnsubscribeURL alone. An HTTP(S) endpoint is sent an
// UnsubscribeConfirmation.
func (s *Service) Unsubscribe(arn string, signed bool, baseURL string) error {
	s.mu.Lock()
	sub, ok := s.subs[arn]
	if !ok {
		s.mu.Unlock()
		if strings.Count(arn, ":") != 6 || !strings.HasPrefix(arn, "arn:") {
			return errInvalidParameter("SubscriptionArn")
		}
		return errSubscriptionNotFound()
	}
	if !signed && sub.authenticated && (sub.protocol == protocolHTTP || sub.protocol == protocolHTTPS) {
		s.mu.Unlock()
		return errAuthorization("This subscription can only be removed by a signed Unsubscribe request.")
	}
	delete(s.subs, arn)
	var send func()
	if t, err := s.topicByARNLocked(sub.topicARN); err == nil {
		t.deleted++
		if !sub.pending && (sub.protocol == protocolHTTP || sub.protocol == protocolHTTPS) {
			send = s.unsubscribeConfirmationLocked(t, sub, baseURL)
		}
	}
	s.mu.Unlock()
	if send != nil {
		go send()
	}
	return nil
}

// SubscriptionAttributes returns every attribute of the subscription.
func (s *Service) SubscriptionAttributes(arn string) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subs[arn]
	if !ok {
		return nil, errSubscriptionNotFound()
	}
	return sub.attributes(), nil
}

// SetSubscriptionAttribute sets one attribute of the subscription.
func (s *Service) SetSubscriptionAttribute(arn, name, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subs[arn]
	if !ok {
		return errSubscriptionNotFound()
	}
	// Work on a copy, so that a refused value leaves the subscription as it was.
	next := *sub
	next.attrs = maps.Clone(sub.attrs)
	if err := s.setSubscriptionAttribute(&next, name, value); err != nil {
		return err
	}
	*sub = next
	return nil
}

// SubscriptionEntry is a subscription as the lists show it.
type SubscriptionEntry struct {
	SubscriptionArn string //nolint:revive // the wire name
	Owner           string
	Protocol        string
	Endpoint        string
	TopicArn        string //nolint:revive // the wire name
}

// ListSubscriptions returns a page of the subscriptions of every topic, or of
// one topic when topicARN is not empty, oldest first.
func (s *Service) ListSubscriptions(topicARN, token string) ([]SubscriptionEntry, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if topicARN != "" {
		if _, err := s.topicByARNLocked(topicARN); err != nil {
			return nil, "", err
		}
	}
	subs := make([]*subscription, 0, len(s.subs))
	for _, sub := range s.subs {
		if topicARN == "" || sub.topicARN == topicARN {
			subs = append(subs, sub)
		}
	}
	slices.SortFunc(subs, func(a, b *subscription) int { return cmp.Compare(a.seq, b.seq) })
	subs, next, err := page(subs, func(sub *subscription) string { return fmt.Sprintf("%020d", sub.seq) }, token)
	if err != nil {
		return nil, "", err
	}
	entries := make([]SubscriptionEntry, len(subs))
	for i, sub := range subs {
		arn := sub.arn
		if sub.pending {
			arn = listedAsPending
		}
		entries[i] = SubscriptionEntry{SubscriptionArn: arn, Owner: sub.owner, Protocol: sub.protocol, Endpoint: sub.endpoint, TopicArn: sub.topicARN}
	}
	return entries, next, nil
}
