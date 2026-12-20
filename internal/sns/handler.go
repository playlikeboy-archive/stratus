package sns

import (
	"net/http"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// call is one request, as an operation sees it.
type call struct {
	params  params
	baseURL string // the emulator's address as the client used it
	signed  bool   // the request carried a signature
}

type operation func(s *Service, c call) (any, error)

var operations = map[string]operation{
	"CreateTopic":               (*Service).createTopicOp,
	"DeleteTopic":               (*Service).deleteTopicOp,
	"ListTopics":                (*Service).listTopicsOp,
	"GetTopicAttributes":        (*Service).getTopicAttributesOp,
	"SetTopicAttributes":        (*Service).setTopicAttributesOp,
	"Subscribe":                 (*Service).subscribeOp,
	"ConfirmSubscription":       (*Service).confirmSubscriptionOp,
	"Unsubscribe":               (*Service).unsubscribeOp,
	"ListSubscriptions":         (*Service).listSubscriptionsOp,
	"ListSubscriptionsByTopic":  (*Service).listSubscriptionsByTopicOp,
	"GetSubscriptionAttributes": (*Service).getSubscriptionAttributesOp,
	"SetSubscriptionAttributes": (*Service).setSubscriptionAttributesOp,
	"Publish":                   (*Service).publishOp,
	"PublishBatch":              (*Service).publishBatchOp,
	"TagResource":               (*Service).tagResourceOp,
	"UntagResource":             (*Service).untagResourceOp,
	"ListTagsForResource":       (*Service).listTagsForResourceOp,
}

// controlActions are the actions an endpoint may run through the URLs SNS
// gives it, without signing.
var controlActions = map[string]bool{"ConfirmSubscription": true, "Unsubscribe": true}

func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.serve(w, r, false)
}

// ControlHandler serves ControlPath: the SubscribeURL and UnsubscribeURL of
// a message, which an endpoint fetches without signing, and the certificate
// of SigningCertURL.
func (s *Service) ControlHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == ControlPath+certFile {
			w.Header().Set("Content-Type", "application/x-pem-file")
			_, _ = w.Write(SigningCertificate())
			return
		}
		s.serve(w, r, true)
	})
}

func (s *Service) serve(w http.ResponseWriter, r *http.Request, control bool) {
	requestID := w.Header().Get(awsapi.RequestIDHeader)
	if requestID == "" {
		requestID = awsapi.NewID()
		w.Header().Set(awsapi.RequestIDHeader, requestID)
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	if err := r.ParseForm(); err != nil {
		writeError(w, requestID, errInvalidParameter("The request body could not be read or is too large."))
		return
	}
	action := r.Form.Get("Action")
	handle, ok := operations[action]
	if !ok || (control && !controlActions[action]) {
		writeError(w, requestID, errInvalidAction(action))
		return
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if s.authz != nil && !control {
		if err := s.authorize(r, action, params(r.Form)); err != nil {
			writeError(w, requestID, err)
			return
		}
	}
	if s.faults != nil && !control {
		if err := s.fault(r, action, params(r.Form)); err != nil {
			writeError(w, requestID, err)
			return
		}
	}
	signed := r.Header.Get("Authorization") != "" || r.URL.Query().Has("X-Amz-Signature")
	result, err := handle(s, call{params: params(r.Form), baseURL: scheme + "://" + r.Host, signed: signed && !control})
	if err != nil {
		writeError(w, requestID, err)
		return
	}
	writeResult(w, action, requestID, result)
}

func (s *Service) createTopicOp(c call) (any, error) {
	arn, err := s.CreateTopic(c.params.get("Name"), c.params.stringMap("Attributes"), c.params.tags("Tags"))
	if err != nil {
		return nil, err
	}
	return struct{ TopicArn string }{arn}, nil //nolint:revive // the wire name
}

func (s *Service) deleteTopicOp(c call) (any, error) {
	return nil, s.DeleteTopic(c.params.get("TopicArn"))
}

func (s *Service) listTopicsOp(c call) (any, error) {
	arns, next, err := s.ListTopics(c.params.get("NextToken"))
	if err != nil {
		return nil, err
	}
	type member struct{ TopicArn string } //nolint:revive // the wire name
	out := struct {
		Topics    []member `xml:"Topics>member"`
		NextToken string   `xml:",omitempty"`
	}{Topics: make([]member, len(arns)), NextToken: next}
	for i, arn := range arns {
		out.Topics[i].TopicArn = arn
	}
	return out, nil
}

type attributesResult struct {
	Attributes []entry `xml:"Attributes>entry"`
}

func (s *Service) getTopicAttributesOp(c call) (any, error) {
	attrs, err := s.TopicAttributes(c.params.get("TopicArn"))
	if err != nil {
		return nil, err
	}
	return attributesResult{entries(attrs)}, nil
}

func (s *Service) setTopicAttributesOp(c call) (any, error) {
	if !c.params.has("AttributeName") {
		return nil, errInvalidParameter("AttributeName")
	}
	return nil, s.SetTopicAttribute(c.params.get("TopicArn"), c.params.get("AttributeName"), c.params.get("AttributeValue"))
}

type subscriptionARNResult struct {
	SubscriptionArn string //nolint:revive // the wire name
}

func (s *Service) subscribeOp(c call) (any, error) {
	arn, err := s.Subscribe(SubscribeInput{
		TopicARN:   c.params.get("TopicArn"),
		Protocol:   c.params.get("Protocol"),
		Endpoint:   c.params.get("Endpoint"),
		Attributes: c.params.stringMap("Attributes"),
		ReturnARN:  c.params.get("ReturnSubscriptionArn") == "true",
		BaseURL:    c.baseURL,
	})
	if err != nil {
		return nil, err
	}
	return subscriptionARNResult{arn}, nil
}

func (s *Service) confirmSubscriptionOp(c call) (any, error) {
	arn, err := s.ConfirmSubscription(c.params.get("TopicArn"), c.params.get("Token"),
		strings.EqualFold(c.params.get("AuthenticateOnUnsubscribe"), "true"))
	if err != nil {
		return nil, err
	}
	return subscriptionARNResult{arn}, nil
}

func (s *Service) unsubscribeOp(c call) (any, error) {
	return nil, s.Unsubscribe(c.params.get("SubscriptionArn"), c.signed, c.baseURL)
}

type subscriptionsResult struct {
	Subscriptions []SubscriptionEntry `xml:"Subscriptions>member"`
	NextToken     string              `xml:",omitempty"`
}

func (s *Service) listSubscriptionsOp(c call) (any, error) {
	subs, next, err := s.ListSubscriptions("", c.params.get("NextToken"))
	if err != nil {
		return nil, err
	}
	return subscriptionsResult{subs, next}, nil
}

func (s *Service) listSubscriptionsByTopicOp(c call) (any, error) {
	topicARN := c.params.get("TopicArn")
	if topicARN == "" {
		return nil, errInvalidParameter("TopicArn")
	}
	subs, next, err := s.ListSubscriptions(topicARN, c.params.get("NextToken"))
	if err != nil {
		return nil, err
	}
	return subscriptionsResult{subs, next}, nil
}

func (s *Service) getSubscriptionAttributesOp(c call) (any, error) {
	attrs, err := s.SubscriptionAttributes(c.params.get("SubscriptionArn"))
	if err != nil {
		return nil, err
	}
	return attributesResult{entries(attrs)}, nil
}

func (s *Service) setSubscriptionAttributesOp(c call) (any, error) {
	return nil, s.SetSubscriptionAttribute(c.params.get("SubscriptionArn"), c.params.get("AttributeName"), c.params.get("AttributeValue"))
}

// publishInput reads the members of a message, of Publish or of a batch entry.
func publishInput(p params, baseURL string) (PublishInput, error) {
	attrs, err := p.messageAttributes("MessageAttributes")
	if err != nil {
		return PublishInput{}, err
	}
	return PublishInput{
		Message:          p.get("Message"),
		Subject:          p.get("Subject"),
		MessageStructure: p.get("MessageStructure"),
		Attributes:       attrs,
		GroupID:          p.get("MessageGroupId"),
		DeduplicationID:  p.get("MessageDeduplicationId"),
		BaseURL:          baseURL,
	}, nil
}

func (s *Service) publishOp(c call) (any, error) {
	topicARN := c.params.get("TopicArn")
	if target := c.params.get("TargetArn"); target != "" {
		if topicARN != "" {
			return nil, errInvalidParameter("TopicArn Reason: Only one of TopicArn, TargetArn or PhoneNumber may be given")
		}
		topicARN = target
	}
	if c.params.get("PhoneNumber") != "" {
		return nil, errInvalidParameter("PhoneNumber Reason: stratus does not emulate SMS")
	}
	if topicARN == "" {
		return nil, errInvalidParameter("TopicArn or TargetArn Reason: no value for required parameter")
	}
	if strings.Contains(topicARN, ":endpoint/") {
		return nil, errInvalidParameter("TargetArn Reason: stratus does not emulate mobile push endpoints")
	}
	in, err := publishInput(c.params, c.baseURL)
	if err != nil {
		return nil, err
	}
	out, err := s.Publish(topicARN, in)
	if err != nil {
		return nil, err
	}
	return struct {
		MessageId      string //nolint:revive // the wire name
		SequenceNumber string `xml:",omitempty"`
	}{out.MessageID, out.SequenceNumber}, nil
}

func (s *Service) publishBatchOp(c call) (any, error) {
	var entries []BatchEntry
	for _, p := range c.params.members("PublishBatchRequestEntries") {
		in, err := publishInput(p, c.baseURL)
		if err != nil {
			return nil, err
		}
		entries = append(entries, BatchEntry{ID: p.get("Id"), PublishInput: in})
	}
	result, err := s.PublishBatch(c.params.get("TopicArn"), entries)
	if err != nil {
		return nil, err
	}
	type success struct {
		Id             string //nolint:revive // the wire name
		MessageId      string //nolint:revive // the wire name
		SequenceNumber string `xml:",omitempty"`
	}
	type failure struct {
		Id          string //nolint:revive // the wire name
		Code        string
		Message     string
		SenderFault bool
	}
	out := struct {
		Successful []success `xml:"Successful>member"`
		Failed     []failure `xml:"Failed>member"`
	}{}
	for _, r := range result.Successful {
		out.Successful = append(out.Successful, success{r.ID, r.MessageID, r.SequenceNumber})
	}
	for _, f := range result.Failed {
		out.Failed = append(out.Failed, failure{f.ID, f.Code, f.Message, f.SenderFault})
	}
	return out, nil
}

func (s *Service) tagResourceOp(c call) (any, error) {
	return nil, s.TagResource(c.params.get("ResourceArn"), c.params.tags("Tags"))
}

func (s *Service) untagResourceOp(c call) (any, error) {
	return nil, s.UntagResource(c.params.get("ResourceArn"), c.params.list("TagKeys"))
}

func (s *Service) listTagsForResourceOp(c call) (any, error) {
	tags, err := s.Tags(c.params.get("ResourceArn"))
	if err != nil {
		return nil, err
	}
	type tag struct{ Key, Value string }
	out := struct {
		Tags []tag `xml:"Tags>member"`
	}{Tags: []tag{}}
	for _, e := range entries(tags) {
		out.Tags = append(out.Tags, tag{e.Key, e.Value})
	}
	return out, nil
}
