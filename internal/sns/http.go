package sns

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// httpTimeout is how long an HTTP(S) endpoint has to answer, as in SNS.
const httpTimeout = 15 * time.Second

const (
	typeConfirmation   = "SubscriptionConfirmation"
	typeUnsubscribe    = "UnsubscribeConfirmation"
	snsUserAgent       = "Amazon Simple Notification Service Agent"
	httpContentType    = "text/plain; charset=UTF-8"
	headerMessageType  = "x-amz-sns-message-type"
	headerMessageID    = "x-amz-sns-message-id"
	headerTopicARN     = "x-amz-sns-topic-arn"
	headerSubscription = "x-amz-sns-subscription-arn"
	headerRaw          = "x-amz-sns-rawdelivery"
)

// SetHTTPClient replaces the client that delivers to HTTP(S) endpoints, for
// example to trust a test server's certificate. The default one verifies
// certificates against the system's roots, as SNS does, and gives an
// endpoint 15 seconds.
func (s *Service) SetHTTPClient(c *http.Client) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.client = c
}

// postNotification delivers a notification to an HTTP(S) endpoint.
func (s *Service) postNotification(d Delivery) error {
	headers := map[string]string{
		headerMessageType:  d.Type,
		headerMessageID:    d.MessageID,
		headerTopicARN:     d.TopicARN,
		headerSubscription: d.SubscriptionARN,
	}
	if d.Raw {
		headers[headerRaw] = "true"
	}
	return s.post(d.Endpoint, d.render(), headers)
}

// confirmationLocked prepares the SubscriptionConfirmation of a pending
// HTTP(S) subscription, to be sent once the lock is released.
func (s *Service) confirmationLocked(t *topic, sub *subscription, baseURL string) func() {
	n := notice{
		Type: typeConfirmation, MessageID: awsapi.NewID(), Token: sub.token, TopicARN: t.arn,
		Message: "You have chosen to subscribe to the topic " + t.arn +
			".\nTo confirm the subscription, visit the SubscribeURL included in this message.",
		SubscribeURL:     controlURL(baseURL, "ConfirmSubscription", "TopicArn", t.arn, "Token", sub.token),
		Timestamp:        s.clock.Now(),
		SignatureVersion: t.signatureVersion(),
		SigningCertURL:   certURL(baseURL),
	}
	endpoint := sub.endpoint
	return func() { _ = s.post(endpoint, n.json(), n.headers()) }
}

// unsubscribeConfirmationLocked prepares the UnsubscribeConfirmation sent to
// an HTTP(S) endpoint whose subscription was deleted.
func (s *Service) unsubscribeConfirmationLocked(t *topic, sub *subscription, baseURL string) func() {
	token := sub.token
	if token == "" {
		token = newToken()
	}
	n := notice{
		Type: typeUnsubscribe, MessageID: awsapi.NewID(), Token: token, TopicARN: t.arn,
		Message: "You have chosen to deactivate subscription " + sub.arn +
			".\nTo cancel this operation and restore the subscription, visit the SubscribeURL included in this message.",
		SubscribeURL:     controlURL(baseURL, "ConfirmSubscription", "TopicArn", t.arn, "Token", token),
		Timestamp:        s.clock.Now(),
		SignatureVersion: t.signatureVersion(),
		SigningCertURL:   certURL(baseURL),
	}
	endpoint := sub.endpoint
	return func() { _ = s.post(endpoint, n.json(), n.headers()) }
}

// notice is a SubscriptionConfirmation or an UnsubscribeConfirmation.
type notice struct {
	Type, MessageID, Token, TopicARN, Message, SubscribeURL string
	Timestamp                                               time.Time
	SignatureVersion, SigningCertURL                        string
}

func (n notice) json() string {
	ts := n.Timestamp.UTC().Format(timestampFormat)
	var b strings.Builder
	for _, f := range []field{
		{"Message", n.Message}, {"MessageId", n.MessageID}, {"SubscribeURL", n.SubscribeURL},
		{"Timestamp", ts}, {"Token", n.Token}, {"TopicArn", n.TopicARN}, {"Type", n.Type},
	} {
		b.WriteString(f.name + "\n" + f.value + "\n")
	}
	return envelopeJSON([]field{
		{"Type", n.Type}, {"MessageId", n.MessageID}, {"Token", n.Token}, {"TopicArn", n.TopicARN},
		{"Message", n.Message}, {"SubscribeURL", n.SubscribeURL}, {"Timestamp", ts},
		{"SignatureVersion", n.SignatureVersion}, {"Signature", sign(n.SignatureVersion, b.String())},
		{"SigningCertURL", n.SigningCertURL},
	}, nil)
}

func (n notice) headers() map[string]string {
	return map[string]string{headerMessageType: n.Type, headerMessageID: n.MessageID, headerTopicARN: n.TopicARN}
}

// post sends a message to an endpoint; an answer other than 2xx is a failure.
func (s *Service) post(endpoint, body string, headers map[string]string) error {
	s.mu.Lock()
	client := s.client
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), httpTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", httpContentType)
	req.Header.Set("User-Agent", snsUserAgent)
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	resp, err := client.Do(req) //nolint:gosec // delivering to the subscribed endpoint is the point
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return errors.New(fmt.Sprint("sns: the endpoint answered ", resp.StatusCode))
	}
	return nil
}
