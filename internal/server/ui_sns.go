package server

import (
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// SNS topics in the panel: a card per topic, and a page with its attributes
// and subscriptions, publishing, subscribing and unsubscribing. Changes go
// through the SNS query API, as a client's would.

type topicSummary struct {
	Name               string
	FIFO               bool
	Confirmed, Pending int
}

type topicInfo struct {
	ARN         string
	FIFO        bool
	Attributes  []attribute
	Policy      string
	Tags        map[string]string
	Queues      []string // the emulator's queues, to subscribe
	Functions   []string // the emulator's Lambda functions, to subscribe
	Subscribers []subscriptionRow
}

type subscriptionRow struct {
	ARN, Protocol, Endpoint string
	Pending, Raw            bool
	FilterPolicy            string
	FilterScope             string
	DeadLetter              string
	// Link is the panel page of the queue or function subscribed, if it is
	// one of the emulator's.
	Link, LinkName string
}

func (s *account) topicSummaries() []topicSummary {
	var out []topicSummary
	for _, arn := range s.topicARNs() {
		attrs, err := s.targets.SNS.TopicAttributes(arn)
		if err != nil {
			continue // deleted since it was listed
		}
		n := func(key string) int { v, _ := strconv.Atoi(attrs[key]); return v }
		out = append(out, topicSummary{
			Name: lastARNPart(arn), FIFO: attrs["FifoTopic"] == "true",
			Confirmed: n("SubscriptionsConfirmed"), Pending: n("SubscriptionsPending"),
		})
	}
	return out
}

func (s *account) topicARNs() []string {
	var all []string
	token := ""
	for {
		arns, next, err := s.targets.SNS.ListTopics(token)
		if err != nil {
			return all
		}
		all = append(all, arns...)
		if next == "" {
			return all
		}
		token = next
	}
}

func (s *account) topicNames() []string {
	var names []string
	for _, arn := range s.topicARNs() {
		names = append(names, lastARNPart(arn))
	}
	return names
}

// topicAttributeLabels are the topic attributes shown in its settings.
var topicAttributeLabels = []struct{ name, label string }{
	{"DisplayName", "Display name"}, {"SubscriptionsConfirmed", "Confirmed subscriptions"},
	{"SubscriptionsPending", "Pending subscriptions"}, {"SubscriptionsDeleted", "Deleted subscriptions"},
	{"ContentBasedDeduplication", "Content-based deduplication"}, {"FifoThroughputScope", "Throughput scope"},
	{"KmsMasterKeyId", "KMS key"}, {"SignatureVersion", "Signature version"}, {"TracingConfig", "Tracing"},
	{"TopicArn", "ARN"},
}

func (s *account) loadTopic(p *detailPage, _ *http.Request) error {
	arn := s.targets.SNS.TopicARN(p.Name)
	attrs, err := s.targets.SNS.TopicAttributes(arn)
	if err != nil {
		return err
	}
	info := &topicInfo{ARN: arn, FIFO: attrs["FifoTopic"] == "true", Policy: attrs["Policy"]}
	kind := "Standard"
	if info.FIFO {
		kind = "FIFO"
	}
	info.Attributes = append(info.Attributes, attribute{"Type", kind})
	for _, a := range topicAttributeLabels {
		if v, ok := attrs[a.name]; ok && v != "" {
			if a.name == "ContentBasedDeduplication" {
				v = yesNo(v)
			}
			info.Attributes = append(info.Attributes, attribute{a.label, v})
		}
	}
	info.Tags, _ = s.targets.SNS.Tags(arn)
	for _, q := range s.queueSummaries() {
		if strings.HasSuffix(q.Name, ".fifo") == info.FIFO {
			info.Queues = append(info.Queues, q.Name)
		}
	}
	info.Functions = s.functionNames()
	subs, err := s.targets.SNS.TopicSubscriptions(arn)
	if err != nil {
		return err
	}
	q := strings.ToLower(p.F.Q)
	matched := 0
	for _, sub := range subs {
		if q != "" && !strings.Contains(strings.ToLower(sub.Protocol+" "+sub.Endpoint), q) {
			continue
		}
		matched++
		row := subscriptionRow{
			ARN: sub.ARN, Protocol: sub.Protocol, Endpoint: sub.Endpoint, Pending: sub.Pending,
			Raw: sub.Attributes["RawMessageDelivery"] == "true", FilterPolicy: sub.Attributes["FilterPolicy"],
			FilterScope: sub.Attributes["FilterPolicyScope"],
		}
		var redrive struct{ DeadLetterTargetArn string } //nolint:revive // the wire name
		if decodeJSON(sub.Attributes["RedrivePolicy"], &redrive) == nil && redrive.DeadLetterTargetArn != "" {
			row.DeadLetter = lastARNPart(redrive.DeadLetterTargetArn)
		}
		switch {
		case sub.Protocol == "sqs" && strings.HasPrefix(sub.Endpoint, s.identity.ARN("sqs", "")):
			row.LinkName = lastARNPart(sub.Endpoint)
			row.Link = "/_stratus/ui/sqs/" + url.PathEscape(row.LinkName)
		case sub.Protocol == "lambda" && strings.HasPrefix(sub.Endpoint, s.identity.ARN("lambda", "function:")):
			row.LinkName = strings.TrimPrefix(sub.Endpoint, s.identity.ARN("lambda", "function:"))
			row.Link = "/_stratus/ui/lambda/" + url.PathEscape(strings.Split(row.LinkName, ":")[0])
		}
		info.Subscribers = append(info.Subscribers, row)
	}
	p.Topic = info
	p.Summary = shown(len(info.Subscribers), matched, "subscription", "subscriptions")
	return nil
}

func (s *account) registerUISNS() {
	s.detail("sns", "topic", "SNS", s.loadTopic)
	t := func(op string, do operation) { s.operation("sns", "topic", "SNS", s.loadTopic, op, do) }
	t("publish", s.opPublish)
	t("subscribe", s.opSubscribe)
	t("unsubscribe", func(p *detailPage, r *http.Request) (string, error) {
		arn := r.FormValue("subscription")
		if !strings.HasPrefix(arn, s.targets.SNS.TopicARN(p.Name)+":") {
			return "", errors.New("that subscription is not one of this topic's")
		}
		_, err := s.callQuery(r.Host, "sns", "Unsubscribe", url.Values{"SubscriptionArn": {arn}})
		return "Unsubscribed " + arn + ".", err
	})
	s.control.HandleFunc("POST /_stratus/ui/create/topic", s.uiAction(func(r *http.Request) (string, error) {
		name := formValue(r, "name")
		attrs := map[string]string{}
		if strings.HasSuffix(name, ".fifo") {
			attrs["FifoTopic"] = "true"
			if r.FormValue("dedup") != "" {
				attrs["ContentBasedDeduplication"] = "true"
			}
		}
		if v := formValue(r, "display"); v != "" {
			attrs["DisplayName"] = v
		}
		params := url.Values{"Name": {name}}
		addEntries(params, "Attributes", "key", "value", attrs)
		_, err := s.callQuery(r.Host, "sns", "CreateTopic", params)
		return "Created topic " + name + ".", err
	}))
	s.deleteResource("sns", func(r *http.Request, name string) error {
		if !s.targets.SNS.TopicExists(s.targets.SNS.TopicARN(name)) {
			return errors.New("topic " + name + " does not exist")
		}
		_, err := s.callQuery(r.Host, "sns", "DeleteTopic", url.Values{"TopicArn": {s.targets.SNS.TopicARN(name)}})
		return err
	})
}

var xmlMessageID = regexp.MustCompile(`<MessageId>([^<]*)</MessageId>`)

func (s *account) opPublish(p *detailPage, r *http.Request) (string, error) {
	params := url.Values{"TopicArn": {s.targets.SNS.TopicARN(p.Name)}, "Message": {r.FormValue("message")}}
	for _, k := range []struct{ form, param string }{{"subject", "Subject"}, {"group", "MessageGroupId"}, {"dedup", "MessageDeduplicationId"}} {
		if v := formValue(r, k.form); v != "" {
			params.Set(k.param, v)
		}
	}
	attrs, err := keyValueLines(r.FormValue("attributes"))
	if err != nil {
		return "", err
	}
	for i, name := range sortedKeys(attrs) {
		prefix := "MessageAttributes.entry." + strconv.Itoa(i+1)
		params.Set(prefix+".Name", name)
		params.Set(prefix+".Value.DataType", "String")
		params.Set(prefix+".Value.StringValue", attrs[name])
	}
	out, err := s.callQuery(r.Host, "sns", "Publish", params)
	if err != nil {
		return "", err
	}
	id := ""
	if m := xmlMessageID.FindSubmatch(out); m != nil {
		id = string(m[1])
	}
	return "Published message " + id + ".", nil
}

func (s *account) opSubscribe(p *detailPage, r *http.Request) (string, error) {
	protocol := r.FormValue("protocol")
	var endpoint, what string
	switch protocol {
	case "sqs":
		what = formValue(r, "queue")
		endpoint = s.identity.ARN("sqs", what)
	case "lambda":
		what = formValue(r, "function")
		endpoint = s.targets.Lambda.FunctionARN(what)
	case "http", "https":
		endpoint = formValue(r, "endpoint")
		what = endpoint
		if strings.HasPrefix(strings.ToLower(endpoint), "https://") {
			protocol = "https"
		} else {
			protocol = "http"
		}
	default:
		return "", errors.New("choose what to subscribe")
	}
	if what == "" {
		return "", errors.New("choose what to subscribe")
	}
	attrs := map[string]string{}
	if r.FormValue("raw") != "" {
		attrs["RawMessageDelivery"] = "true"
	}
	if policy := strings.TrimSpace(r.FormValue("filter")); policy != "" {
		attrs["FilterPolicy"] = policy
		if scope := r.FormValue("scope"); scope != "" {
			attrs["FilterPolicyScope"] = scope
		}
	}
	params := url.Values{"TopicArn": {s.targets.SNS.TopicARN(p.Name)}, "Protocol": {protocol}, "Endpoint": {endpoint}, "ReturnSubscriptionArn": {"true"}}
	addEntries(params, "Attributes", "key", "value", attrs)
	if _, err := s.callQuery(r.Host, "sns", "Subscribe", params); err != nil {
		return "", err
	}
	if protocol == "http" || protocol == "https" {
		return "Subscribed " + what + ": it was sent a confirmation request and stays pending until it confirms.", nil
	}
	return "Subscribed " + what + ".", nil
}

// addEntries adds a map to query parameters the way the query protocol
// spells one: <name>.entry.<n>.<key>=k, <name>.entry.<n>.<value>=v.
func addEntries(params url.Values, name, key, value string, m map[string]string) {
	for i, k := range sortedKeys(m) {
		prefix := name + ".entry." + strconv.Itoa(i+1) + "."
		params.Set(prefix+key, k)
		params.Set(prefix+value, m[k])
	}
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// keyValueLines reads "name=value" lines; blank lines are skipped.
func keyValueLines(text string) (map[string]string, error) {
	out := map[string]string{}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, errors.New("write each attribute as name=value, one per line")
		}
		out[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return out, nil
}
