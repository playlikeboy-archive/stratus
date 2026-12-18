package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stratus-emulator/stratus/internal/manifest"
)

// servicesManifest declares a resource of every kind the panel shows beyond
// the first five; {{endpoint}} is the address of a function's endpoint.
const servicesManifest = `
sqs:
  queues:
    - name: billing
    - name: audit
    - name: ledger.fifo
      contentBasedDeduplication: true
sns:
  topics:
    - name: orders
      subscriptions:
        - {queue: billing, rawMessageDelivery: true, filterPolicy: {type: [order_placed]}}
    - name: ledger.fifo
      contentBasedDeduplication: true
      subscriptions:
        - {queue: ledger.fifo}
lambda:
  functions:
    - name: greeter
      endpoint: {{endpoint}}
      timeoutSeconds: 5
      environment: {GREETING: hello}
      eventSources:
        - {queue: audit, batchSize: 5}
eventBridge:
  buses:
    - name: shop
      rules:
        - name: order-placed
          eventPattern: {source: [shop], detail-type: [OrderPlaced]}
          targets:
            - {queue: audit}
    - name: default
      rules:
        - name: nightly
          schedule: rate(1 day)
          targets: [{queue: billing}]
secretsManager:
  secrets:
    - name: db/password
      value: hunter2
ssm:
  parameters:
    - name: /app/feature-flag
      value: "on"
    - name: /app/api-key
      value: s3cr3t-key
      type: SecureString
iam:
  policies:
    - name: read-orders
      document: '{"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "dynamodb:GetItem", "Resource": "*"}]}'
  roles:
    - name: worker
      assumeRolePolicy: '{"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"}, "Action": "sts:AssumeRole"}]}'
      managedPolicies: [read-orders]
      policies:
        - name: inline-logs
          document: '{"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "logs:*", "Resource": "*"}]}'
  groups:
    - name: devs
  users:
    - name: ci
      groups: [devs]
`

// newServicesServer starts an emulator with servicesManifest, its function
// backed by a small endpoint that greets whoever the event names and fails
// when asked to.
func newServicesServer(t *testing.T) (*Server, string) {
	t.Helper()
	fn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event map[string]any
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &event)
		if event["fail"] == true {
			_ = json.NewEncoder(w).Encode(map[string]string{"errorType": "Boom", "errorMessage": "asked to fail"})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"greeting": "hello " + toString(event["name"])})
	}))
	t.Cleanup(fn.Close)
	m, err := manifest.Parse([]byte(strings.ReplaceAll(servicesManifest, "{{endpoint}}", fn.URL)))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	srv, err := New(Config{Manifest: m, DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return srv, ts.URL
}

func toString(v any) string {
	s, _ := v.(string)
	return s
}

// mustContain fails for each piece the page lacks.
func mustContain(t *testing.T, what, page string, pieces ...string) {
	t.Helper()
	for _, p := range pieces {
		if !strings.Contains(page, p) {
			t.Errorf("%s lacks %q", what, p)
		}
	}
}

func TestUIOverviewGroupsEveryService(t *testing.T) {
	_, base := newServicesServer(t)
	code, page := get(t, base+"/_stratus/ui")
	if code != http.StatusOK {
		t.Fatalf("overview = %d", code)
	}
	for _, s := range uiServices {
		mustContain(t, "the overview", page, `<section class="service" data-service="`+s.Value+`">`,
			`<button type="button" class="chip" data-service="`+s.Value+`" aria-pressed="true">`)
	}
	mustContain(t, "the overview", page, "/_stratus/ui/overview.js", `name="filter"`,
		`href="/_stratus/ui/sns/orders"`, `href="/_stratus/ui/sns/ledger.fifo"`)
	if code, js := get(t, base+"/_stratus/ui/overview.js"); code != http.StatusOK || !strings.Contains(js, "stratus.hidden") {
		t.Errorf("GET overview.js = %d", code)
	}
}

func TestUITopicPageAndOperations(t *testing.T) {
	srv, base := newServicesServer(t)
	_, page := get(t, base+"/_stratus/ui/sns/orders")
	mustContain(t, "the topic page", page, "Standard", "Confirmed subscriptions", `<a href="/_stratus/ui/sqs/billing">billing</a>`,
		"Raw message", "order_placed", "Publish a message", "Subscribe a queue", "Subscribe an HTTP(S) endpoint", "Subscribe a Lambda function")

	// A message that passes the filter policy reaches the queue, with its attributes.
	body := op(t, base, "/_stratus/ui/sns/orders/publish", map[string][]string{"message": {`{"id": 7}`}, "attributes": {"type=order_placed"}})
	if !strings.Contains(body, "Published message ") || strings.Contains(body, "Failed") {
		t.Fatalf("publish: %.300s", body)
	}
	msgs, n, _ := srv.targets.SQS.Peek("billing", "", 10)
	if n != 1 || msgs[0].Body != `{"id": 7}` || *msgs[0].Attributes["type"].StringValue != "order_placed" {
		t.Fatalf("billing holds %+v", msgs)
	}
	op(t, base, "/_stratus/ui/sns/orders/publish", map[string][]string{"message": {"filtered out"}, "attributes": {"type=other"}})
	if _, n, _ := srv.targets.SQS.Peek("billing", "", 10); n != 1 {
		t.Errorf("a message the filter policy refuses reached the queue")
	}
	if body := op(t, base, "/_stratus/ui/sns/orders/publish", map[string][]string{"message": {"x"}, "attributes": {"no equals sign"}}); !strings.Contains(body, "Failed: write each attribute as name=value") {
		t.Errorf("a broken attribute line should fail: %.200s", body)
	}

	// Subscribe a queue, an HTTP endpoint (pending) and the function.
	body = op(t, base, "/_stratus/ui/sns/orders/subscribe", map[string][]string{"protocol": {"sqs"}, "queue": {"audit"}, "filter": {`{"kind": ["a"]}`}, "scope": {"MessageBody"}})
	if !strings.Contains(body, "Subscribed audit.") || !strings.Contains(body, "message body") {
		t.Fatalf("subscribe a queue: %.300s", body)
	}
	body = op(t, base, "/_stratus/ui/sns/orders/subscribe", map[string][]string{"protocol": {"http"}, "endpoint": {"http://127.0.0.1:9/hook"}})
	if !strings.Contains(body, "stays pending") || !strings.Contains(body, "Pending confirmation") {
		t.Fatalf("subscribe an endpoint: %.300s", body)
	}
	body = op(t, base, "/_stratus/ui/sns/orders/subscribe", map[string][]string{"protocol": {"lambda"}, "function": {"greeter"}})
	if !strings.Contains(body, "Subscribed greeter.") || !strings.Contains(body, `href="/_stratus/ui/lambda/greeter"`) {
		t.Fatalf("subscribe a function: %.300s", body)
	}
	if body := op(t, base, "/_stratus/ui/sns/orders/subscribe", map[string][]string{"protocol": {"sqs"}, "queue": {"audit"}, "filter": {"not json"}}); !strings.Contains(body, "Failed:") {
		t.Errorf("a broken filter policy should fail: %.200s", body)
	}

	// Unsubscribe each, the pending one too.
	subs, _ := srv.targets.SNS.TopicSubscriptions(srv.targets.SNS.TopicARN("orders"))
	if len(subs) != 4 {
		t.Fatalf("orders has %d subscriptions, want 4", len(subs))
	}
	for _, sub := range subs[1:] {
		if body := op(t, base, "/_stratus/ui/sns/orders/unsubscribe", map[string][]string{"subscription": {sub.ARN}}); !strings.Contains(body, "Unsubscribed") || strings.Contains(body, "Failed") {
			t.Errorf("unsubscribe %s: %.300s", sub.Protocol, body)
		}
	}
	if body := op(t, base, "/_stratus/ui/sns/orders/unsubscribe", map[string][]string{"subscription": {"arn:aws:sns:x:y:other:z"}}); !strings.Contains(body, "Failed: that subscription is not one of this topic&#39;s") {
		t.Errorf("unsubscribing another topic's subscription should fail: %.200s", body)
	}
	if _, page := get(t, base+"/_stratus/ui/sns/orders?q=http"); !strings.Contains(page, "No subscription matches.") {
		t.Errorf("the search for http still finds a subscription")
	}
}

func TestUIFIFOTopicPublishesWithAGroup(t *testing.T) {
	srv, base := newServicesServer(t)
	_, page := get(t, base+"/_stratus/ui/sns/ledger.fifo")
	if !strings.Contains(page, "Message group") || strings.Contains(page, "Subscribe an HTTP(S) endpoint") {
		t.Errorf("a FIFO topic's page should ask for a group and offer only queues")
	}
	body := op(t, base, "/_stratus/ui/sns/ledger.fifo/publish", map[string][]string{"message": {"entry"}, "group": {"g1"}})
	if strings.Contains(body, "Failed") {
		t.Fatalf("publish: %.300s", body)
	}
	if msgs, n, _ := srv.targets.SQS.Peek("ledger.fifo", "", 10); n != 1 || msgs[0].GroupID != "g1" {
		t.Errorf("ledger.fifo holds %+v", msgs)
	}
	if body := op(t, base, "/_stratus/ui/sns/ledger.fifo/publish", map[string][]string{"message": {"entry"}}); !strings.Contains(body, "Failed:") {
		t.Errorf("a FIFO publish without a group should fail: %.200s", body)
	}
}

func TestUICreatesAndDeletesTopics(t *testing.T) {
	srv, base := newServicesServer(t)
	body := op(t, base, "/_stratus/ui/create/topic", map[string][]string{"name": {"events.fifo"}, "display": {"Events"}, "dedup": {"on"}})
	if !strings.Contains(body, "Created topic events.fifo.") || !strings.Contains(body, `href="/_stratus/ui/sns/events.fifo"`) {
		t.Fatalf("create: %.300s", body)
	}
	attrs, err := srv.targets.SNS.TopicAttributes(srv.targets.SNS.TopicARN("events.fifo"))
	if err != nil || attrs["ContentBasedDeduplication"] != "true" || attrs["DisplayName"] != "Events" {
		t.Errorf("events.fifo has %v, %v", attrs, err)
	}
	if body := op(t, base, "/_stratus/ui/create/topic", map[string][]string{"name": {"bad name"}}); !strings.Contains(body, "Failed:") {
		t.Errorf("an invalid topic name should fail: %.200s", body)
	}
	code, redirect, _ := uiPostHeaders(t, base+"/_stratus/ui/sns/events.fifo/delete-resource", nil, "HX-Redirect")
	if code != http.StatusOK || redirect != "/_stratus/ui" {
		t.Fatalf("delete = %d, redirect %q", code, redirect)
	}
	if code, _ := get(t, base+"/_stratus/ui/sns/events.fifo"); code != http.StatusNotFound {
		t.Errorf("the deleted topic's page = %d", code)
	}
	if _, _, body := uiPostHeaders(t, base+"/_stratus/ui/sns/missing/delete-resource", nil, "HX-Redirect"); !strings.Contains(body, "Failed:") {
		t.Errorf("deleting a missing topic should fail: %.200s", body)
	}
}

// Every change of the new kinds refuses a request htmx did not make.
func TestUIServiceChangesNeedHTMX(t *testing.T) {
	_, base := newServicesServer(t)
	for _, path := range servicePosts {
		if code, _ := uiPost(t, base+path, nil, false); code != http.StatusForbidden {
			t.Errorf("POST %s without HX-Request = %d, want 403", path, code)
		}
	}
}

// servicePosts are the changes TestUIServiceChangesNeedHTMX checks; each
// service's part of the panel adds its own.
var servicePosts = []string{
	"/_stratus/ui/create/topic", "/_stratus/ui/sns/orders/publish", "/_stratus/ui/sns/orders/subscribe",
	"/_stratus/ui/sns/orders/unsubscribe", "/_stratus/ui/sns/orders/delete-resource",
}

// Names and values a user chose are shown as text, never as markup.
func TestUIServicesEscapeHostileContent(t *testing.T) {
	srv, base := newServicesServer(t)
	hostile := `<img src=x onerror=alert(1)>`
	op(t, base, "/_stratus/ui/sns/orders/subscribe", map[string][]string{"protocol": {"http"}, "endpoint": {"http://x/" + hostile}})
	_, page := get(t, base+"/_stratus/ui/sns/orders")
	if strings.Contains(page, hostile) || !strings.Contains(page, "&lt;img src=x onerror=alert(1)&gt;") {
		t.Errorf("the topic page does not escape an endpoint")
	}
	_ = srv
}
