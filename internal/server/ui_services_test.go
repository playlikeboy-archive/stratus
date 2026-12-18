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
		enc := json.NewEncoder(w)
		enc.SetEscapeHTML(false) // a hostile name comes back as it is
		_ = enc.Encode(map[string]any{"greeting": "hello " + toString(event["name"])})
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
	"/_stratus/ui/create/function", "/_stratus/ui/lambda/greeter/invoke", "/_stratus/ui/lambda/greeter/publish",
	"/_stratus/ui/lambda/greeter/alias", "/_stratus/ui/lambda/greeter/mapping-state", "/_stratus/ui/lambda/greeter/mapping-delete",
	"/_stratus/ui/lambda/greeter/delete-resource",
	"/_stratus/ui/create/bus", "/_stratus/ui/events/shop/put-event", "/_stratus/ui/events/shop/put-rule",
	"/_stratus/ui/events/shop/rule-state", "/_stratus/ui/events/shop/delete-rule", "/_stratus/ui/events/shop/add-target",
	"/_stratus/ui/events/shop/remove-target", "/_stratus/ui/events/default/fire", "/_stratus/ui/events/shop/delete-resource",
	"/_stratus/ui/create/schedule", "/_stratus/ui/create/schedule-group", "/_stratus/ui/scheduler/default/create-schedule",
	"/_stratus/ui/scheduler/default/schedule-state", "/_stratus/ui/scheduler/default/delete-schedule",
	"/_stratus/ui/scheduler/default/delete-resource",
}

// Names and values a user chose are shown as text, never as markup.
func TestUIServicesEscapeHostileContent(t *testing.T) {
	_, base := newServicesServer(t)
	hostile := `<img src=x onerror=alert(1)>`
	op(t, base, "/_stratus/ui/sns/orders/subscribe", map[string][]string{"protocol": {"http"}, "endpoint": {"http://x/" + hostile}})
	_, page := get(t, base+"/_stratus/ui/sns/orders")
	if strings.Contains(page, hostile) || !strings.Contains(page, "&lt;img src=x onerror=alert(1)&gt;") {
		t.Errorf("the topic page does not escape an endpoint")
	}
	_, body := uiPost(t, base+"/_stratus/ui/lambda/greeter/invoke", map[string][]string{"payload": {`{"name": "` + hostile + `"}`}}, true)
	if strings.Contains(body, hostile) || !strings.Contains(body, "&lt;img") {
		t.Errorf("the invocation result does not escape the payload: %.300s", body)
	}
	op(t, base, "/_stratus/ui/create/function", map[string][]string{"name": {"x"}, "endpoint": {"http://e/" + hostile}})
	if _, page := get(t, base+"/_stratus/ui/lambda/x"); strings.Contains(page, hostile) {
		t.Errorf("the function page does not escape its endpoint")
	}
}

func TestUIFunctionPageAndOperations(t *testing.T) {
	srv, base := newServicesServer(t)
	_, page := get(t, base+"/_stratus/ui/lambda/greeter")
	mustContain(t, "the function page", page, "Endpoint <code>http://127.0.0.1:", "GREETING", "hello", "5 seconds",
		`<a href="/_stratus/ui/sqs/audit">queue audit</a>`, "Enabled", "$LATEST", "Invoke", "Publish a version")

	// An invocation answers with the payload, and a function error with its document.
	code, body := uiPost(t, base+"/_stratus/ui/lambda/greeter/invoke", map[string][]string{"payload": {`{"name": "panel"}`}}, true)
	if code != http.StatusOK || !strings.Contains(body, "Succeeded") || !strings.Contains(body, "hello panel") || !strings.Contains(body, "REPORT RequestId") {
		t.Fatalf("invoke = %d: %.400s", code, body)
	}
	_, body = uiPost(t, base+"/_stratus/ui/lambda/greeter/invoke", map[string][]string{"payload": {`{"fail": true}`}}, true)
	if !strings.Contains(body, "Function error (Unhandled)") || !strings.Contains(body, "asked to fail") {
		t.Errorf("a failing invocation: %.400s", body)
	}
	_, body = uiPost(t, base+"/_stratus/ui/lambda/greeter/invoke", map[string][]string{"payload": {"not json"}}, true)
	if !strings.Contains(body, "Failed:") {
		t.Errorf("a payload that is not JSON should fail: %.300s", body)
	}

	// Versions and aliases, and an invocation through the alias.
	if body := op(t, base, "/_stratus/ui/lambda/greeter/publish", map[string][]string{"description": {"first"}}); !strings.Contains(body, "Published version 1.") {
		t.Fatalf("publish: %.300s", body)
	}
	if body := op(t, base, "/_stratus/ui/lambda/greeter/alias", map[string][]string{"alias": {"live"}, "version": {"1"}}); !strings.Contains(body, "Alias live now points at version 1.") || !strings.Contains(body, "live") {
		t.Fatalf("alias: %.300s", body)
	}
	if _, body := uiPost(t, base+"/_stratus/ui/lambda/greeter/invoke", map[string][]string{"qualifier": {"live"}}, true); !strings.Contains(body, "Version <b>1</b>") {
		t.Errorf("an invocation through the alias did not run version 1: %.300s", body)
	}

	// The event source mapping: disable, enable, delete.
	maps, _ := srv.mappings("greeter")
	if len(maps) != 1 {
		t.Fatalf("greeter has %d mappings", len(maps))
	}
	uuid := maps[0].UUID
	if body := op(t, base, "/_stratus/ui/lambda/greeter/mapping-state", map[string][]string{"uuid": {uuid}, "enabled": {"false"}}); !strings.Contains(body, "Disabled the event source mapping.") || !strings.Contains(body, "Disabled</b>") {
		t.Fatalf("disable: %.300s", body)
	}
	if _, page := get(t, base+"/_stratus/ui/lambda/greeter?status=Enabled"); !strings.Contains(page, "No event source mapping matches.") {
		t.Errorf("a disabled mapping shows under Enabled")
	}
	op(t, base, "/_stratus/ui/lambda/greeter/mapping-state", map[string][]string{"uuid": {uuid}, "enabled": {"true"}})
	if body := op(t, base, "/_stratus/ui/lambda/greeter/mapping-delete", map[string][]string{"uuid": {"not-this-functions"}}); !strings.Contains(body, "Failed: that event source mapping is not one of this function&#39;s") {
		t.Errorf("deleting a mapping of no function should fail: %.200s", body)
	}
	if body := op(t, base, "/_stratus/ui/lambda/greeter/mapping-delete", map[string][]string{"uuid": {uuid}}); !strings.Contains(body, "Deleted the event source mapping.") || !strings.Contains(body, "No event source mappings") {
		t.Fatalf("delete mapping: %.300s", body)
	}
}

func TestUICreatesAndDeletesFunctions(t *testing.T) {
	_, base := newServicesServer(t)
	body := op(t, base, "/_stratus/ui/create/function", map[string][]string{"name": {"echo"}, "endpoint": {"http://127.0.0.1:9"}, "timeout": {"7"}, "environment": {"A=1\nB=two"}})
	if !strings.Contains(body, "Created function echo.") || !strings.Contains(body, `href="/_stratus/ui/lambda/echo"`) {
		t.Fatalf("create: %.300s", body)
	}
	_, page := get(t, base+"/_stratus/ui/lambda/echo")
	mustContain(t, "the new function's page", page, "http://127.0.0.1:9", "7 seconds", "two")
	if body := op(t, base, "/_stratus/ui/create/function", map[string][]string{"name": {"noendpoint"}}); !strings.Contains(body, "Failed: give the function&#39;s endpoint") {
		t.Errorf("a function without an endpoint should fail: %.200s", body)
	}
	code, redirect, _ := uiPostHeaders(t, base+"/_stratus/ui/lambda/echo/delete-resource", nil, "HX-Redirect")
	if code != http.StatusOK || redirect != "/_stratus/ui" {
		t.Fatalf("delete = %d, %q", code, redirect)
	}
	if code, _ := get(t, base+"/_stratus/ui/lambda/echo"); code != http.StatusNotFound {
		t.Errorf("the deleted function's page = %d", code)
	}
}

func TestUIBusPageAndOperations(t *testing.T) {
	srv, base := newServicesServer(t)
	_, page := get(t, base+"/_stratus/ui/events/shop")
	mustContain(t, "the bus page", page, "order-placed", "&#34;OrderPlaced&#34;", `<a href="/_stratus/ui/sqs/audit">queue audit</a>`,
		"Put an event", "Delete shop")

	// A test event reaches the queue, and the panel names the rule that matched.
	code, body := uiPost(t, base+"/_stratus/ui/events/shop/put-event", map[string][]string{
		"source": {"shop"}, "detail_type": {"OrderPlaced"}, "detail": {`{"orderId": "o-1"}`}}, true)
	if code != http.StatusOK || !strings.Contains(body, "<b>1</b> of the bus's rules matched") || !strings.Contains(body, "<b>order-placed</b>") {
		t.Fatalf("put event = %d: %.500s", code, body)
	}
	if _, n, _ := srv.targets.SQS.Peek("audit", "o-1", 10); n != 1 {
		t.Errorf("the event did not reach audit")
	}
	_, body = uiPost(t, base+"/_stratus/ui/events/shop/put-event", map[string][]string{"source": {"other"}, "detail_type": {"X"}}, true)
	if !strings.Contains(body, "No rule of this bus matched the event.") || !strings.Contains(body, "Did not match: order-placed") {
		t.Errorf("an event no rule matches: %.400s", body)
	}
	_, body = uiPost(t, base+"/_stratus/ui/events/shop/put-event", map[string][]string{"source": {"shop"}, "detail_type": {"X"}, "detail": {"[1]"}}, true)
	if !strings.Contains(body, "Failed:") {
		t.Errorf("a detail that is not an object should fail: %.300s", body)
	}

	// A new rule with a pattern, a target added and removed, disabled, deleted.
	body = op(t, base, "/_stratus/ui/events/shop/put-rule", map[string][]string{"rule": {"refunds"}, "pattern": {`{"source": ["refunds"]}`}, "state": {"ENABLED"}})
	if !strings.Contains(body, "Saved rule refunds.") || !strings.Contains(body, "No targets: matching events go nowhere.") {
		t.Fatalf("put rule: %.300s", body)
	}
	body = op(t, base, "/_stratus/ui/events/shop/add-target", map[string][]string{"rule": {"refunds"}, "target": {srv.identity.ARN("sqs", "billing")}, "input_path": {"$.detail"}})
	if !strings.Contains(body, "Added target billing to refunds.") || !strings.Contains(body, "Path <code>$.detail</code>") {
		t.Fatalf("add target: %.300s", body)
	}
	if body := op(t, base, "/_stratus/ui/events/shop/add-target", map[string][]string{"rule": {"refunds"}, "target": {srv.identity.ARN("sqs", "ledger.fifo")}}); !strings.Contains(body, "Failed:") {
		t.Errorf("a FIFO queue target without a group should fail: %.300s", body)
	}
	if body := op(t, base, "/_stratus/ui/events/shop/rule-state", map[string][]string{"rule": {"refunds"}, "enabled": {"false"}}); !strings.Contains(body, "Disabled rule refunds.") {
		t.Fatalf("disable: %.300s", body)
	}
	if _, page := get(t, base+"/_stratus/ui/events/shop?status=DISABLED"); !strings.Contains(page, "refunds") || strings.Contains(page, ">order-placed<") {
		t.Errorf("the state filter does not show only the disabled rule")
	}
	if body := op(t, base, "/_stratus/ui/events/shop/remove-target", map[string][]string{"rule": {"refunds"}, "id": {"billing"}}); !strings.Contains(body, "Removed target billing from refunds.") {
		t.Fatalf("remove target: %.300s", body)
	}
	// A rule with targets is deleted with them.
	if body := op(t, base, "/_stratus/ui/events/shop/delete-rule", map[string][]string{"rule": {"order-placed"}}); !strings.Contains(body, "Deleted rule order-placed.") {
		t.Fatalf("delete rule: %.300s", body)
	}
	if body := op(t, base, "/_stratus/ui/events/shop/put-rule", map[string][]string{"rule": {"tick"}, "schedule": {"rate(1 minute)"}}); !strings.Contains(body, "Failed:") {
		t.Errorf("a schedule on a custom bus should fail: %.300s", body)
	}
}

func TestUIFiresAScheduledRule(t *testing.T) {
	srv, base := newServicesServer(t)
	_, page := get(t, base+"/_stratus/ui/events/default")
	mustContain(t, "the default bus page", page, "nightly", "rate(1 day)", "Fire now")
	if strings.Contains(page, "Delete default") {
		t.Errorf("the default bus offers to be deleted")
	}
	if body := op(t, base, "/_stratus/ui/events/default/fire", map[string][]string{"rule": {"nightly"}}); !strings.Contains(body, "Fired nightly now") {
		t.Fatalf("fire: %.300s", body)
	}
	if _, n, _ := srv.targets.SQS.Peek("billing", "Scheduled Event", 10); n != 1 {
		t.Errorf("the fired rule's event did not reach billing")
	}
	if body := op(t, base, "/_stratus/ui/events/shop/fire", map[string][]string{"rule": {"order-placed"}}); !strings.Contains(body, "Failed: only an enabled scheduled rule") {
		t.Errorf("firing a pattern rule should fail: %.300s", body)
	}
}

func TestUICreatesAndDeletesBuses(t *testing.T) {
	_, base := newServicesServer(t)
	if body := op(t, base, "/_stratus/ui/create/bus", map[string][]string{"name": {"payments"}, "description": {"Money"}}); !strings.Contains(body, "Created bus payments.") || !strings.Contains(body, `href="/_stratus/ui/events/payments"`) {
		t.Fatalf("create: %.300s", body)
	}
	if body := op(t, base, "/_stratus/ui/create/bus", map[string][]string{"name": {"payments"}}); !strings.Contains(body, "Failed:") {
		t.Errorf("creating a bus twice should fail: %.200s", body)
	}
	code, redirect, _ := uiPostHeaders(t, base+"/_stratus/ui/events/payments/delete-resource", nil, "HX-Redirect")
	if code != http.StatusOK || redirect != "/_stratus/ui" {
		t.Fatalf("delete = %d, %q", code, redirect)
	}
	if _, _, body := uiPostHeaders(t, base+"/_stratus/ui/events/default/delete-resource", nil, "HX-Redirect"); !strings.Contains(body, "Failed:") {
		t.Errorf("deleting the default bus should fail: %.200s", body)
	}
}

func TestUISchedules(t *testing.T) {
	srv, base := newServicesServer(t)
	body := op(t, base, "/_stratus/ui/create/schedule-group", map[string][]string{"name": {"reminders"}})
	if !strings.Contains(body, "Created schedule group reminders.") || !strings.Contains(body, `href="/_stratus/ui/scheduler/reminders"`) {
		t.Fatalf("create group: %.300s", body)
	}
	body = op(t, base, "/_stratus/ui/create/schedule", map[string][]string{"group": {"reminders"}, "schedule": {"standup"},
		"expression": {"rate(1 hour)"}, "target": {srv.identity.ARN("sqs", "billing")}, "input": {`{"say": "hi"}`}})
	if !strings.Contains(body, "Created schedule standup in reminders.") {
		t.Fatalf("create schedule: %.300s", body)
	}
	_, page := get(t, base+"/_stratus/ui/scheduler/reminders")
	mustContain(t, "the group page", page, "standup", "rate(1 hour)", `<a href="/_stratus/ui/sqs/billing">queue billing</a>`, "&#34;say&#34;: &#34;hi&#34;", "Delete reminders")
	body = op(t, base, "/_stratus/ui/scheduler/reminders/create-schedule", map[string][]string{"schedule": {"kick"},
		"expression": {"rate(5 minutes)"}, "target": {srv.targets.SFN.StateMachineARN("missing")}, "disabled": {"on"}})
	if !strings.Contains(body, "Created schedule kick in reminders.") || !strings.Contains(body, "Disabled</b>") {
		t.Fatalf("create from the page: %.300s", body)
	}
	if body := op(t, base, "/_stratus/ui/scheduler/reminders/create-schedule", map[string][]string{"schedule": {"bad"}, "expression": {"every day"}, "target": {srv.identity.ARN("sqs", "billing")}}); !strings.Contains(body, "Failed:") {
		t.Errorf("a broken expression should fail: %.300s", body)
	}
	if body := op(t, base, "/_stratus/ui/scheduler/reminders/schedule-state", map[string][]string{"schedule": {"kick"}, "enabled": {"true"}}); !strings.Contains(body, "Enabled schedule kick.") {
		t.Fatalf("enable: %.300s", body)
	}
	if info, _ := srv.schedules.GetSchedule("kick", "reminders"); info.Spec.State != "ENABLED" {
		t.Errorf("kick is %s", info.Spec.State)
	}
	if _, page := get(t, base+"/_stratus/ui/scheduler/reminders?q=stand"); !strings.Contains(page, "1 schedule") {
		t.Errorf("the name search does not find only standup")
	}
	if body := op(t, base, "/_stratus/ui/scheduler/reminders/delete-schedule", map[string][]string{"schedule": {"kick"}}); !strings.Contains(body, "Deleted schedule kick.") {
		t.Fatalf("delete schedule: %.300s", body)
	}
	if _, page := get(t, base+"/_stratus/ui/scheduler/default"); strings.Contains(page, "Delete default") {
		t.Errorf("the default group offers to be deleted")
	}
	code, redirect, _ := uiPostHeaders(t, base+"/_stratus/ui/scheduler/reminders/delete-resource", nil, "HX-Redirect")
	if code != http.StatusOK || redirect != "/_stratus/ui" {
		t.Fatalf("delete group = %d, %q", code, redirect)
	}
	if code, _ := get(t, base+"/_stratus/ui/scheduler/reminders"); code != http.StatusNotFound {
		t.Errorf("the deleted group's page = %d", code)
	}
}
