package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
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
    - name: inbox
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
            - {queue: inbox}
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
	"/_stratus/ui/create/secret", "/_stratus/ui/secretsmanager/db%2Fpassword/put-value",
	"/_stratus/ui/secretsmanager/db%2Fpassword/schedule-deletion", "/_stratus/ui/secretsmanager/db%2Fpassword/restore",
	"/_stratus/ui/secretsmanager/db%2Fpassword/reveal", "/_stratus/ui/secretsmanager/db%2Fpassword/delete-resource",
	"/_stratus/ui/create/parameter", "/_stratus/ui/ssm/%2Fapp/put", "/_stratus/ui/ssm/%2Fapp/delete",
	"/_stratus/ui/ssm/%2Fapp/reveal", "/_stratus/ui/ssm/%2Fapp/delete-resource",
	"/_stratus/ui/create/role", "/_stratus/ui/create/user", "/_stratus/ui/create/group", "/_stratus/ui/create/policy",
	"/_stratus/ui/iam/role/worker/attach", "/_stratus/ui/iam/role/worker/detach", "/_stratus/ui/iam/role/worker/delete-resource",
	"/_stratus/ui/iam/user/ci/attach", "/_stratus/ui/iam/user/ci/detach", "/_stratus/ui/iam/user/ci/delete-resource",
	"/_stratus/ui/iam/group/devs/attach", "/_stratus/ui/iam/group/devs/detach", "/_stratus/ui/iam/group/devs/delete-resource",
	"/_stratus/ui/iam/policy/read-orders/put-version", "/_stratus/ui/iam/policy/read-orders/delete-resource",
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
	op(t, base, "/_stratus/ui/create/role", map[string][]string{"name": {"r"}, "description": {hostile},
		"trust": {`{"Version": "2012-10-17", "Statement": [{"Sid": "` + hostile + `", "Effect": "Allow", "Principal": {"Service": "x"}, "Action": "sts:AssumeRole"}]}`}})
	if _, page := get(t, base+"/_stratus/ui/iam/role/r"); strings.Contains(page, hostile) || !strings.Contains(page, "&lt;img") {
		t.Errorf("the role page does not escape its description and trust policy")
	}
}

func TestUIIAMPages(t *testing.T) {
	srv, base := newServicesServer(t)
	keys, err := srv.callQuery("localhost", "iam", "CreateAccessKey", url.Values{"UserName": {"ci"}})
	if err != nil {
		t.Fatal(err)
	}
	secret := regexp.MustCompile(`<SecretAccessKey>([^<]+)</SecretAccessKey>`).FindStringSubmatch(string(keys))[1]

	_, overview := get(t, base+"/_stratus/ui")
	mustContain(t, "the overview", overview, `href="/_stratus/ui/iam/role/worker"`, `href="/_stratus/ui/iam/user/ci"`,
		`href="/_stratus/ui/iam/group/devs"`, `href="/_stratus/ui/iam/policy/read-orders"`, "IAM role", "IAM managed policy")

	code, page := get(t, base+"/_stratus/ui/iam/role/worker")
	if code != http.StatusOK {
		t.Fatalf("the role page = %d", code)
	}
	mustContain(t, "the role page", page, "Trust policy", `&#34;Service&#34;: &#34;lambda.amazonaws.com&#34;`,
		`href="/_stratus/ui/iam/policy/read-orders"`, "inline-logs", `&#34;Action&#34;: &#34;logs:*&#34;`, "Attach a managed policy", "Delete worker")
	_, page = get(t, base+"/_stratus/ui/iam/user/ci")
	mustContain(t, "the user page", page, `href="/_stratus/ui/iam/group/devs"`, "Access keys", "Active")
	if strings.Contains(page, secret) {
		t.Error("the user page shows an access key's secret")
	}
	_, page = get(t, base+"/_stratus/ui/iam/group/devs")
	mustContain(t, "the group page", page, `href="/_stratus/ui/iam/user/ci"`)
	_, page = get(t, base+"/_stratus/ui/iam/policy/read-orders")
	mustContain(t, "the policy page", page, `role <a href="/_stratus/ui/iam/role/worker">worker</a>`, `&#34;dynamodb:GetItem&#34;`, "default")
	if code, _ := get(t, base+"/_stratus/ui/iam/role/nobody"); code != http.StatusNotFound {
		t.Errorf("a missing role's page = %d", code)
	}

	// The filter keeps the policies whose name matches.
	if body := pollBody(t, base+"/_stratus/ui/iam/role/worker?q=inline"); strings.Contains(body, `href="/_stratus/ui/iam/policy/read-orders"`) || !strings.Contains(body, "inline-logs") {
		t.Errorf("the filtered role page: %.400s", body)
	}

	// Attach and detach, a customer policy and an AWS managed one.
	arn := "arn:aws:iam::" + srv.identity.Account + ":policy/read-orders"
	body := op(t, base, "/_stratus/ui/iam/group/devs/attach", map[string][]string{"arn": {arn}})
	if !strings.Contains(body, "Attached read-orders.") || !strings.Contains(body, `href="/_stratus/ui/iam/policy/read-orders"`) {
		t.Fatalf("attach: %.400s", body)
	}
	body = op(t, base, "/_stratus/ui/iam/user/ci/attach", map[string][]string{"other": {"arn:aws:iam::aws:policy/ReadOnlyAccess"}})
	if !strings.Contains(body, "Attached ReadOnlyAccess.") || !strings.Contains(body, "AWS managed") {
		t.Fatalf("attach an AWS managed policy: %.400s", body)
	}
	if body := op(t, base, "/_stratus/ui/iam/user/ci/attach", nil); !strings.Contains(body, "Failed: choose a policy") {
		t.Errorf("attach nothing: %.200s", body)
	}
	body = op(t, base, "/_stratus/ui/iam/group/devs/detach", map[string][]string{"arn": {arn}})
	if !strings.Contains(body, "Detached read-orders.") || strings.Contains(body, `href="/_stratus/ui/iam/policy/read-orders"`) {
		t.Fatalf("detach: %.400s", body)
	}

	// A new version of the policy becomes its default.
	body = op(t, base, "/_stratus/ui/iam/policy/read-orders/put-version", map[string][]string{"document": {`{"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "dynamodb:Query", "Resource": "*"}]}`}})
	if !strings.Contains(body, "Stored version v2 as the default.") || !strings.Contains(body, "dynamodb:Query") {
		t.Fatalf("put version: %.400s", body)
	}
	if body := op(t, base, "/_stratus/ui/iam/policy/read-orders/put-version", map[string][]string{"document": {"not json"}}); !strings.Contains(body, "Failed:") {
		t.Errorf("a malformed document should fail: %.200s", body)
	}

	// Deletes clear what IAM wants gone first.
	for _, target := range []string{"iam/policy/read-orders", "iam/role/worker", "iam/user/ci", "iam/group/devs"} {
		code, redirect, _ := uiPostHeaders(t, base+"/_stratus/ui/"+target+"/delete-resource", nil, "HX-Redirect")
		if code != http.StatusOK || redirect != "/_stratus/ui" {
			t.Fatalf("delete %s = %d, %q", target, code, redirect)
		}
		if code, _ := get(t, base+"/_stratus/ui/"+target); code != http.StatusNotFound {
			t.Errorf("the deleted %s's page = %d", target, code)
		}
	}
}

func TestUICreatesIdentities(t *testing.T) {
	_, base := newServicesServer(t)
	for _, c := range []struct {
		kind string
		form map[string][]string
		want string
	}{
		{"role", map[string][]string{"name": {"deployer"}, "trust": {defaultTrust}, "description": {"Deploys"}}, "Created role deployer."},
		{"user", map[string][]string{"name": {"alice"}}, "Created user alice."},
		{"group", map[string][]string{"name": {"admins"}}, "Created group admins."},
		{"policy", map[string][]string{"name": {"send"}, "document": {defaultPolicy}}, "Created policy send."},
	} {
		body := op(t, base, "/_stratus/ui/create/"+c.kind, c.form)
		if !strings.Contains(body, c.want) {
			t.Errorf("create %s: %.300s", c.kind, body)
		}
		if code, _ := get(t, base+"/_stratus/ui/iam/"+c.kind+"/"+c.form["name"][0]); code != http.StatusOK {
			t.Errorf("the new %s's page = %d", c.kind, code)
		}
	}
	if body := op(t, base, "/_stratus/ui/create/role", map[string][]string{"name": {"bad"}, "trust": {"nope"}}); !strings.Contains(body, "Failed:") {
		t.Errorf("a malformed trust policy should fail: %.200s", body)
	}
	_, page := get(t, base+"/_stratus/ui/create-form?type=role")
	mustContain(t, "the role form", page, "lambda.amazonaws.com", `name="trust"`)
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
	mustContain(t, "the bus page", page, "order-placed", "&#34;OrderPlaced&#34;", `<a href="/_stratus/ui/sqs/inbox">queue inbox</a>`,
		"Put an event", "Delete shop")

	// A test event reaches the queue, and the panel names the rule that matched.
	code, body := uiPost(t, base+"/_stratus/ui/events/shop/put-event", map[string][]string{
		"source": {"shop"}, "detail_type": {"OrderPlaced"}, "detail": {`{"orderId": "o-1"}`}}, true)
	if code != http.StatusOK || !strings.Contains(body, "<b>1</b> of the bus's rules matched") || !strings.Contains(body, "<b>order-placed</b>") {
		t.Fatalf("put event = %d: %.500s", code, body)
	}
	if _, n, _ := srv.targets.SQS.Peek("inbox", "o-1", 10); n != 1 {
		t.Errorf("the event did not reach inbox")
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

// pollBody gets a detail page's refreshed part, as htmx polls it.
func pollBody(t *testing.T, target string) string {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, target, nil)
	req.Header.Set("HX-Request", "true")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b)
}

func TestUISecretValueIsShownOnlyWhenRevealed(t *testing.T) {
	srv, base := newServicesServer(t)
	_, overview := get(t, base+"/_stratus/ui")
	_, resources := get(t, base+"/_stratus/ui/resources")
	_, page := get(t, base+"/_stratus/ui/secretsmanager/db%2Fpassword")
	poll := pollBody(t, base+"/_stratus/ui/secretsmanager/db%2Fpassword")
	for what, text := range map[string]string{"the overview": overview, "the refresh": resources, "the secret page": page, "its poll": poll} {
		if strings.Contains(text, "hunter2") {
			t.Errorf("%s shows the secret's value", what)
		}
	}
	mustContain(t, "the overview", overview, `href="/_stratus/ui/secretsmanager/db%2Fpassword"`)
	mustContain(t, "the secret page", page, "Reveal the current value", "AWSCURRENT", "Store a new value", "Schedule deletion")

	code, body := uiPost(t, base+"/_stratus/ui/secretsmanager/db%2Fpassword/reveal", nil, true)
	if code != http.StatusOK || !strings.Contains(body, "hunter2") {
		t.Fatalf("reveal = %d: %.300s", code, body)
	}
	if code, body := uiPost(t, base+"/_stratus/ui/secretsmanager/db%2Fpassword/reveal", nil, false); code != http.StatusForbidden || strings.Contains(body, "hunter2") {
		t.Errorf("a reveal without HX-Request = %d", code)
	}

	// A new value; the old one stays reachable by its version.
	body = op(t, base, "/_stratus/ui/secretsmanager/db%2Fpassword/put-value", map[string][]string{"value": {"correct-horse"}})
	if !strings.Contains(body, "now AWSCURRENT") || !strings.Contains(body, "AWSPREVIOUS") || strings.Contains(body, "correct-horse") {
		t.Fatalf("put value: %.400s", body)
	}
	if _, body := uiPost(t, base+"/_stratus/ui/secretsmanager/db%2Fpassword/reveal", nil, true); !strings.Contains(body, "correct-horse") {
		t.Errorf("the current value after the put: %.200s", body)
	}
	var versions struct{ Versions []secretVersion }
	_ = srv.secretsCall("ListSecretVersionIds", map[string]string{"SecretId": "db/password"}, &versions)
	for _, v := range versions.Versions {
		if len(v.VersionStages) == 1 && v.VersionStages[0] == "AWSPREVIOUS" {
			if _, body := uiPost(t, base+"/_stratus/ui/secretsmanager/db%2Fpassword/reveal?version="+v.VersionId, nil, true); !strings.Contains(body, "hunter2") {
				t.Errorf("revealing the previous version: %.200s", body)
			}
		}
	}

	// Schedule the deletion, restore, then delete for good.
	body = op(t, base, "/_stratus/ui/secretsmanager/db%2Fpassword/schedule-deletion", map[string][]string{"days": {"7"}})
	if !strings.Contains(body, "Scheduled the deletion in 7 days") {
		t.Fatalf("schedule deletion: %.300s", body)
	}
	if _, page := get(t, base+"/_stratus/ui/secretsmanager/db%2Fpassword"); !strings.Contains(page, "Scheduled for deletion on") || !strings.Contains(page, "Restore the secret") {
		t.Errorf("the page of a secret scheduled for deletion does not say so")
	}
	if body := op(t, base, "/_stratus/ui/secretsmanager/db%2Fpassword/schedule-deletion", map[string][]string{"days": {"3"}}); !strings.Contains(body, "Failed:") {
		t.Errorf("a recovery window of 3 days should fail: %.200s", body)
	}
	if body := op(t, base, "/_stratus/ui/secretsmanager/db%2Fpassword/restore", nil); !strings.Contains(body, "Restored the secret.") {
		t.Fatalf("restore: %.300s", body)
	}
	code, redirect, _ := uiPostHeaders(t, base+"/_stratus/ui/secretsmanager/db%2Fpassword/delete-resource", nil, "HX-Redirect")
	if code != http.StatusOK || redirect != "/_stratus/ui" {
		t.Fatalf("delete = %d, %q", code, redirect)
	}
	if code, _ := get(t, base+"/_stratus/ui/secretsmanager/db%2Fpassword"); code != http.StatusNotFound {
		t.Errorf("the deleted secret's page = %d", code)
	}
}

func TestUICreatesSecrets(t *testing.T) {
	_, base := newServicesServer(t)
	body := op(t, base, "/_stratus/ui/create/secret", map[string][]string{"name": {"api/token"}, "value": {"t0ps3cret"}, "description": {"The API token"}})
	if !strings.Contains(body, "Created secret api/token.") || strings.Contains(body, "t0ps3cret") {
		t.Fatalf("create: %.300s", body)
	}
	if body := op(t, base, "/_stratus/ui/create/secret", map[string][]string{"name": {"api/token"}, "value": {"x"}}); !strings.Contains(body, "Failed:") {
		t.Errorf("creating a secret twice should fail: %.200s", body)
	}
}

func TestUIParameters(t *testing.T) {
	_, base := newServicesServer(t)
	_, overview := get(t, base+"/_stratus/ui")
	mustContain(t, "the overview", overview, `href="/_stratus/ui/ssm/%2Fapp"`, "<b>1</b> secure")
	if strings.Contains(overview, "s3cr3t-key") {
		t.Errorf("the overview shows a SecureString")
	}
	_, page := get(t, base+"/_stratus/ui/ssm/%2Fapp")
	mustContain(t, "the path page", page, "/app/feature-flag", "/app/api-key", "SecureString", "<pre>on</pre>", "History · 1 versions")
	if strings.Contains(page, "s3cr3t-key") || strings.Contains(pollBody(t, base+"/_stratus/ui/ssm/%2Fapp"), "s3cr3t-key") {
		t.Errorf("the path page shows a SecureString's value")
	}
	if _, page := get(t, base+"/_stratus/ui/ssm/%2Fapp?prefix=%2Fapp%2Ffeature"); !strings.Contains(page, "showing 1 of 2 parameters") {
		t.Errorf("the prefix search does not find only the feature flag")
	}

	// A new version, its history, a SecureString revealed by version.
	body := op(t, base, "/_stratus/ui/ssm/%2Fapp/put", map[string][]string{"parameter": {"/app/feature-flag"}, "value": {"off"}, "type": {"String"}})
	if !strings.Contains(body, "Stored /app/feature-flag, version 2.") || !strings.Contains(body, "History · 2 versions") {
		t.Fatalf("put: %.300s", body)
	}
	op(t, base, "/_stratus/ui/ssm/%2Fapp/put", map[string][]string{"parameter": {"/app/api-key"}, "value": {"rotated"}, "type": {"SecureString"}})
	if body := pollBody(t, base+"/_stratus/ui/ssm/%2Fapp"); strings.Contains(body, "rotated") || strings.Contains(body, "s3cr3t-key") {
		t.Errorf("the history shows a SecureString's value")
	}
	if _, body := uiPost(t, base+"/_stratus/ui/ssm/%2Fapp/reveal?parameter=%2Fapp%2Fapi-key&version=1", nil, true); !strings.Contains(body, "s3cr3t-key") {
		t.Errorf("revealing version 1: %.200s", body)
	}
	if _, body := uiPost(t, base+"/_stratus/ui/ssm/%2Fapp/reveal?parameter=%2Fapp%2Fapi-key", nil, true); !strings.Contains(body, "rotated") {
		t.Errorf("revealing the current value: %.200s", body)
	}
	if code, _ := uiPost(t, base+"/_stratus/ui/ssm/%2Fapp/reveal?parameter=%2Fapp%2Fapi-key", nil, false); code != http.StatusForbidden {
		t.Errorf("a reveal without HX-Request = %d", code)
	}
	if _, body := uiPost(t, base+"/_stratus/ui/ssm/%2Fother/reveal?parameter=%2Fapp%2Fapi-key", nil, true); strings.Contains(body, "rotated") {
		t.Errorf("a reveal through another path's page shows the value")
	}
	if body := op(t, base, "/_stratus/ui/ssm/%2Fapp/put", map[string][]string{"parameter": {"/elsewhere/x"}, "value": {"1"}}); !strings.Contains(body, "Failed: that parameter is not under /app") {
		t.Errorf("a put outside the path: %.200s", body)
	}
	if body := op(t, base, "/_stratus/ui/ssm/%2Fapp/delete", map[string][]string{"parameter": {"/app/feature-flag"}}); !strings.Contains(body, "Deleted /app/feature-flag.") || !strings.Contains(body, "1 parameter") {
		t.Fatalf("delete: %.300s", body)
	}

	// Create from the overview, then delete the whole path.
	if body := op(t, base, "/_stratus/ui/create/parameter", map[string][]string{"parameter": {"/db/host"}, "value": {"localhost"}, "type": {"String"}}); !strings.Contains(body, "Stored /db/host, version 1.") || !strings.Contains(body, `href="/_stratus/ui/ssm/%2Fdb"`) {
		t.Fatalf("create: %.300s", body)
	}
	if body := op(t, base, "/_stratus/ui/create/parameter", map[string][]string{"parameter": {"/db/bad"}, "value": {"x"}, "type": {"Number"}}); !strings.Contains(body, "Failed:") {
		t.Errorf("an unknown type should fail: %.200s", body)
	}
	code, redirect, _ := uiPostHeaders(t, base+"/_stratus/ui/ssm/%2Fapp/delete-resource", nil, "HX-Redirect")
	if code != http.StatusOK || redirect != "/_stratus/ui" {
		t.Fatalf("delete path = %d, %q", code, redirect)
	}
	if code, _ := get(t, base+"/_stratus/ui/ssm/%2Fapp"); code != http.StatusNotFound {
		t.Errorf("the emptied path's page = %d", code)
	}
}

func TestParameterPath(t *testing.T) {
	for name, want := range map[string]string{"/app/db/host": "/app", "/app/x": "/app", "/flag": "/", "plain": "/"} {
		if got := parameterPath(name); got != want {
			t.Errorf("parameterPath(%q) = %q, want %q", name, got, want)
		}
	}
}
