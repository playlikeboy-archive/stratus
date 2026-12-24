package server

import (
	"context"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/manifest"
	"github.com/stratus-emulator/stratus/internal/s3"
	"github.com/stratus-emulator/stratus/internal/sqs"
)

const (
	accountA = "111111111111"
	accountB = "222222222222"
)

const accountsStateManifest = `
sqs:
  queues:
    - name: jobs
accounts:
  "111111111111":
    sqs:
      queues:
        - name: jobs
        - name: scratch
          persistence: false
    s3:
      buckets:
        - name: docs-a
  "222222222222":
    persistence: false
    sqs:
      queues:
        - name: jobs
    s3:
      buckets:
        - name: docs-b
          persistence: true
`

func queueBodies(t *testing.T, a *account, queue string) []string {
	t.Helper()
	noWait := time.Duration(0)
	got, err := a.targets.SQS.Receive(context.Background(), queue, sqs.ReceiveInput{Max: 10, Wait: &noWait})
	if err != nil {
		t.Fatalf("Receive(%s) in %s: %v", queue, a.identity.Account, err)
	}
	var bodies []string
	for _, m := range got {
		bodies = append(bodies, m.Body)
	}
	return bodies
}

func bucketNames(a *account) []string {
	var names []string
	for _, b := range a.targets.S3.Buckets() {
		names = append(names, b.Name)
	}
	return names
}

func objectText(t *testing.T, s *Server, bucket, key string) string {
	t.Helper()
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /%s/%s = %d: %s", bucket, key, rec.Code, rec.Body)
	}
	return rec.Body.String()
}

// The saved state keeps the account of each resource: every account comes
// back with its own, by each account's persistence settings.
func TestTheStateKeepsEveryAccount(t *testing.T) {
	dir := t.TempDir()
	first := newStateServer(t, dir, accountsStateManifest)
	for _, id := range []string{first.identity.Account, accountA, accountB, "333333333333"} {
		a := first.ensureAccount(id)
		if id == "333333333333" { // an account the manifest does not declare
			if err := a.targets.SQS.CreateQueue("jobs", nil); err != nil {
				t.Fatal(err)
			}
			if err := a.targets.S3.CreateBucket("docs-c", s3.BucketOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := a.targets.SQS.Send("jobs", sqs.SendInput{Body: "of " + id}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := first.lookup(accountA).targets.SQS.Send("scratch", sqs.SendInput{Body: "gone"}); err != nil {
		t.Fatal(err)
	}
	for bucket, id := range map[string]string{"docs-a": accountA, "docs-b": accountB, "docs-c": "333333333333"} {
		if err := first.lookup(id).targets.S3.PutObject(bucket, "a.txt", []byte("bytes of "+id), s3.ObjectOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, file := range []string{"sqs.json", "s3.json", "accounts/" + accountA + "/sqs.json", "accounts/333333333333/sqs.json"} {
		if _, err := os.Stat(filepath.Join(dir, file)); err != nil {
			t.Errorf("the state directory lacks %s: %v", file, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "accounts", accountA, "s3.json")); err == nil {
		t.Error("an account has an S3 state of its own: the buckets are shared")
	}

	second := newStateServer(t, dir, accountsStateManifest)
	defer func() { _ = second.Close() }()
	if got := second.Accounts(); !slices.Equal(got, []string{awsapi.DefaultAccount, accountA, accountB, "333333333333"}) {
		t.Fatalf("accounts after the restart: %v", got)
	}
	for _, id := range []string{awsapi.DefaultAccount, accountA, "333333333333"} {
		if got := queueBodies(t, second.lookup(id), "jobs"); !slices.Equal(got, []string{"of " + id}) {
			t.Errorf("jobs of %s holds %v", id, got)
		}
	}
	// Account B keeps nothing but the bucket that says otherwise.
	if got := queueBodies(t, second.lookup(accountB), "jobs"); len(got) != 0 {
		t.Errorf("jobs of account B, which keeps nothing, holds %v", got)
	}
	if got := queueBodies(t, second.lookup(accountA), "scratch"); len(got) != 0 {
		t.Errorf("scratch, which is not kept, holds %v", got)
	}
	for bucket, id := range map[string]string{"docs-a": accountA, "docs-b": accountB, "docs-c": "333333333333"} {
		if got := bucketNames(second.lookup(id)); !slices.Equal(got, []string{bucket}) {
			t.Errorf("the buckets of %s: %v", id, got)
		}
		if got := objectText(t, second, bucket, "a.txt"); got != "bytes of "+id {
			t.Errorf("%s/a.txt reads %q", bucket, got)
		}
	}
	if got := bucketNames(second.account); len(got) != 0 {
		t.Errorf("the default account owns %v", got)
	}

	// A reset drops the account the manifest does not declare, and its state.
	if err := second.Reset(); err != nil {
		t.Fatal(err)
	}
	if err := second.Save(); err != nil {
		t.Fatal(err)
	}
	if got := second.Accounts(); !slices.Equal(got, []string{awsapi.DefaultAccount, accountA, accountB}) {
		t.Errorf("accounts after the reset: %v", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "accounts", "333333333333")); !os.IsNotExist(err) {
		t.Errorf("the state of the dropped account is still there: %v", err)
	}
}

func copyDir(t *testing.T, from, to string) {
	t.Helper()
	if err := os.CopyFS(to, os.DirFS(from)); err != nil {
		t.Fatal(err)
	}
}

// refreshSentAt makes the messages saved in dir's sqs.json sent now, so that
// the queue's retention period does not expire them as the fixture ages.
func refreshSentAt(t *testing.T, dir string) {
	t.Helper()
	path := filepath.Join(dir, "sqs.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sentAt := regexp.MustCompile(`"sentAt":"[^"]*"`)
	if !sentAt.Match(data) {
		t.Fatalf("no message in %s", path)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	data = sentAt.ReplaceAllLiteral(data, []byte(`"sentAt":"`+now+`"`))
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

const oldStateManifest = `
sqs:
  queues:
    - name: jobs
s3:
  buckets:
    - name: docs
secretsManager:
  secrets:
    - name: db
      value: hunter2
sns:
  topics:
    - name: events
iam:
  users:
    - name: deploy
`

// A state directory written by stratus 0.4, before there were accounts, is
// the default account's: testdata/state-0.4 was written by that release.
func TestAStateWrittenBeforeAccountsIsTheDefaultAccounts(t *testing.T) {
	for _, account := range []string{"", "123456789012"} {
		dir := t.TempDir()
		copyDir(t, "testdata/state-0.4", dir)
		refreshSentAt(t, dir)
		m, err := manifest.Parse([]byte(oldStateManifest))
		if err != nil {
			t.Fatal(err)
		}
		s, err := New(Config{Identity: awsapi.Identity{Account: account}, Manifest: m, StateDir: dir, StateInterval: time.Hour})
		if err != nil {
			t.Fatalf("New on a 0.4 state: %v", err)
		}
		if got := s.Accounts(); len(got) != 1 {
			t.Errorf("accounts: %v", got)
		}
		if got := queueBodies(t, s.account, "jobs"); !slices.Equal(got, []string{"kept since 0.4"}) {
			t.Errorf("jobs holds %v", got)
		}
		if !s.targets.SQS.Exists("made-by-api") {
			t.Error("the queue made through the API is gone")
		}
		if got := bucketNames(s.account); !slices.Equal(got, []string{"docs"}) {
			t.Errorf("the default account's buckets: %v", got)
		}
		if owner, _ := s.buckets.BucketOwner("docs"); owner != s.identity.Account {
			t.Errorf("docs belongs to %q", owner)
		}
		if got := objectText(t, s, "docs", "a.txt"); got != "on disk since 0.4" {
			t.Errorf("docs/a.txt reads %q", got)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		// What it saves is still a state of one account: nothing under accounts/.
		if _, err := os.Stat(filepath.Join(dir, "accounts")); !os.IsNotExist(err) {
			t.Errorf("a single-account emulator wrote an accounts directory: %v", err)
		}
		data, err := os.ReadFile(filepath.Join(dir, "s3.json"))
		if err != nil || strings.Contains(string(data), `"owner"`) {
			t.Errorf("the default account's bucket is saved with an owner: %v", err)
		}
	}
}

func TestTheDefaultAccountIsNotDeclaredUnderAccounts(t *testing.T) {
	m, err := manifest.Parse([]byte("accounts:\n  \"000000000000\":\n    sqs:\n      queues: [{name: a}]\n"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = New(Config{Manifest: m, DataDir: t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), "000000000000 is the default account") {
		t.Fatalf("New = %v", err)
	}
	// With another default account the same manifest is fine.
	s, err := New(Config{Identity: awsapi.Identity{Account: "999999999999"}, Manifest: m, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if !s.lookup("000000000000").targets.SQS.Exists("a") || s.targets.SQS.Exists("a") {
		t.Error("the queue is not in the declared account")
	}
}

func signedRequest(key string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/", nil)
	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+key+"/20260101/eu-central-1/sqs/aws4_request, SignedHeaders=host, Signature=0")
	return r
}

// The account of a request: an issued key's, else a 12-digit key itself,
// else a mapped key's, else the default account.
func TestCallerResolvesTheAccountOfARequest(t *testing.T) {
	m, err := manifest.Parse([]byte(`
accessKeys:
  AKIATEAMBLUE: "222222222222"
accounts:
  "111111111111":
    iam:
      users:
        - name: deploy
`))
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{Manifest: m, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	created, err := s.lookup(accountA).callQuery("localhost", "iam", "CreateAccessKey", url.Values{"UserName": {"deploy"}})
	if err != nil {
		t.Fatal(err)
	}
	_, rest, _ := strings.Cut(string(created), "<AccessKeyId>")
	userKey, _, _ := strings.Cut(rest, "</AccessKeyId>")
	for _, tc := range []struct {
		key  string
		want awsapi.Caller
	}{
		{"test", awsapi.Caller{AccessKeyID: "test", Account: awsapi.DefaultAccount, PrincipalARN: "arn:aws:iam::000000000000:root"}},
		{"333333333333", awsapi.Caller{AccessKeyID: "333333333333", Account: "333333333333", PrincipalARN: "arn:aws:iam::333333333333:root"}},
		{"AKIATEAMBLUE", awsapi.Caller{AccessKeyID: "AKIATEAMBLUE", Account: accountB, PrincipalARN: "arn:aws:iam::222222222222:root"}},
		{userKey, awsapi.Caller{AccessKeyID: userKey, Account: accountA, PrincipalARN: "arn:aws:iam::111111111111:user/deploy", Issued: true}},
		{"1234", awsapi.Caller{AccessKeyID: "1234", Account: awsapi.DefaultAccount, PrincipalARN: "arn:aws:iam::000000000000:root"}},
	} {
		if got := s.Caller(signedRequest(tc.key)); got != tc.want {
			t.Errorf("Caller(%q) = %+v, want %+v", tc.key, got, tc.want)
		}
	}
	if got := s.Caller(httptest.NewRequest(http.MethodGet, "/bucket/key", nil)); got != (awsapi.Caller{Account: awsapi.DefaultAccount}) {
		t.Errorf("the caller of an unsigned request: %+v", got)
	}
	presigned := httptest.NewRequest(http.MethodGet, "/bucket/key?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=222222222222%2F20260101%2Feu-central-1%2Fs3%2Faws4_request", nil)
	if got := s.Caller(presigned); got.Account != accountB {
		t.Errorf("the caller of a presigned URL: %+v", got)
	}
	// Resolving a caller does not create its account; serving its request does.
	if s.lookup("333333333333") != nil {
		t.Error("Caller created an account")
	}
}

// The panel shows one account, and a switcher once there are several.
func TestThePanelSwitchesBetweenAccounts(t *testing.T) {
	s, ts := newUIServer(t)
	_, page := get(t, ts.URL+"/_stratus/ui")
	if strings.Contains(page, "/_stratus/ui/account?id=") || !strings.Contains(page, `<span class="pill">account 000000000000</span>`) {
		t.Error("with one account the panel should show the account as it always did")
	}

	b := s.ensureAccount(accountB)
	if err := b.targets.SQS.CreateQueue("only-in-b", nil); err != nil {
		t.Fatal(err)
	}
	_, page = get(t, ts.URL+"/_stratus/ui")
	for _, want := range []string{`href="/_stratus/ui/account?id=000000000000" aria-current="true"`, `href="/_stratus/ui/account?id=222222222222"`, "jobs"} {
		if !strings.Contains(page, want) {
			t.Errorf("the panel of the default account lacks %s", want)
		}
	}
	if strings.Contains(page, "only-in-b") {
		t.Error("the default account's panel shows account B's queue")
	}

	jar, _ := cookiejar.New(nil)
	client := &http.Client{Jar: jar}
	read := func(path string) string {
		t.Helper()
		resp, err := client.Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d", path, resp.StatusCode)
		}
		return string(body)
	}
	page = read("/_stratus/ui/account?id=" + accountB) // redirects to the overview
	if !strings.Contains(page, "only-in-b") || strings.Contains(page, ">jobs<") ||
		!strings.Contains(page, `href="/_stratus/ui/account?id=222222222222" aria-current="true"`) {
		t.Error("after switching, the panel should show account B")
	}
	if detail := read("/_stratus/ui/sqs/only-in-b"); !strings.Contains(detail, "account 222222222222") {
		t.Error("the queue's page is not account B's")
	}
	if fragment := read("/_stratus/ui/resources"); !strings.Contains(fragment, "only-in-b") {
		t.Error("the refreshed resources are not account B's")
	}

	// What the panel creates, it creates in the account it shows.
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/_stratus/ui/create/queue", strings.NewReader(url.Values{"name": {"made-in-panel"}}.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("HX-Request", "true")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if !b.targets.SQS.Exists("made-in-panel") || s.targets.SQS.Exists("made-in-panel") {
		t.Error("the panel did not create the queue in account B")
	}

	if code, _ := get(t, ts.URL+"/_stratus/ui/account?id=999999999999"); code != http.StatusNotFound {
		t.Errorf("switching to an account the emulator does not have = %d", code)
	}
	// An account that is gone, as after a reset, falls back to the default.
	if err := s.Reset(); err != nil {
		t.Fatal(err)
	}
	if page = read("/_stratus/ui"); !strings.Contains(page, "jobs") || strings.Contains(page, "/_stratus/ui/account?id=") {
		t.Error("after the reset the panel should show the default account alone")
	}
}

// Background work reaches every account: TTL expiry and schedules.
func TestExpiryAndSchedulesRunInEveryAccount(t *testing.T) {
	m, err := manifest.Parse([]byte(`
accounts:
  "111111111111":
    sqs:
      queues: [{name: ticks}]
    eventBridge:
      buses:
        - name: default
          rules:
            - name: every-minute
              schedule: rate(1 minute)
              targets:
                - queue: ticks
`))
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{Manifest: m, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if fired := s.FireSchedules(); fired != 1 {
		t.Fatalf("FireSchedules = %d", fired)
	}
	if got := queueBodies(t, s.lookup(accountA), "ticks"); len(got) != 1 || !strings.Contains(got[0], `"account":"111111111111"`) {
		t.Errorf("the scheduled event in account A: %v", got)
	}
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/_stratus/fire-schedules?rule=every-minute&account="+accountA, nil))
	if !strings.Contains(rec.Body.String(), `"fired":1`) {
		t.Errorf("fire-schedules for a rule of account A: %s", rec.Body)
	}
	rec = httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/_stratus/fire-schedules?rule=every-minute", nil))
	if !strings.Contains(rec.Body.String(), `"fired":0`) {
		t.Errorf("fire-schedules for a rule the default account does not have: %s", rec.Body)
	}
}

// The account of the resource a request names, as the router reads it.
func TestResourceAccountReadsTheResourceOfARequest(t *testing.T) {
	post := func(target, contentType, body string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
		r.Header.Set("Content-Type", contentType)
		return r
	}
	const jsonType, formType = "application/x-amz-json-1.0", "application/x-www-form-urlencoded"
	for _, tc := range []struct {
		name, service string
		r             *http.Request
		want          string
	}{
		{"SQS JSON queue URL", "sqs", post("/", jsonType, `{"MessageBody":"x","QueueUrl":"http://localhost:4566/222222222222/orders"}`), accountB},
		{"SQS JSON owner", "sqs", post("/", jsonType, `{"QueueName":"orders","QueueOwnerAWSAccountId":"222222222222"}`), accountB},
		{"SQS query queue URL", "sqs", post("/", formType, "Action=SendMessage&MessageBody=x&QueueUrl=http%3A%2F%2Flocalhost%3A4566%2F222222222222%2Forders"), accountB},
		{"SQS query path", "sqs", post("/222222222222/orders", formType, "Action=SendMessage&MessageBody=x"), accountB},
		{"SQS without a queue", "sqs", post("/", jsonType, `{"QueueName":"orders"}`), ""},
		{"SQS body that only mentions a URL", "sqs", post("/", jsonType, `{"QueueUrl":"http://localhost/orders","MessageBody":"http://x/222222222222/y"}`), ""},
		{"SNS topic", "sns", post("/", formType, "Action=Publish&Message=x&TopicArn=arn%3Aaws%3Asns%3Aeu-central-1%3A222222222222%3Aevents"), accountB},
		{"SNS endpoint of another account", "sns", post("/", formType, "Action=Subscribe&Protocol=sqs&Endpoint=arn%3Aaws%3Asqs%3Aeu-central-1%3A222222222222%3Aq&TopicArn=arn%3Aaws%3Asns%3Aeu-central-1%3A111111111111%3Aevents"), accountA},
		{"Lambda function ARN", "lambda", post("/2015-03-31/functions/arn%3Aaws%3Alambda%3Aeu-central-1%3A222222222222%3Afunction%3Agreet/invocations", "application/json", `{}`), accountB},
		{"Lambda function name", "lambda", post("/2015-03-31/functions/greet/invocations", "application/json", `{"arn":"arn:aws:lambda:eu-central-1:222222222222:function:x"}`), ""},
		{"Secrets Manager ARN", "secretsmanager", post("/", jsonType, `{"SecretId":"arn:aws:secretsmanager:eu-central-1:222222222222:secret:db-AbCdEf"}`), accountB},
		{"Secrets Manager name", "secretsmanager", post("/", jsonType, `{"SecretId":"db"}`), ""},
		{"Step Functions execution", "states", post("/", jsonType, `{"executionArn":"arn:aws:states:eu-central-1:222222222222:execution:m:e"}`), accountB},
		{"EventBridge target of another account", "events", post("/", jsonType, `{"Rule":"r","Targets":[{"Id":"1","Arn":"arn:aws:sqs:eu-central-1:222222222222:q"}]}`), ""},
		{"DynamoDB", "dynamodb", post("/", jsonType, `{"TableName":"arn:aws:dynamodb:eu-central-1:222222222222:table/t"}`), ""},
	} {
		if got := resourceAccount(tc.service, tc.r); got != tc.want {
			t.Errorf("%s: account %q, want %q", tc.name, got, tc.want)
		}
		// The body is still there for the service.
		if body, _ := io.ReadAll(tc.r.Body); len(body) == 0 {
			t.Errorf("%s: the body was consumed", tc.name)
		}
	}
}
