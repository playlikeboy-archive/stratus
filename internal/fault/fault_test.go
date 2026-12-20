package fault

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

func request(c awsapi.Caller) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/", nil)
	return r.WithContext(awsapi.WithCaller(context.Background(), c))
}

func none() []string { return nil }

func TestNormalize(t *testing.T) {
	for _, tc := range []struct {
		rule    Rule
		service string
		kind    string
	}{
		{Rule{Service: "DynamoDB", Kind: Throttling}, "dynamodb", Throttling},
		{Rule{Service: "stepfunctions", Kind: InternalError}, "states", InternalError},
		{Rule{Service: "eventbridge", Code: "X"}, "events", Error},
		{Rule{Service: "*", Delay: Duration(time.Second)}, "*", ""},
	} {
		got, err := Normalize(tc.rule)
		if err != nil || got.Service != tc.service || got.Kind != tc.kind {
			t.Errorf("%+v: %+v, %v", tc.rule, got, err)
		}
	}
	for _, bad := range []Rule{
		{Kind: Throttling},
		{Service: "nosuch", Kind: Throttling},
		{Service: "s3"},
		{Service: "s3", Kind: Error},
		{Service: "s3", Kind: "sometimes"},
		{Service: "s3", Kind: Throttling, Count: -1},
		{Service: "s3", Kind: Throttling, Probability: 1.5},
		{Service: "s3", Kind: Throttling, Status: 200},
		{Service: "s3", Kind: Throttling, Account: "me"},
		{Service: "s3", Delay: Duration(time.Second), Message: "m"},
	} {
		if _, err := Normalize(bad); err == nil {
			t.Errorf("%+v was accepted", bad)
		}
	}
}

func TestInjectMatchesAndCounts(t *testing.T) {
	inj := NewInjector()
	if f := inj.Inject(request(awsapi.Caller{}), "sqs", "SendMessage", none); f != nil {
		t.Fatalf("no rules: %+v", f)
	}
	if _, err := inj.Add(Rule{Service: "sqs", Operation: "sendmessage", Resource: "jobs", Kind: Throttling, Count: 2}); err != nil {
		t.Fatal(err)
	}
	jobs := func() []string { return []string{"arn:aws:sqs:eu-central-1:000000000000:jobs"} }
	other := func() []string { return []string{"arn:aws:sqs:eu-central-1:000000000000:other"} }
	for _, tc := range []struct {
		service, operation string
		resources          func() []string
		caller             awsapi.Caller
		want               bool
	}{
		{"sns", "SendMessage", jobs, awsapi.Caller{}, false},
		{"sqs", "ReceiveMessage", jobs, awsapi.Caller{}, false},
		{"sqs", "SendMessage", other, awsapi.Caller{}, false},
		{"sqs", "SendMessage", jobs, awsapi.Caller{Internal: true}, false},
		{"sqs", "SendMessage", jobs, awsapi.Caller{}, true},
		{"sqs", "SendMessage", jobs, awsapi.Caller{}, true},
		{"sqs", "SendMessage", jobs, awsapi.Caller{}, false}, // the count is used up
	} {
		f := inj.Inject(request(tc.caller), tc.service, tc.operation, tc.resources)
		if (f != nil) != tc.want {
			t.Errorf("%s %s: %+v, want a fault: %v", tc.service, tc.operation, f, tc.want)
		}
		if f != nil && f.Kind != awsapi.FaultThrottling {
			t.Errorf("kind = %q", f.Kind)
		}
	}
	if rules := inj.Rules(); len(rules) != 0 {
		t.Errorf("rules left: %+v", rules)
	}
}

func TestInjectAccountProbabilityAndDelay(t *testing.T) {
	inj := NewInjector()
	draws := []float64{0.9, 0.1}
	inj.chance = func() float64 { d := draws[0]; draws = draws[1:]; return d }
	var slept time.Duration
	inj.sleep = func(_ *http.Request, d time.Duration) { slept += d }

	first, _ := inj.Add(Rule{Service: "*", Account: "111111111111", Kind: Unavailable, Probability: 0.5, Delay: Duration(time.Second)})
	if f := inj.Inject(request(awsapi.Caller{Account: "222222222222"}), "s3", "GetObject", none); f != nil {
		t.Fatalf("another account: %+v", f)
	}
	caller := awsapi.Caller{Account: "111111111111"}
	if f := inj.Inject(request(caller), "s3", "GetObject", none); f != nil || slept != 0 {
		t.Fatalf("a draw of 0.9 against 0.5: %+v, slept %v", f, slept)
	}
	if f := inj.Inject(request(caller), "s3", "GetObject", none); f == nil || slept != time.Second {
		t.Fatalf("a draw of 0.1 against 0.5: %+v, slept %v", f, slept)
	}
	if rules := inj.Rules(); len(rules) != 1 || rules[0].Hits != 1 {
		t.Fatalf("rules = %+v", rules)
	}

	// The oldest rule that matches applies; a rule with only a delay fails
	// nothing.
	inj.Remove(first.ID)
	slept = 0
	_, _ = inj.Add(Rule{Service: "s3", Delay: Duration(time.Millisecond), Count: 1})
	_, _ = inj.Add(Rule{Service: "s3", Code: "SlowDown", Status: 503})
	if f := inj.Inject(request(caller), "s3", "GetObject", none); f != nil || slept != time.Millisecond {
		t.Fatalf("the delay rule: %+v, slept %v", f, slept)
	}
	f := inj.Inject(request(caller), "s3", "GetObject", none)
	if f == nil || f.Kind != awsapi.FaultError || f.Code != "SlowDown" || f.Status != 503 {
		t.Fatalf("the error rule: %+v", f)
	}
	inj.Clear()
	if f := inj.Inject(request(caller), "s3", "GetObject", none); f != nil {
		t.Fatalf("after Clear: %+v", f)
	}
}

func TestRuleJSON(t *testing.T) {
	var r Rule
	if err := json.Unmarshal([]byte(`{"service":"s3","kind":"throttling","delay":"250ms","count":3}`), &r); err != nil {
		t.Fatal(err)
	}
	if time.Duration(r.Delay) != 250*time.Millisecond || r.Count != 3 {
		t.Fatalf("rule = %+v", r)
	}
	out, _ := json.Marshal(r)
	if want := `{"id":"","service":"s3","kind":"throttling","count":3,"delay":"250ms","hits":0}`; string(out) != want {
		t.Errorf("JSON = %s, want %s", out, want)
	}
	if err := json.Unmarshal([]byte(`{"delay":"soon"}`), &r); err == nil {
		t.Error(`the delay "soon" was accepted`)
	}
}
