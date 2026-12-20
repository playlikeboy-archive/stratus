package events

import (
	"testing"
	"time"
)

// The cases follow "Amazon EventBridge input transformation" of the
// EventBridge documentation.
func TestInputTransformer(t *testing.T) {
	event := []byte(`{"version":"0","id":"7bf73129","detail-type":"EC2 Instance State-change Notification","source":"aws.ec2","account":"123456789012","time":"2015-11-11T21:29:54Z","region":"us-east-1","resources":["arn:aws:ec2:us-east-1:123456789012:instance/i-abcd1111"],"detail":{"instance-id":"i-0123456789","state":"RUNNING","count":3,"quote":"say \"hi\"","tags":{"a":"b"}}}`)
	paths := map[string]string{"instance": "$.detail.instance-id", "state": "$.detail.state", "count": "$.detail.count", "quote": "$.detail.quote", "tags": "$.detail.tags", "missing": "$.detail.nope", "resource": "$.resources[0]", "resources": "$.resources", "detail": "$.detail"}
	ctx := transformContext{
		ruleARN: "arn:aws:events:us-east-1:123456789012:rule/r", ruleName: "r",
		ingested: time.Date(2015, 11, 11, 21, 29, 55, 123e6, time.UTC), event: event,
		eventNoDetail: []byte(`{"version":"0","id":"7bf73129"}`),
	}
	cases := []struct{ template, want string }{
		{`"<instance> is in state <state>"`, `"i-0123456789 is in state RUNNING"`},
		{`"<instance> is in state \"<state>\""`, `"i-0123456789 is in state \"RUNNING\""`},
		{`{"instance" : <instance>, "state": <state>}`, `{"instance" : "i-0123456789", "state": "RUNNING"}`},
		{`{"instance" : "<instance>", "state": "<state>"}`, `{"instance" : "i-0123456789", "state": "RUNNING"}`},
		{`{"instance" : <instance>, "state": [ 9, <state>, true ]}`, `{"instance" : "i-0123456789", "state": [ 9, "RUNNING", true ]}`},
		{`<instance> is in state <state>`, `i-0123456789 is in state RUNNING`},
		{`{"n": <count>, "s": "<count>"}`, `{"n": 3, "s": "3"}`},
		{`{"q": <quote>, "inside": "<quote>"}`, `{"q": "say \"hi\"", "inside": "say \"hi\""}`},
		// An object or array inside a string loses its quotes.
		{`{"tags": <tags>, "text": "<tags>"}`, `{"tags": {"a":"b"}, "text": "{a:b}"}`},
		{`"Detail is <detail>"`, `"Detail is {instance-id:i-0123456789,state:RUNNING,count:3,quote:say \"hi\",tags:{a:b}}"`},
		{`{"list": "<resources>"}`, `{"list": "[arn:aws:ec2:us-east-1:123456789012:instance/i-abcd1111]"}`},
		{`{"m": <missing>, "s": "<missing>"}`, `{"m": null, "s": ""}`},
		{`{"r": <resource>}`, `{"r": "arn:aws:ec2:us-east-1:123456789012:instance/i-abcd1111"}`},
		{`{"rule": <aws.events.rule-arn>, "name": "<aws.events.rule-name>", "at": <aws.events.event.ingestion-time>}`,
			`{"rule": "arn:aws:events:us-east-1:123456789012:rule/r", "name": "r", "at": "2015-11-11T21:29:55.123Z"}`},
		{`{"e": <aws.events.event>}`, `{"e": {"version":"0","id":"7bf73129"}}`},
		{`<unknown> stays`, `<unknown> stays`},
	}
	for _, tc := range cases {
		tr := &InputTransformer{InputPathsMap: paths, InputTemplate: tc.template}
		if got := tr.transform(ctx); got != tc.want {
			t.Errorf("template %s\n got %s\nwant %s", tc.template, got, tc.want)
		}
	}
	full := (&InputTransformer{InputTemplate: `{"whole": <aws.events.event.json>}`}).transform(ctx)
	if want := `{"whole": ` + string(event) + `}`; full != want {
		t.Errorf("aws.events.event.json = %s", full)
	}
}

func TestSelectRaw(t *testing.T) {
	raw := []byte(`{"a":{"b":[{"c":1},{"c":{"z":2,"y":1}}]},"x y":"s"}`)
	cases := []struct {
		path, want string
		ok         bool
	}{
		{"$", string(raw), true},
		{"$.a.b[1].c", `{"z":2,"y":1}`, true},
		{"$.a.b[0].c", `1`, true},
		{"$['x y']", `"s"`, true},
		{"$.a.b[2]", ``, false},
		{"$.nope", ``, false},
		{"a.b", ``, false},
	}
	for _, tc := range cases {
		got, ok := selectRaw(raw, tc.path)
		if ok != tc.ok || (ok && string(got) != tc.want) {
			t.Errorf("selectRaw(%q) = %s, %v; want %s, %v", tc.path, got, ok, tc.want, tc.ok)
		}
	}
}
