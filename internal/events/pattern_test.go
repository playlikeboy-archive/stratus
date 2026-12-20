package events

import (
	"errors"
	"testing"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// The event and most patterns are those of EventBridge's documentation
// ("Content filtering in Amazon EventBridge event patterns" and "Event
// patterns").
const ec2Event = `{
  "version": "0",
  "id": "6a7e8feb-b491-4cf7-a9f1-bf3703467718",
  "detail-type": "EC2 Instance State-change Notification",
  "source": "aws.ec2",
  "account": "111122223333",
  "time": "2017-12-22T18:43:48Z",
  "region": "us-west-1",
  "resources": [
    "arn:aws:ec2:us-west-1:123456789012:instance/i-1234567890abcdef0"
  ],
  "detail": {
    "instance-id": "i-1234567890abcdef0",
    "state": "terminated",
    "c-count": 5,
    "d-count": 3,
    "x-limit": 301.8,
    "source-ip": "10.0.0.33",
    "responseElements": null,
    "eventVersion": "",
    "FileName": "image.PNG",
    "location": {"zone": "us-west-1a", "racks": [{"id": "r1", "power": 10}, {"id": "r2", "power": 20}]},
    "tags": ["blue", "green"]
  }
}`

func TestPatternMatching(t *testing.T) {
	cases := []struct {
		name    string
		pattern string
		want    bool
	}{
		{"exact source", `{"source": ["aws.ec2"]}`, true},
		{"exact other source", `{"source": ["aws.s3"]}`, false},
		{"one of several values", `{"source": ["aws.s3", "aws.ec2"]}`, true},
		{"nested exact", `{"detail": {"state": ["terminated"]}}`, true},
		{"several fields all match", `{"source": ["aws.ec2"], "detail": {"state": ["terminated"]}}`, true},
		{"several fields one fails", `{"source": ["aws.ec2"], "detail": {"state": ["running"]}}`, false},
		{"missing field", `{"detail": {"nope": ["x"]}}`, false},
		{"array field any value", `{"resources": ["arn:aws:ec2:us-west-1:123456789012:instance/i-b188560f", "arn:aws:ec2:us-west-1:123456789012:instance/i-1234567890abcdef0"]}`, true},
		{"array of strings", `{"detail": {"tags": ["green"]}}`, true},
		{"null value", `{"detail": {"responseElements": [null]}}`, true},
		{"empty string", `{"detail": {"eventVersion": [""]}}`, true},
		{"number exact", `{"detail": {"c-count": [5]}}`, true},
		{"number exact as float", `{"detail": {"c-count": [5.0]}}`, true},
		{"number does not match its string", `{"detail": {"c-count": ["5"]}}`, false},
		{"prefix", `{"time": [{"prefix": "2017-12-22"}]}`, true},
		{"prefix fails", `{"time": [{"prefix": "2017-10-02"}]}`, false},
		{"prefix ignore case", `{"detail": {"state": [{"prefix": {"equals-ignore-case": "TER"}}]}}`, true},
		{"suffix", `{"detail": {"FileName": [{"suffix": ".PNG"}]}}`, true},
		{"suffix case-sensitive", `{"detail": {"FileName": [{"suffix": ".png"}]}}`, false},
		{"suffix ignore case", `{"detail": {"FileName": [{"suffix": {"equals-ignore-case": ".png"}}]}}`, true},
		{"anything-but string", `{"detail": {"state": [{"anything-but": "initializing"}]}}`, true},
		{"anything-but the value", `{"detail": {"state": [{"anything-but": "terminated"}]}}`, false},
		{"anything-but list", `{"detail": {"state": [{"anything-but": ["stopped", "overloaded"]}]}}`, true},
		{"anything-but list with value", `{"detail": {"state": [{"anything-but": ["stopped", "terminated"]}]}}`, false},
		{"anything-but numbers", `{"detail": {"x-limit": [{"anything-but": [100, 200, 300]}]}}`, true},
		{"anything-but number", `{"detail": {"c-count": [{"anything-but": 5}]}}`, false},
		{"anything-but prefix", `{"detail": {"state": [{"anything-but": {"prefix": "init"}}]}}`, true},
		{"anything-but prefix of value", `{"detail": {"state": [{"anything-but": {"prefix": "term"}}]}}`, false},
		{"anything-but suffix", `{"detail": {"FileName": [{"anything-but": {"suffix": ".txt"}}]}}`, true},
		{"anything-but suffix of value", `{"detail": {"FileName": [{"anything-but": {"suffix": ".PNG"}}]}}`, false},
		{"anything-but ignore case", `{"detail": {"state": [{"anything-but": {"equals-ignore-case": ["TERMINATED", "stopped"]}}]}}`, false},
		{"anything-but wildcard", `{"detail": {"FileName": [{"anything-but": {"wildcard": "*/lib/*"}}]}}`, true},
		{"anything-but wildcard of value", `{"detail": {"FileName": [{"anything-but": {"wildcard": "image.*"}}]}}`, false},
		{"anything-but on a missing field", `{"detail": {"nope": [{"anything-but": "x"}]}}`, false},
		{"numeric documented", `{"detail": {"c-count": [{"numeric": [">", 0, "<=", 5]}], "d-count": [{"numeric": ["<", 10]}], "x-limit": [{"numeric": ["=", 3.018e2]}]}}`, true},
		{"numeric out of range", `{"detail": {"c-count": [{"numeric": [">", 5]}]}}`, false},
		{"numeric on a string", `{"detail": {"state": [{"numeric": [">", 0]}]}}`, false},
		{"cidr", `{"detail": {"source-ip": [{"cidr": "10.0.0.0/24"}]}}`, true},
		{"cidr outside", `{"detail": {"source-ip": [{"cidr": "10.0.1.0/24"}]}}`, false},
		{"exists true", `{"detail": {"state": [{"exists": true}]}}`, true},
		{"exists false on a present field", `{"detail": {"state": [{"exists": false}]}}`, false},
		{"exists false on a missing field", `{"detail": {"nope": [{"exists": false}]}}`, true},
		{"exists true on a missing field", `{"detail": {"nope": [{"exists": true}]}}`, false},
		{"exists on an object", `{"detail": {"location": [{"exists": true}]}}`, false},
		{"equals-ignore-case", `{"detail-type": [{"equals-ignore-case": "ec2 instance state-change notification"}]}`, true},
		{"wildcard", `{"detail": {"FileName": [{"wildcard": "*.PNG"}]}}`, true},
		{"wildcard in the middle", `{"resources": [{"wildcard": "arn:aws:ec2:*:123456789012:instance/*"}]}`, true},
		{"wildcard fails", `{"detail": {"FileName": [{"wildcard": "*.png"}]}}`, false},
		{"wildcard escaped star", `{"detail": {"FileName": [{"wildcard": "image\\*"}]}}`, false},
		{"or documented", `{"detail": {"$or": [{"c-count": [{"numeric": [">", 0, "<=", 5]}]}, {"d-count": [{"numeric": ["<", 10]}]}, {"x-limit": [{"numeric": ["=", 3.018e2]}]}]}}`, true},
		{"or none", `{"detail": {"$or": [{"c-count": [1]}, {"d-count": [1]}]}}`, false},
		{"or at top level", `{"$or": [{"source": ["aws.s3"]}, {"detail-type": ["EC2 Instance State-change Notification"]}]}`, true},
		{"nested object", `{"detail": {"location": {"zone": [{"prefix": "us-west"}]}}}`, true},
		{"array of objects", `{"detail": {"location": {"racks": {"id": ["r2"]}}}}`, true},
		{"array of objects, fields of one element", `{"detail": {"location": {"racks": {"id": ["r1"], "power": [10]}}}}`, true},
		{"array of objects, fields of two elements", `{"detail": {"location": {"racks": {"id": ["r1"], "power": [20]}}}}`, false},
		{"leaf pattern on an object", `{"detail": {"location": ["us-west-1a"]}}`, false},
		{"object pattern on a leaf", `{"detail": {"state": {"x": ["y"]}}}`, false},
		{"several conditions, one matches", `{"detail": {"state": ["running", {"prefix": "term"}]}}`, true},
	}
	ev, err := decodeJSON([]byte(ec2Event))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := compilePattern(tc.pattern)
			if err != nil {
				t.Fatalf("compilePattern(%s): %v", tc.pattern, err)
			}
			if got := p.matches(ev); got != tc.want {
				t.Fatalf("pattern %s: match = %v, want %v", tc.pattern, got, tc.want)
			}
		})
	}
}

func TestPatternInvalid(t *testing.T) {
	cases := []string{
		``,
		`[]`,
		`"source"`,
		`{}`,
		`{"source": "aws.ec2"}`,
		`{"source": []}`,
		`{"source": [["nested"]]}`,
		`{"detail": {}}`,
		`{"source": [{"prefix": 1}]}`,
		`{"source": [{"prefix": "a", "suffix": "b"}]}`,
		`{"source": [{"unknown": "a"}]}`,
		`{"source": [{"exists": "yes"}]}`,
		`{"source": [{"wildcard": "a**b"}]}`,
		`{"source": [{"wildcard": "a\\b"}]}`,
		`{"n": [{"numeric": [">"]}]}`,
		`{"n": [{"numeric": ["!", 1]}]}`,
		`{"n": [{"numeric": [">", "1"]}]}`,
		`{"n": [{"numeric": [">", 10, "<", 5]}]}`,
		`{"n": [{"numeric": [">", 1, ">", 5]}]}`,
		`{"n": [{"numeric": ["=", 1, "<", 5]}]}`,
		`{"n": [{"numeric": [">", 9007199254740993]}]}`,
		`{"n": [{"numeric": ["<", -9007199254740993]}]}`,
		`{"n": [{"numeric": [">", 1e20]}]}`,
		`{"ip": [{"cidr": "10.0.0.300/24"}]}`,
		`{"s": [{"anything-but": ["a", 1]}]}`,
		`{"s": [{"anything-but": []}]}`,
		`{"s": [{"anything-but": {"exists": true}}]}`,
		`{"s": [{"anything-but": true}]}`,
		`{"$or": [{"a": ["b"]}]}`,
		`{"$or": {"a": ["b"]}}`,
		`{"source": ["a"]} {"x": ["y"]}`,
	}
	for _, text := range cases {
		_, err := compilePattern(text)
		var apiErr *awsapi.Error
		if !errors.As(err, &apiErr) || apiErr.Code != "InvalidEventPatternException" {
			t.Errorf("compilePattern(%s) = %v, want InvalidEventPatternException", text, err)
		}
	}
}

func TestWildcardMatch(t *testing.T) {
	cases := []struct {
		pattern, s string
		want       bool
	}{
		{"*", "", true},
		{"*", "anything", true},
		{"a*", "abc", true},
		{"*c", "abc", true},
		{"a*c", "abc", true},
		{"a*c", "ab", false},
		{"a*b*c", "aXbYc", true},
		{"a*b*c", "aXcYb", false},
		{"ab*ab", "ab", false},
		{"ab*ab", "abab", true},
		{`a\*`, "a*", true},
		{`a\*`, "ab", false},
		{`a\\*`, `a\x`, true},
	}
	for _, tc := range cases {
		if got := wildcardMatch(tc.pattern, tc.s); got != tc.want {
			t.Errorf("wildcardMatch(%q, %q) = %v, want %v", tc.pattern, tc.s, got, tc.want)
		}
	}
}

// Numeric matching compares doubles and holds integers exactly within
// ±2^53; a larger number in an event is not a number to it.
func TestPatternNumericRange(t *testing.T) {
	for _, tc := range []struct {
		pattern, event string
		want           bool
	}{
		{`{"n": [{"numeric": [">", 6e9]}]}`, `{"n": 7000000000}`, true},
		{`{"n": [{"numeric": ["=", 9007199254740992]}]}`, `{"n": 9007199254740992}`, true},
		{`{"n": [{"numeric": [">=", -9007199254740992]}]}`, `{"n": -9007199254740992}`, true},
		{`{"n": [{"numeric": ["=", 9007199254740991]}]}`, `{"n": 9007199254740990}`, false},
		{`{"n": [{"numeric": [">", 0]}]}`, `{"n": 9007199254740993}`, false},
		{`{"n": [{"numeric": [">", 0]}]}`, `{"n": 1e300}`, false},
		{`{"n": [{"numeric": ["<", 0]}]}`, `{"n": -1e17}`, false},
		{`{"n": [{"numeric": [">", 0.5, "<", 1.5]}]}`, `{"n": 1}`, true},
	} {
		p, err := compilePattern(tc.pattern)
		if err != nil {
			t.Fatalf("compilePattern(%s): %v", tc.pattern, err)
		}
		ev, err := decodeJSON([]byte(tc.event))
		if err != nil {
			t.Fatal(err)
		}
		if got := p.matches(ev); got != tc.want {
			t.Errorf("pattern %s on %s = %v, want %v", tc.pattern, tc.event, got, tc.want)
		}
	}
}
