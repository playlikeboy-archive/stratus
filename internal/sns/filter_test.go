package sns

import (
	"strings"
	"testing"
)

func str(s string) *string { return &s }

func TestFilterPolicyOnAttributes(t *testing.T) {
	attrs := map[string]MessageAttribute{
		"store":  {DataType: "String", StringValue: str("example_corp")},
		"price":  {DataType: "Number", StringValue: str("210.75")},
		"colors": {DataType: "String.Array", StringValue: str(`["red", "green", 5]`)},
		"ip":     {DataType: "String", StringValue: str("10.0.0.20")},
		"blob":   {DataType: "Binary", BinaryValue: []byte{1}},
		"code":   {DataType: "String", StringValue: str("5")},
	}
	cases := []struct {
		policy string
		want   bool
	}{
		{`{"store":["example_corp"]}`, true},
		{`{"store":["other","example_corp"]}`, true},
		{`{"store":["Example_Corp"]}`, false},
		{`{"store":[{"equals-ignore-case":"EXAMPLE_CORP"}]}`, true},
		{`{"store":[{"prefix":"example"}]}`, true},
		{`{"store":[{"suffix":"corp"}]}`, true},
		{`{"store":[{"anything-but":"example_corp"}]}`, false},
		{`{"store":[{"anything-but":["a","b"]}]}`, true},
		{`{"store":[{"anything-but":{"prefix":"ex"}}]}`, false},
		{`{"store":[{"anything-but":{"suffix":"xyz"}}]}`, true},
		{`{"price":[{"numeric":[">",100]}]}`, true},
		{`{"price":[{"numeric":[">=",0,"<",200]}]}`, false},
		{`{"price":[{"numeric":["=",210.75]}]}`, true},
		{`{"price":[210.75]}`, true},
		{`{"price":["210.75"]}`, false}, // a Number attribute is not a string
		{`{"code":[5]}`, false},         // a String attribute is not a number
		{`{"colors":["green"]}`, true},
		{`{"colors":[5]}`, true},
		{`{"colors":["blue"]}`, false},
		{`{"ip":[{"cidr":"10.0.0.0/24"}]}`, true},
		{`{"ip":[{"cidr":"10.0.1.0/24"}]}`, false},
		{`{"blob":[{"exists":true}]}`, true},
		{`{"blob":["x"]}`, false},
		{`{"missing":[{"exists":false}]}`, true},
		{`{"missing":[{"exists":true}]}`, false},
		{`{"missing":[{"anything-but":"x"}]}`, false},
		{`{"store":["example_corp"],"price":[{"numeric":["<",10]}]}`, false},
		{`{"$or":[{"store":["x"]},{"price":[{"numeric":[">",200]}]}]}`, true},
		{`{"store":["example_corp"],"$or":[{"code":["1"]},{"code":["2"]}]}`, false},
		{`{}`, true},
	}
	for _, c := range cases {
		p, err := parseFilterPolicy(c.policy, false)
		if err != nil {
			t.Errorf("parse %s: %v", c.policy, err)
			continue
		}
		if got := p.matchAttributes(attrs); got != c.want {
			t.Errorf("%s matches = %v, want %v", c.policy, got, c.want)
		}
	}
}

func TestFilterPolicyOnTheBody(t *testing.T) {
	body := `{"order":{"status":"paid","total":42,"lines":[{"sku":"A-1"},{"sku":"B-2"}],"gift":null,"rush":true},"tags":["a","b"]}`
	cases := []struct {
		policy string
		want   bool
	}{
		{`{"order":{"status":["paid"]}}`, true},
		{`{"order":{"total":[{"numeric":[">",40]}]}}`, true},
		{`{"order":{"lines":{"sku":["B-2"]}}}`, true},
		{`{"order":{"lines":{"sku":["C-3"]}}}`, false},
		{`{"order":{"gift":[null]}}`, true},
		{`{"order":{"rush":[true]}}`, true},
		{`{"order":{"coupon":[{"exists":false}]}}`, true},
		{`{"tags":["b"]}`, true},
		{`{"$or":[{"tags":["z"]},{"order":{"status":["paid"]}}]}`, true},
		{`{"order":["paid"]}`, false},
	}
	for _, c := range cases {
		p, err := parseFilterPolicy(c.policy, true)
		if err != nil {
			t.Errorf("parse %s: %v", c.policy, err)
			continue
		}
		if got := p.matchBody(body); got != c.want {
			t.Errorf("%s matches = %v, want %v", c.policy, got, c.want)
		}
	}
	p, _ := parseFilterPolicy(`{"a":["x"]}`, true)
	if p.matchBody("not json") {
		t.Error("a body that is not JSON matched a policy with a key")
	}
}

func TestFilterPolicyIsChecked(t *testing.T) {
	for _, policy := range []string{
		`not json`,
		`["a"]`,
		`{"a":"x"}`,
		`{"a":[]}`,
		`{"a":{"b":["x"]}}`, // nested, in the MessageAttributes scope
		`{"a":[{"prefix":1}]}`,
		`{"a":[{"numeric":["<",5,">",1]}]}`,
		`{"a":[{"numeric":[">",5,"<",1]}]}`,
		`{"a":[{"numeric":["!",5]}]}`,
		`{"a":[{"numeric":[">",10000000000]}]}`,
		`{"a":[{"exists":"yes"}]}`,
		`{"a":[{"unknown":"x"}]}`,
		`{"a":[{"prefix":"x","suffix":"y"}]}`,
		`{"a":[{"anything-but":[]}]}`,
		`{"a":[{"cidr":"nope"}]}`,
		`{"$or":[{"a":["x"]}]}`,
		`{"a":["1","2","3","4","5","6","7","8","9","10","11","12","13","14","15","16"],` +
			`"b":["1","2","3","4","5","6","7","8","9","10"]}`, // 160 combinations
	} {
		if _, err := parseFilterPolicy(policy, false); err == nil {
			t.Errorf("%s was accepted", policy)
		}
	}
}

func TestFilterPolicyWildcard(t *testing.T) {
	cases := []struct {
		policy, value string
		want          bool
	}{
		{`{"k":[{"wildcard":"*ball"}]}`, "baseball", true},
		{`{"k":[{"wildcard":"*ball"}]}`, "rugby", false},
		{`{"k":[{"wildcard":"bas*ball"}]}`, "basketball", true},
		{`{"k":[{"wildcard":"bas*ball"}]}`, "baseballs", false},
		{`{"k":[{"wildcard":"a*b*c"}]}`, "a-b-b-c", true},
		{`{"k":[{"wildcard":"ab*ba"}]}`, "aba", false},
		{`{"k":[{"wildcard":"lit\\*"}]}`, "lit*", true},
		{`{"k":[{"wildcard":"lit\\*"}]}`, "lit-x", false},
		{`{"k":[{"wildcard":"exact"}]}`, "exact", true},
		{`{"k":[{"anything-but":{"wildcard":"*ball"}}]}`, "hockey", true},
		{`{"k":[{"anything-but":{"wildcard":"*ball"}}]}`, "baseball", false},
	}
	for _, c := range cases {
		for _, body := range []bool{false, true} {
			p, err := parseFilterPolicy(c.policy, body)
			if err != nil {
				t.Fatalf("parse %s: %v", c.policy, err)
			}
			var got bool
			if body {
				got = p.matchBody(`{"k":"` + strings.ReplaceAll(c.value, `"`, `\"`) + `"}`)
			} else {
				got = p.matchAttributes(map[string]MessageAttribute{"k": {DataType: "String", StringValue: str(c.value)}})
			}
			if got != c.want {
				t.Errorf("%s (body scope %v) on %q = %v, want %v", c.policy, body, c.value, got, c.want)
			}
		}
	}
	// A String.Array matches when one of its items does.
	p, _ := parseFilterPolicy(`{"k":[{"wildcard":"*ball"}]}`, false)
	if !p.matchAttributes(map[string]MessageAttribute{"k": {DataType: "String.Array", StringValue: str(`["rugby","baseball"]`)}}) {
		t.Error("wildcard did not match an item of a String.Array")
	}

	for _, policy := range []string{
		`{"k":[{"wildcard":5}]}`,
		`{"k":[{"wildcard":"a**b"}]}`,    // consecutive wildcards
		`{"k":[{"wildcard":"a\\b"}]}`,    // an escape of neither * nor \
		`{"k":[{"wildcard":"*a*b*c*"}]}`, // four wildcards in a pattern
		`{"k":[{"anything-but":{"wildcard":"a**"}}]}`,
		// 4 patterns of 3 wildcards: (9+9+9+9) x 4 = 144 points, over 100.
		`{"k":[{"wildcard":"*a*b*c"},{"wildcard":"*d*e*f"},{"wildcard":"*g*h*i"},{"wildcard":"*j*k*l"}]}`,
	} {
		for _, body := range []bool{false, true} {
			if _, err := parseFilterPolicy(policy, body); err == nil {
				t.Errorf("%s (body scope %v) was accepted", policy, body)
			}
		}
	}
	// 3 patterns of 3 wildcards: 27 x 3 = 81 points; the documented example is 4.
	for _, policy := range []string{
		`{"k":[{"wildcard":"*a*b*c"},{"wildcard":"*d*e*f"},{"wildcard":"*g*h*i"}]}`,
		`{"filename":[{"wildcard":"*.txt"},{"wildcard":"log*"}]}`,
		`{"greeting":[{"anything-but":{"prefix":"Hello"}},{"wildcard":"H*"}]}`,
	} {
		if _, err := parseFilterPolicy(policy, false); err != nil {
			t.Errorf("%s: %v", policy, err)
		}
	}
	// The complexity adds up over the keys, nested ones and those of $or included.
	if _, err := parseFilterPolicy(`{"a":{"x":[{"wildcard":"*a*b*c"},{"wildcard":"*d*e*f"},{"wildcard":"*g*h*i"}]},`+
		`"$or":[{"b":[{"wildcard":"*a*b"},{"wildcard":"*c*d"}]},{"c":["x"]}]}`, true); err == nil {
		t.Error("81 + 24 points were accepted")
	}
}

func TestFilterPolicyExistsFalseNeedsAnAttribute(t *testing.T) {
	p, _ := parseFilterPolicy(`{"store":[{"exists":false}]}`, false)
	if p.matchAttributes(nil) || p.matchAttributes(map[string]MessageAttribute{}) {
		t.Error(`"exists": false matched a message without attributes`)
	}
	if !p.matchAttributes(map[string]MessageAttribute{"other": {DataType: "String", StringValue: str("x")}}) {
		t.Error(`"exists": false did not match a message with other attributes`)
	}
	or, _ := parseFilterPolicy(`{"$or":[{"store":[{"exists":false}]},{"x":["y"]}]}`, false)
	if or.matchAttributes(nil) {
		t.Error(`"exists": false under $or matched a message without attributes`)
	}

	body, _ := parseFilterPolicy(`{"store":[{"exists":false}]}`, true)
	for _, message := range []string{`{}`, `not json`, `[]`} {
		if body.matchBody(message) {
			t.Errorf(`"exists": false matched the body %s`, message)
		}
	}
	if !body.matchBody(`{"customer_interests":["baseball"]}`) {
		t.Error(`"exists": false did not match a body with other properties`)
	}
	nested, _ := parseFilterPolicy(`{"order":{"coupon":[{"exists":false}]}}`, true)
	if !nested.matchBody(`{"order":{"total":1}}`) || nested.matchBody(`{}`) {
		t.Error(`nested "exists": false`)
	}
}
