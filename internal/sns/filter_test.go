package sns

import "testing"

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
