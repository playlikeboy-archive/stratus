package sfn

import "testing"

// The value of a path: a definite path gives the node it points at; a path
// with a wildcard, .., a union, a slice or a filter gives the list of its
// matches, as JsonPath does.
func TestPathRichSyntax(t *testing.T) {
	doc := mustJSON(t, `{
		"order": {"total": 30, "items": [
			{"product": "pen", "price": 10, "tags": ["a", "b"]},
			{"product": "ink", "price": 20, "gift": {"product": "card"}}
		]},
		"lists": [[1, 2], [3], []],
		"limit": 15,
		"a b": {"c": 1}
	}`)
	tests := []struct {
		path, want string
		ok         bool
	}{
		{"$.order.items[*].product", `["pen","ink"]`, true},
		{"$.order.items.*.price", `[10,20]`, true},
		{"$.lists[*][*]", `[1,2,3]`, true},
		{"$.order..product", `["pen","ink","card"]`, true},
		{"$..price", `[10,20]`, true},
		{"$..gift..product", `["card"]`, true},
		{"$..[0]", `[[1,2],1,3,{"price":10,"product":"pen","tags":["a","b"]},"a"]`, true},
		{"$.order.items[0,1].price", `[10,20]`, true},
		{"$.order.items[-1:].product", `["ink"]`, true},
		{"$.order.items[:1].product", `["pen"]`, true},
		{"$.order.items[1:5].product", `["ink"]`, true},
		{"$.order.items[5:].product", `[]`, true},
		{"$.order['total','missing']", `{"total":30}`, true},
		{"$.order.items[*]['product','price']", `[{"price":10,"product":"pen"},{"price":20,"product":"ink"}]`, true},
		{"$.order.items[?(@.price > 10)].product", `["ink"]`, true},
		{"$.order.items[?(@.price >= 10 && @.price < 20)].product", `["pen"]`, true},
		{"$.order.items[?(@.price < $.limit)].product", `["pen"]`, true},
		{"$.order.items[?(@.gift)].product", `["ink"]`, true},
		{"$.order.items[?(!@.gift)].product", `["pen"]`, true},
		{"$.order.items[?(@.product == 'pen' || @.product == \"ink\")].price", `[10,20]`, true},
		{"$.order.items[?(@.product != 'pen')].price", `[20]`, true},
		{"$.order.items[?(@.product =~ /^P.*/i)].price", `[10]`, true},
		{"$.order.items[?(@.product in ['ink','nib'])].price", `[20]`, true},
		{"$.order.items[?(@.product nin ['ink','nib'])].price", `[10]`, true},
		{"$.order.items[?(@.tags contains 'b')].product", `["pen"]`, true},
		{"$.order.items[?(@.tags size 2)].product", `["pen"]`, true},
		{"$.order.items[?(@.price == 99)]", `[]`, true},
		{"$.order[?(@.total == 30)].total", `[30]`, true},
		{"$.missing[*]", `[]`, true},
		{"$.['a b'].c", `1`, true},
		{"$[\"a b\"].c", `1`, true},
		{"$.order.items[1].gift.product", `"card"`, true},
		{"$.order.items[2].product", ``, false},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			p, err := parsePath(tt.path)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := p.get(doc)
			if ok != tt.ok || (ok && encodeJSON(got) != tt.want) {
				t.Errorf("get = %s, %v; want %s, %v", encodeJSON(got), ok, tt.want, tt.ok)
			}
		})
	}
}

// A reference path identifies a single node, so only names and indexes.
func TestReferencePaths(t *testing.T) {
	for _, raw := range []string{"$", "$.a.b", "$['a b'][0]", "$.a[-1]", "$$.Execution.Id", "$var.a[0]"} {
		if _, err := parseReferenceRef(raw); err != nil {
			t.Errorf("parseReferenceRef(%q): %v", raw, err)
		}
	}
	for _, raw := range []string{"$.a[*]", "$..a", "$.a[0,1]", "$.a[0:1]", "$.a[?(@.b)]", "$.*", "$['a','b']", "$$.Map..x", "$var[*]"} {
		if _, err := parseReferenceRef(raw); err == nil {
			t.Errorf("parseReferenceRef(%q) succeeded", raw)
		}
	}
}
