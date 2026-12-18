package sfn

import (
	"strings"
	"testing"
)

func TestMoreIntrinsics(t *testing.T) {
	input := `{"a":[1,2,3,4,5],"dup":[1,"a",1.0,{"k":1},{"k":1},"a"],"s":"hello","o1":{"a":1,"n":{"x":1}},"o2":{"b":2,"n":{"y":2}}}`
	tests := []struct {
		name, expr, want string
	}{
		{"partition", `States.ArrayPartition($.a, 2)`, `[[1,2],[3,4],[5]]`},
		{"partition rounds", `States.ArrayPartition($.a, 2.6)`, `[[1,2,3],[4,5]]`},
		{"partition empty", `States.ArrayPartition(States.Array(), 3)`, `[]`},
		{"contains", `States.ArrayContains($.a, 3)`, `true`},
		{"contains object", `States.ArrayContains($.dup, $.o1.n)`, `false`},
		{"contains number forms", `States.ArrayContains($.dup, 1.0)`, `true`},
		{"range", `States.ArrayRange(1, 9, 2)`, `[1,3,5,7,9]`},
		{"range down", `States.ArrayRange(5, 1, -2)`, `[5,3,1]`},
		{"range empty", `States.ArrayRange(5, 1, 1)`, `[]`},
		{"get item", `States.ArrayGetItem($.a, 4)`, `5`},
		{"length", `States.ArrayLength($.a)`, `5`},
		{"unique", `States.ArrayUnique($.dup)`, `[1,"a",{"k":1}]`},
		{"base64 encode", `States.Base64Encode($.s)`, `"aGVsbG8="`},
		{"base64 decode", `States.Base64Decode('aGVsbG8=')`, `"hello"`},
		{"base64 round trip", `States.Base64Decode(States.Base64Encode('ünï'))`, `"ünï"`},
		{"md5", `States.Hash($.s, 'MD5')`, `"5d41402abc4b2a76b9719d911017c592"`},
		{"sha1", `States.Hash($.s, 'SHA-1')`, `"aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d"`},
		{"sha256", `States.Hash($.s, 'SHA-256')`, `"2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"`},
		{"sha384", `States.Hash($.s, 'SHA-384')`, `"59e1748777448c69de6b800d7a33bbfb9ff1b463e44354c3553bcdb9c666fa90125a3c79f90397bdf5f6a13de828684f"`},
		{"sha512", `States.Hash($.s, 'SHA-512')`, `"9b71d224bd62f3785d96d46ad3ea3d73319bfbc2890caadae2dff72519673ca72323c3d99ba5c11d7c7acc6e14b8c5da0c4663475c2e5c3adef46f73bcdec043"`},
		{"merge shallow", `States.JsonMerge($.o1, $.o2, false)`, `{"a":1,"b":2,"n":{"y":2}}`},
		{"merge deep", `States.JsonMerge($.o1, $.o2, true)`, `{"a":1,"b":2,"n":{"x":1,"y":2}}`},
		{"seeded random", `States.MathRandom(1, 2, 7)`, `1`},
		{"add", `States.MathAdd(40, 2)`, `42`},
		{"add negative and rounded", `States.MathAdd(-1, 2.5)`, `2`},
		{"add from path", `States.MathAdd(States.ArrayLength($.a), -5)`, `0`},
		{"split", `States.StringSplit('1,2,,3', ',')`, `["1","2","3"]`},
		{"split many delimiters", `States.StringSplit('This.is+a,test=string', '.+,=')`, `["This","is","a","test","string"]`},
		{"nested", `States.Format('{} items', States.ArrayLength(States.ArrayUnique($.dup)))`, `"3 items"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := evalTemplate(t, `{"v.$":"`+strings.ReplaceAll(tt.expr, `"`, `\"`)+`"}`, input)
			if err != nil {
				t.Fatal(err)
			}
			if want := `{"v":` + tt.want + `}`; got != want {
				t.Errorf("got %s, want %s", got, want)
			}
		})
	}
}

func TestMathRandomStaysInRange(t *testing.T) {
	for range 50 {
		got, err := evalTemplate(t, `{"v.$":"States.MathRandom(3, 6)"}`, `{}`)
		if err != nil {
			t.Fatal(err)
		}
		if got != `{"v":3}` && got != `{"v":4}` && got != `{"v":5}` {
			t.Fatalf("got %s", got)
		}
	}
}

func TestMoreIntrinsicsFail(t *testing.T) {
	long := strings.Repeat("x", 10001)
	tests := map[string]string{
		"partition size 0":     `States.ArrayPartition($.a, 0)`,
		"partition not array":  `States.ArrayPartition($.s, 1)`,
		"range step 0":         `States.ArrayRange(1, 5, 0)`,
		"range too long":       `States.ArrayRange(0, 1000, 1)`,
		"range not a number":   `States.ArrayRange('a', 5, 1)`,
		"get item out":         `States.ArrayGetItem($.a, 3)`,
		"get item negative":    `States.ArrayGetItem($.a, -1)`,
		"length of string":     `States.ArrayLength($.s)`,
		"encode too long":      `States.Base64Encode($.long)`,
		"decode not base64":    `States.Base64Decode('***')`,
		"hash bad algorithm":   `States.Hash($.s, 'SHA-3')`,
		"hash too long":        `States.Hash($.long, 'MD5')`,
		"merge not objects":    `States.JsonMerge($.a, $.a, false)`,
		"merge not bool":       `States.JsonMerge($.o, $.o, 'no')`,
		"random empty range":   `States.MathRandom(5, 5)`,
		"add out of range":     `States.MathAdd(2147483648, 1)`,
		"add a string":         `States.MathAdd('1', 1)`,
		"split not string":     `States.StringSplit($.a, ',')`,
		"contains not array":   `States.ArrayContains($.s, 1)`,
		"unique not array":     `States.ArrayUnique($.o)`,
		"decode not a string":  `States.Base64Decode($.a)`,
		"hash null":            `States.Hash($.n, 'MD5')`,
		"get item not integer": `States.ArrayGetItem($.a, 'x')`,
	}
	input := `{"a":[1,2,3],"s":"str","o":{},"n":null,"long":"` + long + `"}`
	for name, expr := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := evalTemplate(t, `{"v.$":"`+expr+`"}`, input)
			if err == nil || !strings.Contains(err.Error(), "States.IntrinsicFailure") {
				t.Errorf("error = %v, want States.IntrinsicFailure", err)
			}
		})
	}
	for name, expr := range map[string]string{
		"arity":   `States.MathAdd(1)`,
		"arity 2": `States.Hash('a')`,
	} {
		if _, err := compileTemplate(mustJSON(t, `{"v.$":"`+expr+`"}`)); err == nil {
			t.Errorf("%s: compiled", name)
		}
	}
}
