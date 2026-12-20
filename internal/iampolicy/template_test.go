package iampolicy

import "testing"

func TestGlob(t *testing.T) {
	cases := []struct {
		pattern, s string
		fold, want bool
	}{
		{"*", "", false, true},
		{"*", "anything", false, true},
		{"", "", false, true},
		{"", "a", false, false},
		{"s3:Get*", "s3:GetObject", false, true},
		{"s3:Get*", "s3:getobject", false, false},
		{"s3:Get*", "S3:GETOBJECT", true, true},
		{"s3:*Object*", "s3:PutObjectAcl", false, true},
		{"a?c", "abc", false, true},
		{"a?c", "ac", false, false},
		{"a?c", "aéc", false, true},
		{"*a*b*c*", "xxaxxbxxcxx", false, true},
		{"*a*b*c", "xxaxxbxxcxx", false, false},
		{"a**b", "ab", false, true},
		{"ab", "abc", false, false},
		{"abc", "ab", false, false},
	}
	for _, c := range cases {
		tmpl := compileTemplate(c.pattern, true, false)
		if got := glob(tmpl.elems, c.s, c.fold); got != c.want {
			t.Errorf("glob(%q, %q, %v) = %v, want %v", c.pattern, c.s, c.fold, got, c.want)
		}
		if got := globSlow(tmpl.elems, c.s, c.fold); got != c.want {
			t.Errorf("globSlow(%q, %q, %v) = %v, want %v", c.pattern, c.s, c.fold, got, c.want)
		}
	}
}

func TestARNPattern(t *testing.T) {
	cases := []struct {
		pattern, arn string
		want         bool
	}{
		{"*", "arn:aws:s3:::b/k", true},
		{"arn:aws:s3:::b/*", "arn:aws:s3:::b/k", true},
		{"arn:aws:s3:::b/*", "arn:aws:s3:::b", false},
		{"arn:aws:s3:::*", "arn:aws:s3:::b/k", true},
		{"arn:aws:*:*:*:*", "arn:aws:sqs:us-east-1:111122223333:q", true},
		{"arn:aws:sqs:*:111122223333:q", "arn:aws:sqs:eu-west-1:111122223333:q", true},
		{"arn:aws:sqs:*:111122223333:q", "arn:aws:sqs:eu-west-1:444455556666:q", false},
		{"arn:aws:sqs:us-*-1:111122223333:q", "arn:aws:sqs:us-east-1:111122223333:q", true},
		{"arn:aws:sqs:us-*-1:111122223333:q", "arn:aws:sqs:us-east:x-1:111122223333:q", false},
		{"arn:aws:sqs:*", "arn:aws:sqs:us-east-1:111122223333:q", true},
		{"arn:aws:lambda:*:*:function:f*", "arn:aws:lambda:us-east-1:1:function:f:alias", true},
		{"arn:aws:lambda:*:*:function:f?x", "arn:aws:lambda:us-east-1:1:function:f:x", true},
	}
	for _, c := range cases {
		tmpl := compileARNTemplate(c.pattern, true)
		ec := newEvalContext(&Request{})
		if got := tmpl.match(ec, c.arn, false); got != c.want {
			t.Errorf("%q matching %q = %v, want %v", c.pattern, c.arn, got, c.want)
		}
	}
}

func TestTemplateVariables(t *testing.T) {
	ec := newEvalContext(&Request{
		Principal: Principal{ARN: "arn:aws:iam::111122223333:user/path/alice", UserID: "AIDAX"},
		Context:   map[string][]string{"aws:PrincipalTag/team": {"blue"}, "multi": {"a", "b"}},
	})
	cases := []struct {
		pattern string
		want    string
		ok      bool
	}{
		{"${aws:username}", "alice", true},
		{"${aws:userid}", "AIDAX", true},
		{"${aws:PrincipalAccount}", "111122223333", true},
		{"${aws:PrincipalArn}", "arn:aws:iam::111122223333:user/path/alice", true},
		{"${aws:principaltag/TEAM}", "blue", true},
		{"${ aws:username }", "alice", true},
		{"x${*}y${?}z${$}", "x*y?z$", true},
		{"${missing, 'dflt'}", "dflt", true},
		{"${missing,''}", "", true},
		{"${missing}", "", false},
		{"${multi}", "", false},
		{"${multi, 'd'}", "d", true},
		{"no close ${aws:username", "no close ${aws:username", true},
		{"${}", "${}", true},
		{"${a, b}", "${a, b}", true},
		{"$plain", "$plain", true},
	}
	for _, c := range cases {
		tmpl := compileTemplate(c.pattern, false, true)
		got, ok := tmpl.text(ec)
		if ok != c.ok || got != c.want {
			t.Errorf("%q = %q, %v; want %q, %v", c.pattern, got, ok, c.want, c.ok)
		}
	}
}
