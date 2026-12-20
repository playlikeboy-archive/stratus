package iampolicy

import "testing"

func TestMessage(t *testing.T) {
	req := &Request{Principal: Principal{ARN: "arn:aws:iam::123456789012:user/alice"}, Action: "s3:PutObject", Resource: "arn:aws:s3:::bucket/key"}
	cases := []struct {
		result Result
		want   string
	}{
		{Result{Decision: ImplicitDeny, PolicyType: IdentityBased, Statement: -1},
			`User: arn:aws:iam::123456789012:user/alice is not authorized to perform: s3:PutObject on resource: "arn:aws:s3:::bucket/key" because no identity-based policy allows the s3:PutObject action`},
		{Result{Decision: ImplicitDeny, PolicyType: ResourceBased, Statement: -1},
			`User: arn:aws:iam::123456789012:user/alice is not authorized to perform: s3:PutObject on resource: "arn:aws:s3:::bucket/key" because no resource-based policy allows the s3:PutObject action`},
		{Result{Decision: ImplicitDeny, PolicyType: PermissionsBoundary, Statement: -1},
			`User: arn:aws:iam::123456789012:user/alice is not authorized to perform: s3:PutObject on resource: "arn:aws:s3:::bucket/key" because no permissions boundary allows the s3:PutObject action`},
		{Result{Decision: ImplicitDeny, PolicyType: SessionPolicy, Statement: -1},
			`User: arn:aws:iam::123456789012:user/alice is not authorized to perform: s3:PutObject on resource: "arn:aws:s3:::bucket/key" because no session policy allows the s3:PutObject action`},
		{Result{Decision: ExplicitDeny, PolicyType: ResourceBased, PolicyName: "bucket", Statement: 0},
			`User: arn:aws:iam::123456789012:user/alice is not authorized to perform: s3:PutObject on resource: "arn:aws:s3:::bucket/key" with an explicit deny in a resource-based policy`},
		{Result{Decision: ExplicitDeny, PolicyType: IdentityBased, PolicyName: "arn:aws:iam::123456789012:policy/DenyS3", Statement: 2},
			`User: arn:aws:iam::123456789012:user/alice is not authorized to perform: s3:PutObject on resource: "arn:aws:s3:::bucket/key" with an explicit deny in an identity-based policy: arn:aws:iam::123456789012:policy/DenyS3`},
		{Result{Decision: ExplicitDeny, PolicyType: PermissionsBoundary, Statement: 0},
			`User: arn:aws:iam::123456789012:user/alice is not authorized to perform: s3:PutObject on resource: "arn:aws:s3:::bucket/key" with an explicit deny in a permissions boundary`},
		{Result{Decision: ExplicitDeny, PolicyType: SessionPolicy, Statement: 0},
			`User: arn:aws:iam::123456789012:user/alice is not authorized to perform: s3:PutObject on resource: "arn:aws:s3:::bucket/key" with an explicit deny in a session policy`},
		{Result{Decision: Allow, PolicyType: IdentityBased}, ``},
	}
	for _, c := range cases {
		if got := Message(req, c.result); got != c.want {
			t.Errorf("Message(%+v) =\n%s\nwant\n%s", c.result, got, c.want)
		}
	}

	anon := &Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k"}
	if got, want := Message(anon, Result{Decision: ImplicitDeny, PolicyType: ResourceBased}), `User: anonymous is not authorized to perform: s3:GetObject on resource: "arn:aws:s3:::b/k" because no resource-based policy allows the s3:GetObject action`; got != want {
		t.Errorf("anonymous: %s", got)
	}
}

func TestResultString(t *testing.T) {
	cases := []struct {
		r    Result
		want string
	}{
		{Result{Decision: ImplicitDeny, PolicyType: PermissionsBoundary, Statement: -1}, "ImplicitDeny: no permissions boundary allows"},
		{Result{Decision: ExplicitDeny, PolicyType: ResourceBased, PolicyName: "bucket-policy", Sid: "DenyAll", Statement: 1}, `ExplicitDeny: resource-based policy "bucket-policy" statement 1 (Sid "DenyAll")`},
		{Result{Decision: Allow, PolicyType: IdentityBased, Statement: -1}, "Allow: identity-based policy"},
	}
	for _, c := range cases {
		if got := c.r.String(); got != c.want {
			t.Errorf("String() = %q, want %q", got, c.want)
		}
	}
}

// Parsing and evaluating end to end, as a caller does.
func TestEndToEnd(t *testing.T) {
	policy, err := Parse(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:Get*","Resource":"arn:aws:s3:::bucket/*"}]}`)
	if err != nil {
		t.Fatal(err)
	}
	policy.Name = "arn:aws:iam::123456789012:policy/Read"
	req := &Request{Principal: Principal{ARN: "arn:aws:iam::123456789012:user/alice"}, Action: "s3:PutObject", Resource: "arn:aws:s3:::bucket/key"}
	r := Evaluate(req, Policies{Identity: []*Policy{policy}})
	if r.Allowed() {
		t.Fatal("PutObject allowed")
	}
	want := `User: arn:aws:iam::123456789012:user/alice is not authorized to perform: s3:PutObject on resource: "arn:aws:s3:::bucket/key" because no identity-based policy allows the s3:PutObject action`
	if got := Message(req, r); got != want {
		t.Errorf("Message = %s", got)
	}
}
