package iampolicy

import (
	"strconv"
	"strings"
)

// Message renders AWS's AccessDenied message for a denied request:
//
//	User: arn:aws:iam::123456789012:user/alice is not authorized to perform: s3:PutObject on resource: "arn:aws:s3:::bucket/key" because no identity-based policy allows the s3:PutObject action
//
// or, for an explicit deny, "... with an explicit deny in a resource-based
// policy". As AWS does, an explicit deny in an identity-based policy names
// the policy when it has a name. It returns "" for an allowed request.
func Message(req *Request, r Result) string {
	if r.Decision == Allow {
		return ""
	}
	var b strings.Builder
	b.WriteString(callerLabel(&req.Principal))
	b.WriteString(" is not authorized to perform: ")
	b.WriteString(req.Action)
	if req.Resource != "" {
		b.WriteString(` on resource: "`)
		b.WriteString(req.Resource)
		b.WriteString(`"`)
	}
	t := r.PolicyType
	if t == NoPolicy {
		t = IdentityBased
	}
	if r.Decision == ExplicitDeny {
		b.WriteString(" with an explicit deny in ")
		b.WriteString(t.article())
		b.WriteString(t.String())
		if t == IdentityBased && r.PolicyName != "" {
			b.WriteString(": ")
			b.WriteString(r.PolicyName)
		}
		return b.String()
	}
	b.WriteString(" because no ")
	b.WriteString(t.String())
	b.WriteString(" allows the ")
	b.WriteString(req.Action)
	b.WriteString(" action")
	return b.String()
}

func callerLabel(p *Principal) string {
	switch {
	case p.ARN != "":
		return "User: " + p.ARN
	case p.Service != "":
		return "Service: " + p.Service
	case p.Federated != "":
		return "Federated: " + p.Federated
	}
	return "User: anonymous"
}

// String describes the result for logs, naming the deciding policy and
// statement: "ImplicitDeny: no identity-based policy allows" or
// "ExplicitDeny: resource-based policy \"bucket-policy\" statement 1 (Sid
// \"DenyAll\")".
func (r Result) String() string {
	var b strings.Builder
	b.WriteString(r.Decision.String())
	if r.Decision == ImplicitDeny {
		b.WriteString(": no ")
		b.WriteString(r.PolicyType.String())
		b.WriteString(" allows")
		return b.String()
	}
	b.WriteString(": ")
	b.WriteString(r.PolicyType.String())
	if r.PolicyName != "" {
		b.WriteString(" ")
		b.WriteString(strconv.Quote(r.PolicyName))
	}
	if r.Statement >= 0 {
		b.WriteString(" statement ")
		b.WriteString(strconv.Itoa(r.Statement))
		if r.Sid != "" {
			b.WriteString(" (Sid ")
			b.WriteString(strconv.Quote(r.Sid))
			b.WriteString(")")
		}
	}
	return b.String()
}
