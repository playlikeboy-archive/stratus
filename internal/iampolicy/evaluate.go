package iampolicy

import (
	"strings"
)

// Principal is who makes a request.
type Principal struct {
	// ARN is the caller's ARN: an IAM user (arn:aws:iam::123456789012:user/
	// alice), the account root user (arn:aws:iam::123456789012:root), an
	// assumed-role session (arn:aws:sts::123456789012:assumed-role/Role/
	// session) or a federated user (arn:aws:sts::123456789012:
	// federated-user/name). Empty for an anonymous caller or a service.
	ARN string
	// Account is the caller's account; it defaults to the ARN's.
	Account string
	// UserID is the caller's unique id (aws:userid): AIDA... for a user,
	// AROA...:session for a role session.
	UserID string
	// SourceARN is the identity a session was made from: the role (with its
	// path) for an assumed-role session, the IAM user for a federated user.
	// For a role session it defaults to the role ARN without a path.
	SourceARN string
	// Service is the service principal, such as "events.amazonaws.com",
	// when an AWS service makes the request on its own behalf. Only
	// resource-based policies can allow such a request.
	Service string
	// Federated is the identity provider of a caller of
	// AssumeRoleWithWebIdentity or AssumeRoleWithSAML, such as
	// "cognito-identity.amazonaws.com" or an oidc-provider ARN. Only a
	// trust policy can allow such a request.
	Federated string
	// Unrestricted makes identity-based policies allow everything, as for
	// the account root user (whose ARN implies it). Explicit denies and the
	// resource-based policy of another account still apply.
	Unrestricted bool
}

// Request is what is being authorized.
type Request struct {
	Principal Principal
	// Action is the IAM action, such as "s3:PutObject".
	Action string
	// Resource is the resource's ARN, or "*" for actions without one.
	Resource string
	// ResourceAccount is the account owning the resource; it defaults to
	// the resource ARN's account. For ARNs without one (S3) set it, or the
	// request counts as within the principal's account.
	ResourceAccount string
	// Context holds the request's condition keys (aws:SourceIp,
	// s3:prefix, aws:CurrentTime...); key case does not matter. A key with
	// no values counts as missing. The keys about the principal
	// (aws:username, aws:userid, aws:PrincipalArn, aws:PrincipalAccount,
	// aws:PrincipalType, aws:PrincipalServiceName,
	// aws:PrincipalIsAWSService) are derived from Principal unless set
	// here.
	Context map[string][]string
}

// Policies are the policies that apply to a request.
type Policies struct {
	// Identity holds the principal's identity-based policies: its inline
	// and attached policies and, for a user, those of its groups.
	Identity []*Policy
	// Resource is the resource-based policy, nil when there is none.
	Resource *Policy
	// Boundary is the permissions boundary of the user or role, nil when
	// there is none.
	Boundary *Policy
	// Session holds the session policies passed when the session was made;
	// empty when none were. They combine as one policy.
	Session []*Policy
	// ResourceRequired makes the resource-based policy necessary even
	// within one account, as for role trust policies and KMS key policies:
	// a grant to the account then defers to the identity-based policies.
	ResourceRequired bool
}

// Decision is the outcome of an evaluation.
type Decision int

const (
	ImplicitDeny Decision = iota
	Allow
	ExplicitDeny
)

func (d Decision) String() string {
	switch d {
	case Allow:
		return "Allow"
	case ExplicitDeny:
		return "ExplicitDeny"
	}
	return "ImplicitDeny"
}

// PolicyType is a kind of policy.
type PolicyType int

const (
	NoPolicy PolicyType = iota
	IdentityBased
	ResourceBased
	PermissionsBoundary
	SessionPolicy
)

// String returns the policy type as AWS's messages name it.
func (t PolicyType) String() string {
	switch t {
	case IdentityBased:
		return "identity-based policy"
	case ResourceBased:
		return "resource-based policy"
	case PermissionsBoundary:
		return "permissions boundary"
	case SessionPolicy:
		return "session policy"
	}
	return "no policy"
}

func (t PolicyType) article() string {
	if t == IdentityBased {
		return "an "
	}
	return "a "
}

// Result is the outcome of Evaluate.
type Result struct {
	Decision Decision
	// PolicyType is, for ExplicitDeny, the kind of policy whose statement
	// denied; for ImplicitDeny, the kind of policy that failed to allow;
	// for Allow, the kind of policy that granted (IdentityBased also for
	// an Unrestricted principal, with no statement).
	PolicyType PolicyType
	// PolicyName, Sid and Statement (its index in the policy, -1 for
	// none) name the deciding statement for ExplicitDeny and Allow.
	PolicyName string
	Sid        string
	Statement  int
}

// Allowed reports whether the request is allowed.
func (r Result) Allowed() bool { return r.Decision == Allow }

// Evaluate decides a request as AWS's policy evaluation logic does:
//
//  1. An explicit Deny in any of the policies denies.
//  2. Within one account, an Allow in the identity-based policies (limited
//     by the permissions boundary and the session policies) or in the
//     resource-based policy allows. A resource-based grant to an IAM user,
//     to a session's own ARN, to a federated user or to "*" is not limited
//     by the boundary or session policies; a grant to the role of a session
//     (or to the user a federated user was made from) is; a grant to the
//     account only defers to the identity-based policies.
//  3. Across accounts, both the identity side and the resource-based policy
//     must allow.
//  4. Otherwise the request is implicitly denied.
//
// A service, federated or anonymous caller has no identity-based policies:
// only the resource-based policy can allow it. With ResourceRequired (trust
// and key policies) the resource-based policy must name the caller, its
// account or "*" even within one account.
func Evaluate(req *Request, ps Policies) Result {
	ec := newEvalContext(req)
	if r, ok := explicitDeny(ec, ps); ok {
		return r
	}

	who := &ec.who
	resPol, resSt, resMatch := allowedByResource(ec, ps.Resource)
	resResult := func() Result {
		return Result{Decision: Allow, PolicyType: ResourceBased, PolicyName: resPol.Name, Sid: resSt.sid, Statement: resSt.index}
	}
	if who.kind == kindService || who.kind == kindWebIdentity || who.kind == kindAnonymous {
		if resMatch != matchNone {
			return resResult()
		}
		return Result{Decision: ImplicitDeny, PolicyType: ResourceBased, Statement: -1}
	}

	// The identity side: identity-based policies, limited by the boundary
	// and the session policies.
	idResult := Result{Decision: Allow, PolicyType: IdentityBased, Statement: -1}
	identityOK, boundaryOK, sessionOK := true, true, true
	if !who.unrestricted {
		if p, st := firstAllow(ec, ps.Identity); st != nil {
			idResult.PolicyName, idResult.Sid, idResult.Statement = p.Name, st.sid, st.index
		} else {
			identityOK = false
		}
		if ps.Boundary != nil {
			_, st := firstAllow(ec, []*Policy{ps.Boundary})
			boundaryOK = st != nil
		}
		if len(ps.Session) > 0 {
			_, st := firstAllow(ec, ps.Session)
			sessionOK = st != nil
		}
	}
	identitySide := identityOK && boundaryOK && sessionOK
	idFailure := IdentityBased
	switch {
	case !identityOK:
	case !boundaryOK:
		idFailure = PermissionsBoundary
	case !sessionOK:
		idFailure = SessionPolicy
	}
	deny := func(t PolicyType) Result { return Result{Decision: ImplicitDeny, PolicyType: t, Statement: -1} }

	resAccount := req.ResourceAccount
	if resAccount == "" {
		if a, ok := parseARN(req.Resource); ok {
			resAccount = a.account
		}
	}
	if resAccount != "" && who.account != "" && resAccount != who.account {
		// Cross-account: both accounts must allow.
		if !identitySide {
			return deny(idFailure)
		}
		if resMatch == matchNone {
			return deny(ResourceBased)
		}
		return resResult()
	}

	if identitySide && (resMatch != matchNone || !ps.ResourceRequired) {
		return idResult
	}
	switch resMatch {
	case matchDirect:
		return resResult()
	case matchSource:
		// A grant to the role of a session, or to the user a federated
		// user came from, is limited by the boundary and session policies.
		if boundaryOK && sessionOK {
			return resResult()
		}
		if !boundaryOK {
			return deny(PermissionsBoundary)
		}
		return deny(SessionPolicy)
	case matchNone:
		if ps.ResourceRequired {
			return deny(ResourceBased)
		}
	}
	// A grant to the account defers to the identity side, which failed.
	return deny(idFailure)
}

// explicitDeny finds the first Deny statement that applies, looking at the
// identity-based policies, the resource-based policy, the boundary and the
// session policies in that order.
func explicitDeny(ec *evalContext, ps Policies) (Result, bool) {
	check := func(t PolicyType, policies []*Policy) (Result, bool) {
		for _, p := range policies {
			if p == nil {
				continue
			}
			for _, st := range p.statements {
				if !st.deny || !st.appliesTo(ec) {
					continue
				}
				if t == ResourceBased && !st.denyCoversPrincipal(ec, ps.Boundary != nil) {
					continue
				}
				return Result{Decision: ExplicitDeny, PolicyType: t, PolicyName: p.Name, Sid: st.sid, Statement: st.index}, true
			}
		}
		return Result{}, false
	}
	if r, ok := check(IdentityBased, ps.Identity); ok {
		return r, true
	}
	if r, ok := check(ResourceBased, []*Policy{ps.Resource}); ok {
		return r, true
	}
	if r, ok := check(PermissionsBoundary, []*Policy{ps.Boundary}); ok {
		return r, true
	}
	return check(SessionPolicy, ps.Session)
}

// firstAllow returns the first Allow statement of policies that applies.
// The Principal element is not consulted: these are not resource policies.
func firstAllow(ec *evalContext, policies []*Policy) (*Policy, *statement) {
	for _, p := range policies {
		for _, st := range p.statements {
			if !st.deny && st.appliesTo(ec) {
				return p, st
			}
		}
	}
	return nil, nil
}

// allowedByResource finds the Allow statement of the resource-based policy
// that grants the request most directly.
func allowedByResource(ec *evalContext, p *Policy) (*Policy, *statement, principalMatch) {
	if p == nil {
		return nil, nil, matchNone
	}
	var best *statement
	bestMatch := matchNone
	for _, st := range p.statements {
		if st.deny {
			continue
		}
		m := st.allowMatchesPrincipal(ec)
		if m <= bestMatch || !st.appliesTo(ec) {
			continue
		}
		best, bestMatch = st, m
		if m == matchDirect {
			break
		}
	}
	return p, best, bestMatch
}

// appliesTo reports whether the statement's action, resource and conditions
// match the request.
func (st *statement) appliesTo(ec *evalContext) bool {
	matched := false
	for i := range st.actions {
		if st.actions[i].match(ec, ec.req.Action, true) {
			matched = true
			break
		}
	}
	if matched == st.notAction {
		return false
	}
	if !st.anyResource {
		matched = false
		for i := range st.resources {
			if st.resources[i].match(ec, ec.req.Resource, false) {
				matched = true
				break
			}
		}
		if matched == st.notResource {
			return false
		}
	}
	for _, c := range st.conditions {
		if !c.eval(ec) {
			return false
		}
	}
	return true
}

// allowMatchesPrincipal tells how an Allow statement of a resource-based
// policy names the caller. A statement without a Principal names no one.
func (st *statement) allowMatchesPrincipal(ec *evalContext) principalMatch {
	if st.principals == nil {
		return matchNone
	}
	return st.principals.match(&ec.who)
}

// denyCoversPrincipal reports whether a Deny statement of a resource-based
// policy covers the caller. With NotPrincipal, AWS checks the caller's
// account and then the caller (for a session: its role or the session), so
// the statement exempts the caller only if it lists both; and a principal
// with a permissions boundary is always denied (IAM User Guide,
// NotPrincipal).
func (st *statement) denyCoversPrincipal(ec *evalContext, hasBoundary bool) bool {
	if st.principals == nil {
		return false
	}
	if !st.notPrincipal {
		return st.principals.match(&ec.who) != matchNone
	}
	if hasBoundary {
		return true
	}
	return !st.principals.exempts(&ec.who)
}

// principalMatch says how a resource-based policy names the caller, from the
// weakest grant to the strongest.
type principalMatch int

const (
	matchNone    principalMatch = iota
	matchAccount                // the caller's account: defers to its identity-based policies
	matchSource                 // the role of a session or the user of a federated user
	matchDirect                 // the caller itself, or "*"
)

func (ps *principalSet) match(w *who) principalMatch {
	best := matchNone
	if ps.all {
		return matchDirect
	}
	switch w.kind {
	case kindService:
		for _, s := range ps.service {
			if strings.EqualFold(s, w.service) {
				return matchDirect
			}
		}
		return matchNone
	case kindWebIdentity:
		for _, f := range ps.federated {
			if f == w.federated {
				return matchDirect
			}
		}
		return matchNone
	case kindAnonymous:
		return matchNone
	}
	for _, entry := range ps.aws {
		if m := w.matchAWS(entry); m > best {
			best = m
		}
	}
	return best
}

// exempts reports whether a NotPrincipal lists both the caller's account
// and the caller (or, for a session, its role).
func (ps *principalSet) exempts(w *who) bool {
	if w.kind == kindService {
		for _, s := range ps.service {
			if strings.EqualFold(s, w.service) {
				return true
			}
		}
		return false
	}
	if w.kind == kindAnonymous || w.kind == kindWebIdentity {
		return false
	}
	account, self := false, false
	for _, entry := range ps.aws {
		switch w.matchAWS(entry) {
		case matchAccount:
			account = true
		case matchDirect, matchSource:
			// The root user is its account.
			self, account = true, account || w.kind == kindRoot
		}
	}
	return account && self
}

// matchAWS compares an "AWS" principal entry with the caller. Wildcards are
// not allowed in principals, so the comparison is exact.
func (w *who) matchAWS(entry string) principalMatch {
	if isAccountID(entry) {
		if entry == w.account {
			if w.kind == kindRoot {
				return matchDirect
			}
			return matchAccount
		}
		return matchNone
	}
	if entry == w.arn || (w.userID != "" && entry == w.userID) {
		return matchDirect
	}
	if w.kind == kindSession && w.roleID != "" && entry == w.roleID {
		return matchSource
	}
	a, ok := parseARN(entry)
	if !ok || a.account != w.account {
		return matchNone
	}
	switch {
	case a.service == "iam" && a.resource == "root":
		if w.kind == kindRoot {
			return matchDirect
		}
		return matchAccount
	case w.kind == kindSession && a.service == "iam" && strings.HasPrefix(a.resource, "role/"):
		if entry == w.sourceARN || lastSegment(a.resource) == w.roleName {
			return matchSource
		}
	case w.kind == kindFederatedUser && entry == w.sourceARN:
		return matchSource
	}
	return matchNone
}

func isAccountID(s string) bool {
	if len(s) != 12 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

type arn struct {
	partition, service, region, account, resource string
}

func parseARN(s string) (arn, bool) {
	parts := strings.SplitN(s, ":", 6)
	if len(parts) != 6 || parts[0] != "arn" {
		return arn{}, false
	}
	return arn{parts[1], parts[2], parts[3], parts[4], parts[5]}, true
}

func lastSegment(s string) string {
	return s[strings.LastIndexByte(s, '/')+1:]
}
