package server

import (
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/iam"
	"github.com/stratus-emulator/stratus/internal/iampolicy"
)

// IAMMode says what the emulator does with IAM policies.
type IAMMode int

const (
	// IAMOff evaluates no policy: every request is allowed. The default.
	IAMOff IAMMode = iota
	// IAMLog evaluates the policies of every request and allows it
	// whatever they say; what would have been denied is logged and kept
	// (Server.IAMDenials, GET /_stratus/iam/denials).
	IAMLog
	// IAMEnforce denies a request the policies do not allow, with the
	// service's own access-denied error.
	IAMEnforce
)

func (m IAMMode) String() string {
	switch m {
	case IAMLog:
		return "log"
	case IAMEnforce:
		return "enforce"
	}
	return "off"
}

// ParseIAMMode reads a mode as the -enforce-iam flag takes it: "true",
// "on" or "enforce"; "log"; "false", "off" or nothing.
func ParseIAMMode(s string) (IAMMode, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "false", "off", "0", "no":
		return IAMOff, nil
	case "log":
		return IAMLog, nil
	case "true", "on", "enforce", "1", "yes":
		return IAMEnforce, nil
	}
	return IAMOff, fmt.Errorf("unknown IAM mode %q: use enforce, log or off", s)
}

// IAMDenial is a request IAM denied, or in the log mode would have denied.
type IAMDenial struct {
	// Time is when it was first denied; Count how many times since.
	Time  time.Time `json:"time"`
	Count int       `json:"count"`
	// Account is the account the request acted in.
	Account string `json:"account"`
	// Principal is the caller's ARN, the identity provider of a web
	// identity or SAML request, or "anonymous".
	Principal string `json:"principal"`
	// Action and Resource are the missing permission.
	Action   string `json:"action"`
	Resource string `json:"resource"`
	// Reason says which kind of policy denied or failed to allow.
	Reason string `json:"reason"`
	// Message is the text of AWS's AccessDenied error.
	Message string `json:"message"`
	// Enforced reports whether the request was refused; false in log mode.
	Enforced bool `json:"enforced"`
}

// maxDenials bounds the denials kept; the oldest go first.
const maxDenials = 1000

// maxParsedPolicies bounds the cache of parsed documents.
const maxParsedPolicies = 4096

// enforcer is the awsapi.Authorizer of an emulator with IAM enforcement:
// the one place where a request's caller, its policies and the access a
// service asks about meet.
type enforcer struct {
	server *Server
	mode   IAMMode

	mu sync.Mutex
	// parsed caches the parsed form of a document, by its name and text:
	// a document that changes is another entry, so nothing is ever stale.
	parsed  map[string]parsedPolicy
	denials []*IAMDenial
	byKey   map[string]*IAMDenial
}

type parsedPolicy struct {
	policy *iampolicy.Policy
	err    error
}

func newEnforcer(s *Server, mode IAMMode) *enforcer {
	return &enforcer{server: s, mode: mode, parsed: map[string]parsedPolicy{}, byKey: map[string]*IAMDenial{}}
}

// parse returns the parsed document, named name in messages and logs.
func (e *enforcer) parse(name, document string) (*iampolicy.Policy, error) {
	key := name + "\x00" + document
	e.mu.Lock()
	p, ok := e.parsed[key]
	e.mu.Unlock()
	if ok {
		return p.policy, p.err
	}
	p.policy, p.err = iampolicy.Parse(document)
	if p.err == nil {
		p.policy.Name = name
	}
	e.mu.Lock()
	if len(e.parsed) >= maxParsedPolicies {
		clear(e.parsed)
	}
	e.parsed[key] = p
	e.mu.Unlock()
	return p.policy, p.err
}

// subject is the caller of a request with the policies that apply to it.
type subject struct {
	principal iampolicy.Principal
	policies  iampolicy.Policies
	tags      map[string]string
	temporary bool // the credentials are temporary ones
	// broken names a policy of the caller that cannot be read. AWS refuses
	// such a document when it is saved; one that is stored all the same
	// (through the manifest, or saved before a release that reads more)
	// denies every request of its holder rather than silently allow them.
	broken string
}

// allowAll and allowNothing stand for policies the emulator makes up.
const (
	allowAll     = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`
	allowNothing = `{"Version":"2012-10-17","Statement":[]}`
)

// awsManagedDocuments are the AWS managed policies the emulator knows the
// document of. The others are attachable but grant nothing: stratus does
// not ship AWS's documents.
var awsManagedDocuments = map[string]string{
	"arn:aws:iam::aws:policy/AdministratorAccess": allowAll,
}

func (e *enforcer) add(sub *subject, into *[]*iampolicy.Policy, d iam.PolicyDocument) {
	doc := d.Document
	if d.AWSManaged {
		if known, ok := awsManagedDocuments[d.ARN]; ok {
			doc = known
		}
	}
	p, err := e.parse(d.Name, doc)
	if err != nil {
		if sub.broken == "" {
			sub.broken = "the policy " + strconv.Quote(d.Name) + " cannot be evaluated: " + err.Error()
		}
		return
	}
	*into = append(*into, p)
}

// attach gives sub the identity-based policies and the boundary of perms.
func (e *enforcer) attach(sub *subject, perms iam.Permissions) {
	for _, d := range perms.Identity {
		e.add(sub, &sub.policies.Identity, d)
	}
	if perms.Boundary != nil {
		var boundary []*iampolicy.Policy
		d := *perms.Boundary
		if d.Document == "" {
			// The boundary names a policy that is gone: it allows nothing.
			d.Document = allowNothing
		}
		e.add(sub, &boundary, d)
		if len(boundary) == 1 {
			sub.policies.Boundary = boundary[0]
		}
	}
	sub.tags = perms.Tags
}

// subjectOf works out who c is and which policies apply to it.
func (e *enforcer) subjectOf(c awsapi.Caller) *subject {
	sub := &subject{}
	if c.PrincipalARN == "" {
		return sub // anonymous: only a resource-based policy can allow it
	}
	sub.principal = iampolicy.Principal{ARN: c.PrincipalARN, Account: c.Account}
	if !c.Issued {
		// A key the emulator did not issue is the account's root user,
		// which identity-based policies do not restrict.
		return sub
	}
	s := e.server
	identities := s.iamOf(c.Account)
	sess, isSession := s.tokens.Session(c.AccessKeyID)
	if !isSession {
		e.attachUser(sub, identities, c.PrincipalARN)
		return sub
	}
	sub.temporary = true
	switch sess.Kind {
	case "session":
		// GetSessionToken: the user's own permissions.
		sub.principal.ARN = sess.SourceARN
		e.attachUser(sub, identities, sess.SourceARN)
		return sub
	case "federated":
		// GetFederationToken: the permissions of the user who asked for
		// the token, limited to the session policies; without one the
		// federated user has no permissions of its own.
		sub.principal.UserID, sub.principal.SourceARN = sess.UserID, sess.SourceARN
		if strings.HasSuffix(sess.SourceARN, ":root") {
			e.add(sub, &sub.policies.Identity, iam.PolicyDocument{Name: "root", Document: allowAll})
		} else {
			e.attachUser(sub, identities, sess.SourceARN)
		}
		e.attachSession(sub, identities, sess.Policy, sess.PolicyARNs)
		if len(sub.policies.Session) == 0 {
			e.add(sub, &sub.policies.Session, iam.PolicyDocument{Name: "no session policy", Document: allowNothing})
		}
	default: // an assumed role
		sub.principal.UserID, sub.principal.SourceARN = sess.UserID, sess.SourceARN
		name := sess.SourceARN[strings.LastIndex(sess.SourceARN, "/")+1:]
		if identities != nil {
			if perms, ok := identities.RolePermissions(name); ok && perms.ARN == sess.SourceARN {
				e.attach(sub, perms)
			}
		}
		e.attachSession(sub, identities, sess.Policy, sess.PolicyARNs)
	}
	for k, v := range sess.Tags {
		if sub.tags == nil {
			sub.tags = map[string]string{}
		}
		sub.tags[k] = v
	}
	return sub
}

func (e *enforcer) attachUser(sub *subject, identities *iam.Service, arn string) {
	if strings.HasSuffix(arn, ":root") || identities == nil {
		return
	}
	if perms, ok := identities.UserPermissions(arn); ok {
		sub.principal.UserID = perms.ID
		e.attach(sub, perms)
	}
}

func (e *enforcer) attachSession(sub *subject, identities *iam.Service, inline string, arns []string) {
	if inline != "" {
		e.add(sub, &sub.policies.Session, iam.PolicyDocument{Name: "session policy", Document: inline})
	}
	for _, arn := range arns {
		d := iam.PolicyDocument{Name: arn, ARN: arn, Document: allowNothing, AWSManaged: strings.HasPrefix(arn, "arn:aws:iam::aws:")}
		if identities != nil {
			if found, ok := identities.PolicyDocumentOf(arn); ok {
				d = found
			}
		}
		e.add(sub, &sub.policies.Session, d)
	}
}

// Authorize implements awsapi.Authorizer. In the log mode it never denies.
func (e *enforcer) Authorize(r *http.Request, accesses ...awsapi.Access) *awsapi.Denial {
	c := e.server.Caller(r)
	if c.Internal {
		return nil
	}
	var sub *subject
	global := e.globalKeys(r)
	for _, a := range accesses {
		var who *subject
		switch {
		case a.Federated != "":
			who = &subject{principal: iampolicy.Principal{Federated: a.Federated}}
		default:
			if sub == nil {
				sub = e.subjectOf(c)
			}
			who = sub
		}
		if d := e.check(c.Account, who, a, global); d != nil {
			return d
		}
	}
	return nil
}

// globalKeys are the condition keys of the request itself that stratus can
// know. The keys about the network (aws:SourceIp, aws:SourceVpc,
// aws:SourceVpce, aws:VpcSourceIp) are left out: a condition on one of
// them never matches.
func (e *enforcer) globalKeys(r *http.Request) map[string][]string {
	now := e.server.clock.Now().UTC()
	keys := map[string][]string{
		"aws:CurrentTime":     {now.Format("2006-01-02T15:04:05Z")},
		"aws:EpochTime":       {strconv.FormatInt(now.Unix(), 10)},
		"aws:SecureTransport": {strconv.FormatBool(r.TLS != nil)},
		"aws:RequestedRegion": {requestedRegion(r, e.server.identity.Region)},
		"aws:ViaAWSService":   {"false"},
	}
	if ua := r.UserAgent(); ua != "" {
		keys["aws:UserAgent"] = []string{ua}
	}
	if ref := r.Referer(); ref != "" {
		keys["aws:Referer"] = []string{ref}
	}
	return keys
}

// requestedRegion is the region of the request's credential scope, else
// the emulator's.
func requestedRegion(r *http.Request, deflt string) string {
	credential := r.URL.Query().Get("X-Amz-Credential")
	if _, rest, ok := strings.Cut(r.Header.Get("Authorization"), "Credential="); ok {
		credential, _, _ = strings.Cut(rest, ",")
	}
	if parts := strings.Split(strings.TrimSpace(credential), "/"); len(parts) >= 5 && parts[2] != "" {
		return parts[2]
	}
	return deflt
}

// check evaluates one access of who and records a denial.
func (e *enforcer) check(account string, who *subject, a awsapi.Access, global map[string][]string) *awsapi.Denial {
	req := &iampolicy.Request{
		Principal: who.principal, Action: a.Action, Resource: a.Resource, ResourceAccount: a.ResourceAccount,
		Context: make(map[string][]string, len(global)+len(a.Context)+len(who.tags)+2),
	}
	for k, v := range global {
		req.Context[k] = v
	}
	for k, v := range who.tags {
		req.Context["aws:PrincipalTag/"+k] = []string{v}
	}
	if who.temporary {
		req.Context["aws:MultiFactorAuthPresent"] = []string{"false"}
	}
	resourceAccount := a.ResourceAccount
	if resourceAccount == "" {
		resourceAccount = awsapi.ARNAccount(a.Resource)
	}
	if resourceAccount == "" && a.Resource == "*" {
		resourceAccount = account
	}
	if resourceAccount != "" {
		req.Context["aws:ResourceAccount"] = []string{resourceAccount}
	}
	for k, v := range a.Context {
		req.Context[k] = v
	}

	policies := who.policies
	policies.ResourceRequired = a.PolicyRequired
	broken := who.broken
	if a.Policy != "" {
		p, err := e.parse("resource-based policy", a.Policy)
		switch {
		case err == nil:
			policies.Resource = p
		case strings.HasSuffix(who.principal.ARN, ":root") && who.principal.Account == resourceAccount:
			// The root user of the account that owns the resource is not
			// shut out by a policy stratus cannot read: it can still
			// replace or delete it.
		case broken == "":
			broken = "the resource-based policy of " + a.Resource + " cannot be evaluated: " + err.Error()
		}
	}

	var reason, message string
	if broken != "" {
		reason = "ExplicitDeny: " + broken
		message = callerName(&req.Principal) + " is not authorized to perform: " + a.Action + " on resource: \"" +
			a.Resource + "\" because " + broken
	} else {
		res := iampolicy.Evaluate(req, policies)
		if res.Allowed() {
			return nil
		}
		reason, message = res.String(), iampolicy.Message(req, res)
	}
	e.record(account, principalName(&req.Principal), a, reason, message)
	if e.mode != IAMEnforce {
		return nil
	}
	return &awsapi.Denial{Access: a, Message: message}
}

func principalName(p *iampolicy.Principal) string {
	switch {
	case p.ARN != "":
		return p.ARN
	case p.Service != "":
		return p.Service
	case p.Federated != "":
		return p.Federated
	}
	return "anonymous"
}

func callerName(p *iampolicy.Principal) string {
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

// record keeps a denial and logs it, once for each principal, action,
// resource and reason.
func (e *enforcer) record(account, principal string, a awsapi.Access, reason, message string) {
	key := principal + "\x00" + a.Action + "\x00" + a.Resource + "\x00" + reason
	enforced := e.mode == IAMEnforce
	e.mu.Lock()
	if d, ok := e.byKey[key]; ok {
		d.Count++
		e.mu.Unlock()
		return
	}
	d := &IAMDenial{Time: e.server.clock.Now().UTC(), Count: 1, Account: account, Principal: principal,
		Action: a.Action, Resource: a.Resource, Reason: reason, Message: message, Enforced: enforced}
	if len(e.denials) >= maxDenials {
		old := e.denials[0]
		e.denials = e.denials[1:]
		for k, v := range e.byKey {
			if v == old {
				delete(e.byKey, k)
				break
			}
		}
	}
	e.denials = append(e.denials, d)
	e.byKey[key] = d
	e.mu.Unlock()
	text := "iam: denied"
	if !enforced {
		text = "iam: would deny"
	}
	slog.Warn(text, "principal", principal, "action", a.Action, "resource", a.Resource, "reason", reason)
}

func (e *enforcer) list() []IAMDenial {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]IAMDenial, len(e.denials))
	for i, d := range e.denials {
		out[i] = *d
	}
	return out
}

func (e *enforcer) clear() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.denials = nil
	clear(e.byKey)
}

// IAMMode is what the emulator does with IAM policies.
func (s *Server) IAMMode() IAMMode {
	if s.enforcer == nil {
		return IAMOff
	}
	return s.enforcer.mode
}

// IAMDenials lists the requests IAM denied, or in the log mode would have
// denied, oldest first: each names the missing permission. A denial that
// repeats is listed once, with its count. Empty when IAM is off.
func (s *Server) IAMDenials() []IAMDenial {
	if s.enforcer == nil {
		return nil
	}
	return s.enforcer.list()
}

// ClearIAMDenials forgets the denials; Reset does too.
func (s *Server) ClearIAMDenials() {
	if s.enforcer != nil {
		s.enforcer.clear()
	}
}

func (s *Server) handleIAMDenials(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodDelete {
		s.ClearIAMDenials()
		w.WriteHeader(http.StatusNoContent)
		return
	}
	denials := s.IAMDenials()
	if denials == nil {
		denials = []IAMDenial{}
	}
	awsapi.WriteJSON(w, "application/json", http.StatusOK, map[string]any{
		"mode":    s.IAMMode().String(),
		"denials": denials,
	})
}
