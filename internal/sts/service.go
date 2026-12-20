// Package sts emulates the AWS Security Token Service over the query
// protocol. It hands out temporary credentials and remembers whose they are,
// so that GetCallerIdentity answers for the role a client assumed. It never
// checks a signature. Unless IAM enforcement is on (see authz.go) it never
// evaluates a policy either: any caller may assume any role.
package sts

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"sync"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/awsquery"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/iam"
)

const namespace = "https://sts.amazonaws.com/doc/2011-06-15/"

// Service issues and remembers the temporary credentials of one emulator,
// for every account of it: a role is assumed in the account its ARN names,
// whichever account the caller is in.
type Service struct {
	identity awsapi.Identity // the default account
	clock    clock.Clock
	iam      *iam.Service // the default account's IAM
	// iamOf and accountOfKey are set by SetAccounts in an emulator with
	// several accounts.
	iamOf        func(account string) *iam.Service
	accountOfKey func(accessKeyID string) string

	// authz is set when IAM enforcement is on; nil checks nothing.
	authz awsapi.Authorizer
	// faults is set when faults can be injected; nil injects none.
	faults awsapi.FaultInjector

	mu       sync.Mutex
	sessions map[string]*session // by access key id
}

// session is the identity a set of temporary credentials stands for.
type session struct {
	secret, token string
	expires       time.Time
	userID, arn   string
	account       string // the account the credentials act in
	// kind is how the credentials were obtained: "role" for an assumed role,
	// "session" for GetSessionToken, "federated" for GetFederationToken.
	kind string
	// source is the identity the session was made from: the role, with its
	// path, of an assumed role; the user (or the account's root user) who
	// asked for a session or federation token.
	source string
	// policy and policyARNs are the session policies passed when the
	// session was made.
	policy     string
	policyARNs []string
	// tags are the session tags (aws:PrincipalTag).
	tags map[string]string
}

// New returns the STS of an emulator whose roles and users are those of
// identities.
func New(identity awsapi.Identity, c clock.Clock, identities *iam.Service) *Service {
	return &Service{identity: identity, clock: c, iam: identities, sessions: map[string]*session{}}
}

// SetAccounts tells the service about the emulator's accounts: iamOf returns
// the IAM of an account, nil when the emulator has no such account, and
// accountOfKey the account an access key acts in. The account of a request
// itself is its awsapi.Caller's.
func (s *Service) SetAccounts(iamOf func(account string) *iam.Service, accountOfKey func(accessKeyID string) string) {
	s.iamOf, s.accountOfKey = iamOf, accountOfKey
}

// identities is the IAM of account; nil when the emulator has none.
func (s *Service) identities(account string) *iam.Service {
	if s.iamOf != nil {
		return s.iamOf(account)
	}
	if account == s.identity.Account {
		return s.iam
	}
	return nil
}

// accountOf is the account the request acts in.
func (s *Service) accountOf(q *awsquery.Request) string {
	if c, ok := awsapi.CallerOf(q.HTTP.Context()); ok && c.Account != "" {
		return c.Account
	}
	return s.identity.Account
}

// Session describes temporary credentials this service issued.
type Session struct {
	// Account is the account the credentials act in.
	Account string
	// ARN is the assumed-role or federated session, or, for GetSessionToken,
	// the user the session is of.
	ARN string
	// Expired reports whether the credentials are past their expiration.
	Expired bool
	// Kind is how the credentials were obtained: "role" for an assumed
	// role, "session" for GetSessionToken, "federated" for
	// GetFederationToken.
	Kind string
	// UserID is the session's unique id: "AROA...:session-name" for a role.
	UserID string
	// SourceARN is the identity the session was made from: the role, with
	// its path, of an assumed role; the user, or the account's root user,
	// who asked for a session or federation token.
	SourceARN string
	// Policy and PolicyARNs are the session policies passed when the
	// session was made: an inline document and managed policies.
	Policy     string
	PolicyARNs []string
	// Tags are the session tags.
	Tags map[string]string
}

// Session finds the temporary credentials with the access key id.
func (s *Service) Session(accessKeyID string) (Session, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[accessKeyID]
	if !ok {
		return Session{}, false
	}
	return Session{Account: sess.account, ARN: sess.arn, Expired: !s.clock.Now().Before(sess.expires),
		Kind: sess.kind, UserID: sess.userID, SourceARN: sess.source, Policy: sess.policy,
		PolicyARNs: sess.policyARNs, Tags: sess.tags}, true
}

func (s *Service) Name() string         { return "sts" }
func (s *Service) TargetPrefix() string { return "" }

// Reset forgets every temporary credential.
func (s *Service) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sessions = map[string]*session{}
}

// anonymousActions are the operations a client calls without credentials.
var anonymousActions = []string{"AssumeRoleWithWebIdentity", "AssumeRoleWithSAML"}

// HandlesAnonymous reports whether r is one of the unsigned STS requests,
// which carry no credential scope to route them by.
func (s *Service) HandlesAnonymous(r *http.Request) bool {
	return awsquery.IsAnonymousAction(r, anonymousActions...)
}

type operation func(s *Service, q *awsquery.Request) (any, error)

var operations map[string]operation

func init() {
	operations = map[string]operation{
		"GetCallerIdentity":         (*Service).getCallerIdentity,
		"AssumeRole":                (*Service).assumeRole,
		"AssumeRoleWithWebIdentity": (*Service).assumeRoleWithWebIdentity,
		"AssumeRoleWithSAML":        (*Service).assumeRoleWithSAML,
		"GetSessionToken":           (*Service).getSessionToken,
		"GetFederationToken":        (*Service).getFederationToken,
		"GetAccessKeyInfo":          (*Service).getAccessKeyInfo,
	}
}

func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q, err := awsquery.ReadRequest(w, r)
	if err != nil {
		awsquery.WriteError(w, namespace, err)
		return
	}
	op, ok := operations[q.Action]
	if !ok {
		awsquery.WriteError(w, namespace, &awsapi.Error{
			Status: http.StatusBadRequest, Code: "InvalidAction",
			Message: "stratus does not implement the STS operation " + q.Action + ".",
		})
		return
	}
	if s.authz != nil {
		if err := s.authorize(q); err != nil {
			awsquery.WriteError(w, namespace, err)
			return
		}
	}
	if s.faults != nil {
		if err := s.fault(q); err != nil {
			awsquery.WriteError(w, namespace, err)
			return
		}
	}
	out, err := op(s, q)
	if err != nil {
		awsquery.WriteError(w, namespace, err)
		return
	}
	awsquery.WriteResult(w, namespace, q.Action, out)
}

// caller is who signed a request.
type caller struct {
	userID, arn string
	kind        string // "root", "user", or a session's kind
	account     string
}

// callerOf finds who signed q: a session of this STS, an IAM user's access
// key, or else, as any credentials work, the account's root user.
func (s *Service) callerOf(q *awsquery.Request) (caller, error) {
	id := q.AccessKey()
	s.mu.Lock()
	sess, ok := s.sessions[id]
	s.mu.Unlock()
	if ok {
		if !s.clock.Now().Before(sess.expires) {
			return caller{}, errExpiredToken()
		}
		return caller{userID: sess.userID, arn: sess.arn, kind: sess.kind, account: sess.account}, nil
	}
	account := s.accountOf(q)
	if identities := s.identities(account); identities != nil {
		if p, ok := identities.AccessKeyOwner(id); ok {
			if !p.Active {
				return caller{}, errInvalidClientTokenID()
			}
			return caller{userID: p.ID, arn: p.ARN, kind: "user", account: account}, nil
		}
	}
	return caller{userID: account, arn: "arn:aws:iam::" + account + ":root", kind: "root", account: account}, nil
}

type credentials struct {
	AccessKeyID     string `xml:"AccessKeyId"`
	SecretAccessKey string `xml:"SecretAccessKey"`
	SessionToken    string `xml:"SessionToken"`
	Expiration      string `xml:"Expiration"`
}

// issue creates temporary credentials for the identity arn, valid for d.
// with holds what the session was made from and with.
func (s *Service) issue(account, userID, arn, kind string, d time.Duration, with session) credentials {
	sess := &session{secret: iam.NewSecret(), token: newSessionToken(), expires: s.clock.Now().Add(d),
		userID: userID, arn: arn, kind: kind, account: account,
		source: with.source, policy: with.policy, policyARNs: with.policyARNs, tags: with.tags}
	id := iam.NewAccessKeyID("ASIA")
	s.mu.Lock()
	s.sessions[id] = sess
	s.mu.Unlock()
	return credentials{AccessKeyID: id, SecretAccessKey: sess.secret, SessionToken: sess.token,
		Expiration: awsquery.Time(sess.expires)}
}

func newSessionToken() string {
	b := make([]byte, 192)
	_, _ = rand.Read(b)
	return base64.StdEncoding.EncodeToString(b)
}

// stableID derives an id of IAM's form from s, for a role that is not one of
// the emulator's: assuming it twice gives the same id.
func stableID(prefix, s string) string {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"
	sum := sha256.Sum256([]byte(s))
	id := make([]byte, 17)
	for i := range id {
		id[i] = alphabet[int(sum[i])%len(alphabet)]
	}
	return prefix + string(id)
}

type callerIdentityResult struct {
	UserID  string `xml:"UserId"`
	Account string `xml:"Account"`
	Arn     string `xml:"Arn"`
}

func (s *Service) getCallerIdentity(q *awsquery.Request) (any, error) {
	c, err := s.callerOf(q)
	if err != nil {
		return nil, err
	}
	return callerIdentityResult{UserID: c.userID, Account: c.account, Arn: c.arn}, nil
}

type accessKeyInfoResult struct {
	Account string `xml:"Account"`
}

// getAccessKeyInfo answers the account the key acts in: that of the user or
// session it belongs to, the key itself when it is an account id, else the
// default account.
func (s *Service) getAccessKeyInfo(q *awsquery.Request) (any, error) {
	id := q.String("AccessKeyId")
	if id == "" {
		return nil, errMissing("AccessKeyId")
	}
	if len(id) < 16 || len(id) > 128 {
		return nil, errValidation("1 validation error detected: Value '" + id +
			"' at 'accessKeyId' failed to satisfy constraint: Member must have length between 16 and 128")
	}
	s.mu.Lock()
	sess, ok := s.sessions[id]
	s.mu.Unlock()
	switch {
	case ok:
		return accessKeyInfoResult{Account: sess.account}, nil
	case s.accountOfKey != nil:
		return accessKeyInfoResult{Account: s.accountOfKey(id)}, nil
	}
	return accessKeyInfoResult{Account: s.identity.Account}, nil
}
