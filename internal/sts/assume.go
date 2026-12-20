package sts

import (
	"encoding/json"
	"regexp"
	"strconv"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsquery"
)

var (
	validRoleARN     = regexp.MustCompile(`^arn:[\w-]+:iam::(\d{12}):role/(?:[\x21-\x7E]*/)?([\w+=,.@-]+)$`)
	validSessionName = regexp.MustCompile(`^[\w+=,.@-]{2,64}$`)
	validFederated   = regexp.MustCompile(`^[\w+=,.@-]{2,32}$`)
)

const (
	minDuration       = 900
	roleMaxDuration   = 43200
	chainedMaxSession = 3600
	defaultDuration   = 3600
	sessionDefault    = 43200
	sessionMax        = 129600
	maxPackedSize     = 2048
)

// durationParam reads DurationSeconds, def when absent, between min and max.
func durationParam(q *awsquery.Request, def, min, max int) (int, error) {
	n, ok, err := q.Int("DurationSeconds")
	if err != nil {
		return 0, err
	}
	if !ok {
		return def, nil
	}
	if n < min || n > max {
		return 0, errValidation("1 validation error detected: Value '" + strconv.Itoa(n) +
			"' at 'durationSeconds' failed to satisfy constraint: Member must have value between " +
			strconv.Itoa(min) + " and " + strconv.Itoa(max))
	}
	return n, nil
}

// assumption is a role about to be assumed.
type assumption struct {
	roleARN, account, roleName, roleID string
	session                            string
	duration                           int
	packed                             *int
	with                               session // the session policies and tags
}

// readAssumption reads the parameters every AssumeRole* operation shares.
// sessionName is required unless it comes from a SAML assertion.
func (s *Service) readAssumption(q *awsquery.Request, needSessionName bool) (assumption, error) {
	var a assumption
	a.roleARN = q.String("RoleArn")
	if a.roleARN == "" {
		return a, errMissing("RoleArn")
	}
	m := validRoleARN.FindStringSubmatch(a.roleARN)
	if m == nil {
		return a, errValidation(a.roleARN + " is invalid")
	}
	a.account, a.roleName = m[1], m[2]
	a.session = q.String("RoleSessionName")
	if needSessionName {
		if a.session == "" {
			return a, errMissing("RoleSessionName")
		}
		if !validSessionName.MatchString(a.session) {
			return a, errValidation("1 validation error detected: Value '" + a.session +
				"' at 'roleSessionName' failed to satisfy constraint: Member must have length between 2 and 64 and satisfy the regular expression pattern: [\\w+=,.@-]*")
		}
	}
	maxDuration := roleMaxDuration
	a.roleID = stableID("AROA", a.roleARN)
	if identities := s.identities(a.account); identities != nil {
		if role, ok := identities.Role(a.roleARN); ok {
			a.roleID, a.roleName, maxDuration = role.ID, role.Name, role.MaxSessionDuration
		}
	}
	var err error
	if a.duration, err = durationParam(q, defaultDuration, minDuration, roleMaxDuration); err != nil {
		return a, err
	}
	if a.duration > maxDuration {
		return a, errValidation("The requested DurationSeconds exceeds the MaxSessionDuration set for this role.")
	}
	if a.packed, err = packedPolicySize(q); err != nil {
		return a, err
	}
	a.with = sessionPolicies(q)
	a.with.source = a.roleARN
	return a, nil
}

// packedPolicySize checks the session policy and tags and estimates how much
// of the allotted size they take, in percent, as AWS reports it; nil when
// there are none.
func packedPolicySize(q *awsquery.Request) (*int, error) {
	size := 0
	if policy := q.String("Policy"); policy != "" {
		var doc map[string]any
		if err := json.Unmarshal([]byte(policy), &doc); err != nil {
			return nil, errMalformedPolicy("The policy is not in the valid JSON format.")
		}
		size += len(policy)
	}
	for _, t := range q.Structs("PolicyArns", "arn") {
		size += len(t["arn"])
	}
	for _, t := range q.Structs("Tags", "Key", "Value") {
		size += len(t["Key"]) + len(t["Value"])
	}
	if size == 0 {
		return nil, nil
	}
	percent := (size*100 + maxPackedSize - 1) / maxPackedSize
	if percent > 100 {
		return nil, errPackedPolicyTooLarge()
	}
	return &percent, nil
}

// sessionPolicies reads the session policies and tags of a request.
func sessionPolicies(q *awsquery.Request) session {
	var with session
	with.policy = q.String("Policy")
	for _, t := range q.Structs("PolicyArns", "arn") {
		if t["arn"] != "" {
			with.policyARNs = append(with.policyARNs, t["arn"])
		}
	}
	for _, t := range q.Structs("Tags", "Key", "Value") {
		if with.tags == nil {
			with.tags = map[string]string{}
		}
		with.tags[t["Key"]] = t["Value"]
	}
	return with
}

type assumedRoleUser struct {
	AssumedRoleID string `xml:"AssumedRoleId"`
	Arn           string `xml:"Arn"`
}

// grant issues the credentials of the assumed role.
func (s *Service) grant(a assumption) (credentials, assumedRoleUser) {
	user := assumedRoleUser{
		AssumedRoleID: a.roleID + ":" + a.session,
		Arn:           "arn:aws:sts::" + a.account + ":assumed-role/" + a.roleName + "/" + a.session,
	}
	return s.issue(a.account, user.AssumedRoleID, user.Arn, "role", time.Duration(a.duration)*time.Second, a.with), user
}

type assumeRoleResult struct {
	Credentials      credentials     `xml:"Credentials"`
	AssumedRoleUser  assumedRoleUser `xml:"AssumedRoleUser"`
	PackedPolicySize *int            `xml:"PackedPolicySize,omitempty"`
	SourceIdentity   string          `xml:"SourceIdentity,omitempty"`
}

func (s *Service) assumeRole(q *awsquery.Request) (any, error) {
	c, err := s.callerOf(q)
	if err != nil {
		return nil, err
	}
	a, err := s.readAssumption(q, true)
	if err != nil {
		return nil, err
	}
	if c.kind == "role" && a.duration > chainedMaxSession {
		return nil, errValidation("The requested DurationSeconds exceeds the 1 hour session limit for roles assumed by role chaining.")
	}
	source := q.String("SourceIdentity")
	if source != "" && !validSessionName.MatchString(source) {
		return nil, errValidation("1 validation error detected: Value '" + source +
			"' at 'sourceIdentity' failed to satisfy constraint: Member must have length between 2 and 64 and satisfy the regular expression pattern: [\\w+=,.@-]*")
	}
	creds, user := s.grant(a)
	return assumeRoleResult{Credentials: creds, AssumedRoleUser: user, PackedPolicySize: a.packed, SourceIdentity: source}, nil
}

type webIdentityResult struct {
	Credentials                 credentials     `xml:"Credentials"`
	SubjectFromWebIdentityToken string          `xml:"SubjectFromWebIdentityToken"`
	AssumedRoleUser             assumedRoleUser `xml:"AssumedRoleUser"`
	PackedPolicySize            *int            `xml:"PackedPolicySize,omitempty"`
	Provider                    string          `xml:"Provider,omitempty"`
	Audience                    string          `xml:"Audience,omitempty"`
}

// assumeRoleWithWebIdentity reads the subject, audience and issuer of the
// token's claims, when it is a JWT, without checking its signature.
func (s *Service) assumeRoleWithWebIdentity(q *awsquery.Request) (any, error) {
	token := q.String("WebIdentityToken")
	if token == "" {
		return nil, errMissing("WebIdentityToken")
	}
	if len(token) < 4 || len(token) > 20000 {
		return nil, errValidation("1 validation error detected: Value at 'webIdentityToken' failed to satisfy constraint: Member must have length between 4 and 20000")
	}
	a, err := s.readAssumption(q, true)
	if err != nil {
		return nil, err
	}
	claims := readJWT(token)
	if claims == nil {
		return nil, errInvalidIdentityToken("The web identity token is not a JWT: stratus reads its claims, though it does not check its signature.")
	}
	creds, user := s.grant(a)
	provider := q.String("ProviderId")
	if provider == "" {
		provider = claims.issuer()
	}
	return webIdentityResult{
		Credentials: creds, SubjectFromWebIdentityToken: claims.Subject, AssumedRoleUser: user,
		PackedPolicySize: a.packed, Provider: provider, Audience: claims.audience(),
	}, nil
}

type samlResult struct {
	Credentials      credentials     `xml:"Credentials"`
	AssumedRoleUser  assumedRoleUser `xml:"AssumedRoleUser"`
	PackedPolicySize *int            `xml:"PackedPolicySize,omitempty"`
	Subject          string          `xml:"Subject"`
	SubjectType      string          `xml:"SubjectType"`
	Issuer           string          `xml:"Issuer"`
	Audience         string          `xml:"Audience"`
	NameQualifier    string          `xml:"NameQualifier"`
	SourceIdentity   string          `xml:"SourceIdentity,omitempty"`
}

var validProviderARN = regexp.MustCompile(`^arn:[\w-]+:iam::\d{12}:saml-provider/[\w+=,.@-]+$`)

// assumeRoleWithSAML reads the assertion's issuer, subject, recipient and
// RoleSessionName attribute, without checking its signature.
func (s *Service) assumeRoleWithSAML(q *awsquery.Request) (any, error) {
	principal := q.String("PrincipalArn")
	if principal == "" {
		return nil, errMissing("PrincipalArn")
	}
	if !validProviderARN.MatchString(principal) {
		return nil, errValidation(principal + " is invalid")
	}
	encoded := q.String("SAMLAssertion")
	if encoded == "" {
		return nil, errMissing("SAMLAssertion")
	}
	a, err := s.readAssumption(q, false)
	if err != nil {
		return nil, err
	}
	assertion, err := readSAML(encoded)
	if err != nil {
		return nil, err
	}
	a.session = assertion.sessionName
	if !validSessionName.MatchString(a.session) {
		return nil, errInvalidIdentityToken("The SAML assertion has no valid https://aws.amazon.com/SAML/Attributes/RoleSessionName attribute.")
	}
	creds, user := s.grant(a)
	return samlResult{
		Credentials: creds, AssumedRoleUser: user, PackedPolicySize: a.packed,
		Subject: assertion.subject, SubjectType: assertion.subjectType(), Issuer: assertion.issuer,
		Audience: assertion.recipient, NameQualifier: nameQualifier(assertion.issuer, s.identity.Account, principal),
		SourceIdentity: assertion.sourceIdentity,
	}, nil
}

type sessionTokenResult struct {
	Credentials credentials `xml:"Credentials"`
}

func (s *Service) getSessionToken(q *awsquery.Request) (any, error) {
	c, err := s.callerOf(q)
	if err != nil {
		return nil, err
	}
	if c.kind != "root" && c.kind != "user" {
		return nil, errAccessDenied("Cannot call GetSessionToken with session credentials")
	}
	maxDuration := sessionMax
	if c.kind == "root" {
		maxDuration = defaultDuration
	}
	d, err := durationParam(q, min(sessionDefault, maxDuration), minDuration, sessionMax)
	if err != nil {
		return nil, err
	}
	d = min(d, maxDuration)
	return sessionTokenResult{s.issue(c.account, c.userID, c.arn, "session", time.Duration(d)*time.Second, session{source: c.arn})}, nil
}

type federatedUser struct {
	FederatedUserID string `xml:"FederatedUserId"`
	Arn             string `xml:"Arn"`
}

type federationTokenResult struct {
	Credentials      credentials   `xml:"Credentials"`
	FederatedUser    federatedUser `xml:"FederatedUser"`
	PackedPolicySize *int          `xml:"PackedPolicySize,omitempty"`
}

func (s *Service) getFederationToken(q *awsquery.Request) (any, error) {
	c, err := s.callerOf(q)
	if err != nil {
		return nil, err
	}
	if c.kind != "root" && c.kind != "user" {
		return nil, errAccessDenied("Cannot call GetFederationToken with session credentials")
	}
	name := q.String("Name")
	if name == "" {
		return nil, errMissing("Name")
	}
	if !validFederated.MatchString(name) {
		return nil, errValidation("1 validation error detected: Value '" + name +
			"' at 'name' failed to satisfy constraint: Member must have length between 2 and 32 and satisfy the regular expression pattern: [\\w+=,.@-]*")
	}
	maxDuration := sessionMax
	if c.kind == "root" {
		maxDuration = defaultDuration
	}
	d, err := durationParam(q, min(sessionDefault, maxDuration), minDuration, sessionMax)
	if err != nil {
		return nil, err
	}
	d = min(d, maxDuration)
	packed, err := packedPolicySize(q)
	if err != nil {
		return nil, err
	}
	user := federatedUser{FederatedUserID: c.account + ":" + name,
		Arn: "arn:aws:sts::" + c.account + ":federated-user/" + name}
	with := sessionPolicies(q)
	with.source = c.arn
	creds := s.issue(c.account, user.FederatedUserID, user.Arn, "federated", time.Duration(d)*time.Second, with)
	return federationTokenResult{Credentials: creds, FederatedUser: user, PackedPolicySize: packed}, nil
}
