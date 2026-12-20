package sts

import (
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/awsquery"
)

// SetAuthorizer turns IAM enforcement on: every operation asks a first. It
// must be called before the service serves requests.
func (s *Service) SetAuthorizer(a awsapi.Authorizer) { s.authz = a }

// authorization says what IAM authorizes for a request of one operation.
type authorization func(s *Service, q *awsquery.Request) []awsapi.Access

// unchecked marks the operations AWS lets every caller run.
func unchecked(*Service, *awsquery.Request) []awsapi.Access { return nil }

// authorizations names, for each operation, the IAM actions and resources
// it needs (Service Authorization Reference, AWS Security Token Service).
// Every operation has an entry: a test fails when one is missing.
var authorizations = map[string]authorization{
	// "No permissions are required to perform this operation", and an
	// explicit deny does not stop it either (STS API reference).
	"GetCallerIdentity": unchecked,
	// "No permissions are required for users to perform this operation".
	"GetSessionToken": unchecked,
	"GetAccessKeyInfo": func(*Service, *awsquery.Request) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("sts:GetAccessKeyInfo", "*")}
	},
	"GetFederationToken": func(s *Service, q *awsquery.Request) []awsapi.Access {
		arn := "arn:aws:sts::" + s.accountOf(q) + ":federated-user/" + q.String("Name")
		out := []awsapi.Access{awsapi.Allow("sts:GetFederationToken", arn)}
		if tags := q.Structs("Tags", "Key", "Value"); len(tags) > 0 {
			out = append(out, tagKeys(awsapi.Allow("sts:TagSession", arn), tags))
		}
		return out
	},
	"AssumeRole": func(s *Service, q *awsquery.Request) []awsapi.Access {
		role := s.roleAccess(q, "sts:AssumeRole").Key("sts:ExternalId", q.String("ExternalId"))
		out := []awsapi.Access{role}
		if tags := q.Structs("Tags", "Key", "Value"); len(tags) > 0 {
			tag := role
			tag.Action = "sts:TagSession"
			out = append(out, tagKeys(tag, tags))
		}
		if q.String("SourceIdentity") != "" {
			source := role
			source.Action = "sts:SetSourceIdentity"
			out = append(out, source)
		}
		return out
	},
	"AssumeRoleWithWebIdentity": func(s *Service, q *awsquery.Request) []awsapi.Access {
		a := s.roleAccess(q, "sts:AssumeRoleWithWebIdentity")
		claims := readJWT(q.String("WebIdentityToken"))
		if claims == nil {
			claims = &jwtClaims{}
		}
		provider := q.String("ProviderId")
		if provider == "" {
			provider = claims.issuer()
		}
		// The keys of a web identity provider are named after it:
		// "accounts.google.com:sub", "token.actions.githubusercontent.com:aud".
		a = a.Key(provider+":sub", claims.Subject).Key(provider+":aud", claims.audience())
		a.Federated = provider
		if provider == "" {
			a.Federated = "unknown"
		} else if !wellKnownProviders[provider] {
			// An OIDC provider is an IAM resource of the role's account.
			a.Federated = "arn:aws:iam::" + awsapi.ARNAccount(a.Resource) + ":oidc-provider/" + provider
		}
		return []awsapi.Access{a}
	},
	"AssumeRoleWithSAML": func(s *Service, q *awsquery.Request) []awsapi.Access {
		a := s.roleAccess(q, "sts:AssumeRoleWithSAML")
		a.Federated = q.String("PrincipalArn")
		if a.Federated == "" {
			a.Federated = "unknown"
		}
		if assertion, err := readSAML(q.String("SAMLAssertion")); err == nil {
			a = a.Key("saml:aud", assertion.recipient).Key("saml:iss", assertion.issuer).
				Key("saml:sub", assertion.subject).Key("saml:sub_type", assertion.subjectType()).
				Key("sts:RoleSessionName", assertion.sessionName).Key("sts:SourceIdentity", assertion.sourceIdentity)
		}
		return []awsapi.Access{a}
	},
}

// wellKnownProviders are the web identity providers a trust policy names by
// their domain; any other is an OIDC provider, named by its ARN.
var wellKnownProviders = map[string]bool{
	"cognito-identity.amazonaws.com": true, "accounts.google.com": true,
	"graph.facebook.com": true, "www.amazon.com": true,
}

// roleAccess is the access to the role a request asks to assume: the role's
// trust policy must allow it, whichever account the caller is in.
func (s *Service) roleAccess(q *awsquery.Request, action string) awsapi.Access {
	arn := q.String("RoleArn")
	a := awsapi.Allow(action, arn).Key("sts:RoleSessionName", q.String("RoleSessionName")).
		Key("sts:SourceIdentity", q.String("SourceIdentity"))
	a.PolicyRequired = true
	if identities := s.identities(awsapi.ARNAccount(arn)); identities != nil {
		if role, ok := identities.RolePermissions(arn[strings.LastIndex(arn, "/")+1:]); ok && role.ARN == arn {
			a.Policy = role.Trust
			for k, v := range role.Tags {
				a = a.Key("iam:ResourceTag/"+k, v).Key("aws:ResourceTag/"+k, v)
			}
		}
	}
	return a
}

func tagKeys(a awsapi.Access, tags []map[string]string) awsapi.Access {
	keys := make([]string, 0, len(tags))
	for _, t := range tags {
		keys = append(keys, t["Key"])
		a = a.Key("aws:RequestTag/"+t["Key"], t["Value"])
	}
	return a.Key("aws:TagKeys", keys...)
}

// authorize asks the authorizer whether the caller may run the operation.
func (s *Service) authorize(q *awsquery.Request) error {
	fn, ok := authorizations[q.Action]
	if !ok {
		return errAccessDenied("stratus has no authorization mapping for the STS operation " + q.Action + ".")
	}
	accesses := fn(s, q)
	if len(accesses) == 0 {
		return nil
	}
	if d := s.authz.Authorize(q.HTTP, accesses...); d != nil {
		return errAccessDenied(d.Message)
	}
	return nil
}
