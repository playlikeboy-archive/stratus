package secretsmanager

import (
	"encoding/json"
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetAuthorizer turns IAM enforcement on: every operation asks a first. It
// must be called before the service serves requests.
func (s *Service) SetAuthorizer(a awsapi.Authorizer) { s.authz = a }

// authInput holds the members by which a request names its secrets.
type authInput struct {
	SecretId     string //nolint:revive // the wire name
	Name         string
	SecretIdList []string
	Filters      []json.RawMessage
	VersionId    string //nolint:revive // the wire name
	VersionStage string
	Tags         []struct{ Key, Value string }
	TagKeys      []string
}

func (in *authInput) tags() map[string]string {
	if len(in.Tags) == 0 {
		return nil
	}
	m := make(map[string]string, len(in.Tags))
	for _, t := range in.Tags {
		m[t.Key] = t.Value
	}
	return m
}

// authorization says what IAM authorizes for a request of one operation.
type authorization func(s *Service, in *authInput) []awsapi.Access

// onSecret is an operation that needs action on the secret of SecretId.
func onSecret(action string) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.secretAccess(action, in.SecretId).
			Key("secretsmanager:VersionId", in.VersionId).Key("secretsmanager:VersionStage", in.VersionStage)}
	}
}

func onAny(action string) authorization {
	return func(*Service, *authInput) []awsapi.Access { return []awsapi.Access{awsapi.Allow(action, "*")} }
}

// authorizations names, for each operation, the IAM actions it needs and
// the secrets they are needed on (Service Authorization Reference, AWS
// Secrets Manager). Every operation has an entry: a test fails when one is
// missing.
var authorizations = map[string]authorization{
	"CreateSecret": func(s *Service, in *authInput) []awsapi.Access {
		out := []awsapi.Access{s.secretAccess("secretsmanager:CreateSecret", in.Name).RequestTags(in.tags())}
		if len(in.Tags) > 0 {
			out = append(out, s.secretAccess("secretsmanager:TagResource", in.Name).RequestTags(in.tags()))
		}
		return out
	},
	"GetSecretValue": onSecret("secretsmanager:GetSecretValue"),
	// A batch needs GetSecretValue on every secret it returns. AWS leaves
	// out, with an error of its own, a secret the caller may not read;
	// stratus denies the whole request. With Filters the secrets are not
	// named: the caller must be allowed to list and to read every secret.
	"BatchGetSecretValue": func(s *Service, in *authInput) []awsapi.Access {
		out := []awsapi.Access{awsapi.Allow("secretsmanager:BatchGetSecretValue", "*")}
		ids := in.SecretIdList
		if len(in.Filters) > 0 {
			out = append(out, awsapi.Allow("secretsmanager:ListSecrets", "*"))
			s.mu.Lock()
			for _, sec := range s.secrets {
				ids = append(ids, sec.arn)
			}
			s.mu.Unlock()
		}
		for _, id := range ids {
			out = append(out, s.secretAccess("secretsmanager:GetSecretValue", id))
		}
		return out
	},
	"PutSecretValue":           onSecret("secretsmanager:PutSecretValue"),
	"UpdateSecret":             onSecret("secretsmanager:UpdateSecret"),
	"DescribeSecret":           onSecret("secretsmanager:DescribeSecret"),
	"ListSecrets":              onAny("secretsmanager:ListSecrets"),
	"DeleteSecret":             onSecret("secretsmanager:DeleteSecret"),
	"RestoreSecret":            onSecret("secretsmanager:RestoreSecret"),
	"ListSecretVersionIds":     onSecret("secretsmanager:ListSecretVersionIds"),
	"UpdateSecretVersionStage": onSecret("secretsmanager:UpdateSecretVersionStage"),
	"GetRandomPassword":        onAny("secretsmanager:GetRandomPassword"),
	"TagResource": func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.secretAccess("secretsmanager:TagResource", in.SecretId).RequestTags(in.tags())}
	},
	"UntagResource": func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.secretAccess("secretsmanager:UntagResource", in.SecretId).Key("aws:TagKeys", in.TagKeys...)}
	},
	"GetResourcePolicy":    onSecret("secretsmanager:GetResourcePolicy"),
	"PutResourcePolicy":    onSecret("secretsmanager:PutResourcePolicy"),
	"DeleteResourcePolicy": onSecret("secretsmanager:DeleteResourcePolicy"),
	"ValidateResourcePolicy": func(s *Service, in *authInput) []awsapi.Access {
		if in.SecretId == "" {
			return []awsapi.Access{awsapi.Allow("secretsmanager:ValidateResourcePolicy", "*")}
		}
		return []awsapi.Access{s.secretAccess("secretsmanager:ValidateResourcePolicy", in.SecretId)}
	},
	"RotateSecret":       onSecret("secretsmanager:RotateSecret"),
	"CancelRotateSecret": onSecret("secretsmanager:CancelRotateSecret"),
}

// secretAccess is action on the secret id names, by name or ARN, with the
// secret's resource policy and tags. A secret that does not exist yet has
// the ARN it would get, its six random characters as "??????", which is
// how a policy names them too.
func (s *Service) secretAccess(action, id string) awsapi.Access {
	if id == "" {
		return awsapi.Allow(action, "*")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.find(id)
	if err != nil {
		arn := id
		if len(id) < 4 || id[:4] != "arn:" {
			arn = s.identity.ARN("secretsmanager", "secret:"+id+"-??????")
		}
		return awsapi.Allow(action, arn).Key("secretsmanager:SecretId", arn)
	}
	a := awsapi.Allow(action, sec.arn).With(sec.policy).ResourceTags(sec.tags).Key("secretsmanager:SecretId", sec.arn)
	for k, v := range sec.tags {
		a = a.Key("secretsmanager:ResourceTag/"+k, v)
	}
	return a
}

// authorize asks the authorizer whether the caller may run the operation.
func (s *Service) authorize(r *http.Request, operation string, body []byte) error {
	fn, ok := authorizations[operation]
	if !ok {
		return errAccessDenied("stratus has no authorization mapping for the Secrets Manager operation " + operation + ".")
	}
	var in authInput
	awsapi.DecodeLenient(body, &in)
	if d := s.authz.Authorize(r, fn(s, &in)...); d != nil {
		return errAccessDenied(d.Message)
	}
	return nil
}

// errAccessDenied is Secrets Manager's answer to a request IAM denies.
func errAccessDenied(message string) *awsapi.Error { return apiError("AccessDeniedException", message) }
