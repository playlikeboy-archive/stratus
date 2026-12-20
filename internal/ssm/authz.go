package ssm

import (
	"net/http"
	"strconv"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetAuthorizer turns IAM enforcement on: every operation asks a first. It
// must be called before the service serves requests.
func (s *Service) SetAuthorizer(a awsapi.Authorizer) { s.authz = a }

// authInput holds the members by which a request names its parameters.
type authInput struct {
	Name       string
	Names      []string
	Path       string
	Recursive  *bool
	Overwrite  *bool
	ResourceId string //nolint:revive // the wire name
	Tags       []struct{ Key, Value string }
	TagKeys    []string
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

// onParameter is an operation that needs action on the parameter of Name.
func onParameter(action string) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.parameterAccess(action, in.Name)}
	}
}

// onParameters is an operation that needs action on each parameter of Names.
func onParameters(action string) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		out := make([]awsapi.Access, 0, len(in.Names))
		for _, name := range in.Names {
			out = append(out, s.parameterAccess(action, name))
		}
		if len(out) == 0 {
			out = append(out, awsapi.Allow(action, "*"))
		}
		return out
	}
}

// onTagged is a tagging operation on the parameter of ResourceId.
func onTagged(action string, more func(awsapi.Access, *authInput) awsapi.Access) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		a := s.parameterAccess(action, in.ResourceId)
		if more != nil {
			a = more(a, in)
		}
		return []awsapi.Access{a}
	}
}

// authorizations names, for each operation, the IAM actions it needs and
// the parameters they are needed on (Service Authorization Reference, AWS
// Systems Manager). Every operation has an entry: a test fails when one is
// missing.
var authorizations = map[string]authorization{
	"PutParameter": func(s *Service, in *authInput) []awsapi.Access {
		put := s.parameterAccess("ssm:PutParameter", in.Name).RequestTags(in.tags())
		if in.Overwrite != nil {
			put = put.Key("ssm:Overwrite", strconv.FormatBool(*in.Overwrite))
		}
		out := []awsapi.Access{put}
		if len(in.Tags) > 0 {
			out = append(out, s.parameterAccess("ssm:AddTagsToResource", in.Name).RequestTags(in.tags()))
		}
		return out
	},
	"GetParameter":  onParameter("ssm:GetParameter"),
	"GetParameters": onParameters("ssm:GetParameters"),
	// The resource of GetParametersByPath is the path, as a parameter's ARN.
	"GetParametersByPath": func(s *Service, in *authInput) []awsapi.Access {
		a := s.parameterAccess("ssm:GetParametersByPath", in.Path)
		if in.Recursive != nil {
			a = a.Key("ssm:Recursive", strconv.FormatBool(*in.Recursive))
		}
		return []awsapi.Access{a}
	},
	"DescribeParameters": func(*Service, *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("ssm:DescribeParameters", "*")}
	},
	"GetParameterHistory":     onParameter("ssm:GetParameterHistory"),
	"DeleteParameter":         onParameter("ssm:DeleteParameter"),
	"DeleteParameters":        onParameters("ssm:DeleteParameters"),
	"LabelParameterVersion":   onParameter("ssm:LabelParameterVersion"),
	"UnlabelParameterVersion": onParameter("ssm:UnlabelParameterVersion"),
	"AddTagsToResource": onTagged("ssm:AddTagsToResource", func(a awsapi.Access, in *authInput) awsapi.Access {
		return a.RequestTags(in.tags())
	}),
	"RemoveTagsFromResource": onTagged("ssm:RemoveTagsFromResource", func(a awsapi.Access, in *authInput) awsapi.Access {
		return a.Key("aws:TagKeys", in.TagKeys...)
	}),
	"ListTagsForResource": onTagged("ssm:ListTagsForResource", nil),
}

// parameterAccess is action on the parameter ref names, by name or ARN,
// with or without a version or label, with the parameter's tags.
func (s *Service) parameterAccess(action, ref string) awsapi.Access {
	names, _, err := s.split(ref)
	if err != nil || len(names) == 0 {
		if ref == "" {
			return awsapi.Allow(action, "*")
		}
		return awsapi.Allow(action, ref)
	}
	a := awsapi.Allow(action, s.arn(names[0]))
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, n := range names {
		if p := s.params[n]; p != nil {
			a = awsapi.Allow(action, s.arn(p.name)).ResourceTags(p.tags)
			for k, v := range p.tags {
				a = a.Key("ssm:resourceTag/"+k, v)
			}
			break
		}
	}
	return a
}

// authorize asks the authorizer whether the caller may run the operation.
func (s *Service) authorize(r *http.Request, operation string, body []byte) error {
	fn, ok := authorizations[operation]
	if !ok {
		return errAccessDenied("stratus has no authorization mapping for the Systems Manager operation " + operation + ".")
	}
	var in authInput
	awsapi.DecodeLenient(body, &in)
	if d := s.authz.Authorize(r, fn(s, &in)...); d != nil {
		return errAccessDenied(d.Message)
	}
	return nil
}

// errAccessDenied is Systems Manager's answer to a request IAM denies.
func errAccessDenied(message string) *awsapi.Error { return apiError("AccessDeniedException", message) }
