package iam

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/awsquery"
)

// SetAuthorizer turns IAM enforcement on: every operation asks a first. It
// must be called before the service serves requests.
func (s *Service) SetAuthorizer(a awsapi.Authorizer) { s.authz = a }

func errAccessDenied(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusForbidden, Code: "AccessDenied", Message: message}
}

// authorization says what IAM authorizes for a request of one operation.
type authorization func(s *Service, q *awsquery.Request) []awsapi.Access

// kind is a resource type of IAM: how a request names one and how its ARN
// is found.
type kind int

const (
	anyResource kind = iota
	userKind
	groupKind
	roleKind
	policyKind
	profileKind
)

// resource is the ARN of the resource of the kind that the request names,
// and its tags. A resource that does not exist yet, or at all, has the ARN
// its name and the request's path give it.
func (s *Service) resource(k kind, q *awsquery.Request) (string, []tag) {
	path := q.String("Path")
	if path == "" {
		path = "/"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch k {
	case userKind:
		name := q.String("UserName")
		if name == "" {
			// The access key and self operations default to the caller.
			if u, ok := s.callerUserLocked(q); ok {
				return s.userARN(u), u.tags
			}
			return s.arn("user", "/", "*"), nil
		}
		if u, ok := s.users[key(name)]; ok {
			return s.userARN(u), u.tags
		}
		return s.arn("user", path, name), nil
	case groupKind:
		name := q.String("GroupName")
		if g, ok := s.groups[key(name)]; ok {
			return s.arn("group", g.path, g.name), nil
		}
		return s.arn("group", path, name), nil
	case roleKind:
		name := q.String("RoleName")
		if r, ok := s.roles[key(name)]; ok {
			return s.roleARN(r), r.tags
		}
		return s.arn("role", path, name), nil
	case profileKind:
		name := q.String("InstanceProfileName")
		if p, ok := s.profiles[key(name)]; ok {
			return s.arn("instance-profile", p.path, p.name), p.tags
		}
		return s.arn("instance-profile", path, name), nil
	case policyKind:
		if arn := q.String("PolicyArn"); arn != "" {
			if p, ok := s.policies[arn]; ok {
				return arn, p.tags
			}
			return arn, nil
		}
		return s.arn("policy", path, q.String("PolicyName")), nil
	}
	return "*", nil
}

// access is the action on the resource of the kind the request names.
func (s *Service) access(q *awsquery.Request, action string, k kind) awsapi.Access {
	arn, tags := s.resource(k, q)
	return awsapi.Allow(action, arn).ResourceTags(tagMap(tags))
}

// on is an operation that needs its own action on a resource of the kind.
func on(k kind) authorization {
	return func(s *Service, q *awsquery.Request) []awsapi.Access {
		return []awsapi.Access{s.access(q, "iam:"+q.Action, k)}
	}
}

// attaching is on with the condition key iam:PolicyARN.
func attaching(k kind) authorization {
	return func(s *Service, q *awsquery.Request) []awsapi.Access {
		return []awsapi.Access{s.access(q, "iam:"+q.Action, k).Key("iam:PolicyARN", q.String("PolicyArn"))}
	}
}

// bounding is on with the condition key iam:PermissionsBoundary.
func bounding(k kind) authorization {
	return func(s *Service, q *awsquery.Request) []awsapi.Access {
		return []awsapi.Access{s.access(q, "iam:"+q.Action, k).Key("iam:PermissionsBoundary", q.String("PermissionsBoundary"))}
	}
}

// requestTags are the tags a create or tag request carries.
func requestTags(q *awsquery.Request) map[string]string {
	tags, err := tagsParam(q)
	if err != nil {
		return nil
	}
	return tagMap(tags)
}

// tagging is on with the tags of the request; a create that tags also
// needs the tag action of its kind.
func tagging(k kind, tagAction string) authorization {
	return func(s *Service, q *awsquery.Request) []awsapi.Access {
		tags := requestTags(q)
		a := s.access(q, "iam:"+q.Action, k).RequestTags(tags).
			Key("iam:PermissionsBoundary", q.String("PermissionsBoundary"))
		out := []awsapi.Access{a}
		if tagAction != "" && len(tags) > 0 {
			out = append(out, s.access(q, tagAction, k).RequestTags(tags))
		}
		return out
	}
}

// untagging is on with the tag keys the request removes.
func untagging(k kind) authorization {
	return func(s *Service, q *awsquery.Request) []awsapi.Access {
		return []awsapi.Access{s.access(q, "iam:"+q.Action, k).Key("aws:TagKeys", q.Strings("TagKeys.member")...)}
	}
}

// authorizations names, for each operation, the IAM action it needs and
// the resource it is needed on (Service Authorization Reference, AWS
// Identity and Access Management). The action has the operation's name.
// Every operation has an entry: a test fails when one is missing.
var authorizations = map[string]authorization{
	"CreateUser":                    tagging(userKind, "iam:TagUser"),
	"GetUser":                       on(userKind),
	"UpdateUser":                    on(userKind),
	"DeleteUser":                    on(userKind),
	"ListUsers":                     on(anyResource),
	"TagUser":                       tagging(userKind, ""),
	"UntagUser":                     untagging(userKind),
	"ListUserTags":                  on(userKind),
	"PutUserPermissionsBoundary":    bounding(userKind),
	"DeleteUserPermissionsBoundary": on(userKind),
	"CreateAccessKey":               on(userKind),
	"ListAccessKeys":                on(userKind),
	"UpdateAccessKey":               on(userKind),
	"DeleteAccessKey":               on(userKind),
	// The key is the request's only handle: its owner is the resource.
	"GetAccessKeyLastUsed": func(s *Service, q *awsquery.Request) []awsapi.Access {
		s.mu.Lock()
		defer s.mu.Unlock()
		arn := s.arn("user", "/", "*")
		if u, ok := s.keys[q.String("AccessKeyId")]; ok {
			arn = s.userARN(u)
		}
		return []awsapi.Access{awsapi.Allow("iam:GetAccessKeyLastUsed", arn)}
	},
	"PutUserPolicy":            on(userKind),
	"GetUserPolicy":            on(userKind),
	"DeleteUserPolicy":         on(userKind),
	"ListUserPolicies":         on(userKind),
	"AttachUserPolicy":         attaching(userKind),
	"DetachUserPolicy":         attaching(userKind),
	"ListAttachedUserPolicies": on(userKind),
	"ListGroupsForUser":        on(userKind),

	"CreateGroup":               on(groupKind),
	"GetGroup":                  on(groupKind),
	"UpdateGroup":               on(groupKind),
	"DeleteGroup":               on(groupKind),
	"ListGroups":                on(anyResource),
	"AddUserToGroup":            on(groupKind),
	"RemoveUserFromGroup":       on(groupKind),
	"PutGroupPolicy":            on(groupKind),
	"GetGroupPolicy":            on(groupKind),
	"DeleteGroupPolicy":         on(groupKind),
	"ListGroupPolicies":         on(groupKind),
	"AttachGroupPolicy":         attaching(groupKind),
	"DetachGroupPolicy":         attaching(groupKind),
	"ListAttachedGroupPolicies": on(groupKind),

	"CreateRole":                    tagging(roleKind, "iam:TagRole"),
	"GetRole":                       on(roleKind),
	"UpdateRole":                    on(roleKind),
	"UpdateRoleDescription":         on(roleKind),
	"UpdateAssumeRolePolicy":        on(roleKind),
	"DeleteRole":                    on(roleKind),
	"ListRoles":                     on(anyResource),
	"TagRole":                       tagging(roleKind, ""),
	"UntagRole":                     untagging(roleKind),
	"ListRoleTags":                  on(roleKind),
	"PutRolePermissionsBoundary":    bounding(roleKind),
	"DeleteRolePermissionsBoundary": on(roleKind),
	"PutRolePolicy":                 on(roleKind),
	"GetRolePolicy":                 on(roleKind),
	"DeleteRolePolicy":              on(roleKind),
	"ListRolePolicies":              on(roleKind),
	"AttachRolePolicy":              attaching(roleKind),
	"DetachRolePolicy":              attaching(roleKind),
	"ListAttachedRolePolicies":      on(roleKind),
	"ListInstanceProfilesForRole":   on(roleKind),

	"CreatePolicy":            tagging(policyKind, "iam:TagPolicy"),
	"GetPolicy":               on(policyKind),
	"DeletePolicy":            on(policyKind),
	"ListPolicies":            on(anyResource),
	"CreatePolicyVersion":     on(policyKind),
	"GetPolicyVersion":        on(policyKind),
	"ListPolicyVersions":      on(policyKind),
	"DeletePolicyVersion":     on(policyKind),
	"SetDefaultPolicyVersion": on(policyKind),
	"TagPolicy":               tagging(policyKind, ""),
	"UntagPolicy":             untagging(policyKind),
	"ListPolicyTags":          on(policyKind),
	"ListEntitiesForPolicy":   on(policyKind),

	"CreateInstanceProfile": tagging(profileKind, "iam:TagInstanceProfile"),
	"GetInstanceProfile":    on(profileKind),
	"DeleteInstanceProfile": on(profileKind),
	"ListInstanceProfiles":  on(anyResource),
	// Adding a role to a profile passes the role, to EC2.
	"AddRoleToInstanceProfile": func(s *Service, q *awsquery.Request) []awsapi.Access {
		return []awsapi.Access{
			s.access(q, "iam:AddRoleToInstanceProfile", profileKind),
			s.access(q, "iam:PassRole", roleKind).Key("iam:PassedToService", "ec2.amazonaws.com"),
		}
	},
	"RemoveRoleFromInstanceProfile": on(profileKind),
	"TagInstanceProfile":            tagging(profileKind, ""),
	"UntagInstanceProfile":          untagging(profileKind),
	"ListInstanceProfileTags":       on(profileKind),

	"GetAccountSummary":  on(anyResource),
	"ListAccountAliases": on(anyResource),
	"CreateAccountAlias": on(anyResource),
	"DeleteAccountAlias": on(anyResource),
}

// authorize asks whether the caller may run the operation.
func (s *Service) authorize(q *awsquery.Request) error {
	fn, ok := authorizations[q.Action]
	if !ok {
		return errAccessDenied("stratus has no authorization mapping for the IAM operation " + q.Action + ".")
	}
	if d := s.authz.Authorize(q.HTTP, fn(s, q)...); d != nil {
		return errAccessDenied(d.Message)
	}
	return nil
}
