// Package iam emulates AWS Identity and Access Management over the query
// protocol: users, groups, roles, managed and inline policies, access keys
// and instance profiles. It stores identities and policies. The policies are
// evaluated by the server, and only with IAM enforcement on.
package iam

import (
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/awsquery"
	"github.com/stratus-emulator/stratus/internal/clock"
)

const namespace = "https://iam.amazonaws.com/doc/2010-05-08/"

// Service holds the identities and policies of one emulator's account. IAM
// is global: its ARNs name no region.
type Service struct {
	identity awsapi.Identity
	clock    clock.Clock
	// authz is set when IAM enforcement is on; nil checks nothing.
	authz awsapi.Authorizer
	// faults is set when faults can be injected; nil injects none.
	faults  awsapi.FaultInjector
	started time.Time

	mu sync.Mutex
	// Names are unique regardless of case, as in IAM: the maps are keyed by
	// the lower-case name.
	users    map[string]*user
	groups   map[string]*group
	roles    map[string]*role
	profiles map[string]*instanceProfile
	policies map[string]*managedPolicy // by ARN
	keys     map[string]*user          // access key id → its user
	aliases  []string
}

type tag struct{ Key, Value string }

// holder is what a user, group or role has in common: the policies it carries.
type holder struct {
	inline   map[string]string // inline policy name → document
	attached []*managedPolicy  // in attach order
}

type user struct {
	name, path, id string
	created        time.Time
	tags           []tag
	boundary       string
	policies       holder
	accessKeys     []*accessKey
}

type accessKey struct {
	id, secret, status string
	created            time.Time
}

type group struct {
	name, path, id string
	created        time.Time
	members        []*user
	policies       holder
}

type role struct {
	name, path, id, description string
	created                     time.Time
	trust                       string
	maxSession                  int
	tags                        []tag
	boundary                    string
	policies                    holder
}

type managedPolicy struct {
	arn, name, path, id, description string
	created, updated                 time.Time
	awsManaged                       bool
	defaultVersion                   string
	versions                         []*policyVersion // oldest first
	nextVersion                      int
	tags                             []tag
}

type policyVersion struct {
	id, document string
	created      time.Time
}

type instanceProfile struct {
	name, path, id string
	created        time.Time
	roles          []*role
	tags           []tag
}

func New(identity awsapi.Identity, c clock.Clock) *Service {
	s := &Service{identity: identity, clock: c, started: c.Now()}
	s.resetLocked()
	return s
}

func (s *Service) Name() string         { return "iam" }
func (s *Service) TargetPrefix() string { return "" }

// Reset drops every identity and policy.
func (s *Service) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resetLocked()
}

func (s *Service) resetLocked() {
	s.users = map[string]*user{}
	s.groups = map[string]*group{}
	s.roles = map[string]*role{}
	s.profiles = map[string]*instanceProfile{}
	s.policies = map[string]*managedPolicy{}
	s.keys = map[string]*user{}
	s.aliases = nil
}

type operation func(s *Service, q *awsquery.Request) (any, error)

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
			Message: "stratus does not implement the IAM operation " + q.Action + ".",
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

var operations map[string]operation

func init() {
	operations = map[string]operation{
		"CreateUser":                    (*Service).createUser,
		"GetUser":                       (*Service).getUser,
		"UpdateUser":                    (*Service).updateUser,
		"DeleteUser":                    (*Service).deleteUser,
		"ListUsers":                     (*Service).listUsers,
		"TagUser":                       (*Service).tagUser,
		"UntagUser":                     (*Service).untagUser,
		"ListUserTags":                  (*Service).listUserTags,
		"PutUserPermissionsBoundary":    (*Service).putUserPermissionsBoundary,
		"DeleteUserPermissionsBoundary": (*Service).deleteUserPermissionsBoundary,
		"CreateAccessKey":               (*Service).createAccessKey,
		"ListAccessKeys":                (*Service).listAccessKeys,
		"UpdateAccessKey":               (*Service).updateAccessKey,
		"DeleteAccessKey":               (*Service).deleteAccessKey,
		"GetAccessKeyLastUsed":          (*Service).getAccessKeyLastUsed,
		"CreateGroup":                   (*Service).createGroup,
		"GetGroup":                      (*Service).getGroup,
		"UpdateGroup":                   (*Service).updateGroup,
		"DeleteGroup":                   (*Service).deleteGroup,
		"ListGroups":                    (*Service).listGroups,
		"AddUserToGroup":                (*Service).addUserToGroup,
		"RemoveUserFromGroup":           (*Service).removeUserFromGroup,
		"ListGroupsForUser":             (*Service).listGroupsForUser,
		"CreateRole":                    (*Service).createRole,
		"GetRole":                       (*Service).getRole,
		"UpdateRole":                    (*Service).updateRole,
		"UpdateRoleDescription":         (*Service).updateRoleDescription,
		"UpdateAssumeRolePolicy":        (*Service).updateAssumeRolePolicy,
		"DeleteRole":                    (*Service).deleteRole,
		"ListRoles":                     (*Service).listRoles,
		"TagRole":                       (*Service).tagRole,
		"UntagRole":                     (*Service).untagRole,
		"ListRoleTags":                  (*Service).listRoleTags,
		"PutRolePermissionsBoundary":    (*Service).putRolePermissionsBoundary,
		"DeleteRolePermissionsBoundary": (*Service).deleteRolePermissionsBoundary,
		"PutUserPolicy":                 inlinePut(userHolder),
		"GetUserPolicy":                 inlineGet(userHolder),
		"DeleteUserPolicy":              inlineDelete(userHolder),
		"ListUserPolicies":              inlineList(userHolder),
		"PutGroupPolicy":                inlinePut(groupHolder),
		"GetGroupPolicy":                inlineGet(groupHolder),
		"DeleteGroupPolicy":             inlineDelete(groupHolder),
		"ListGroupPolicies":             inlineList(groupHolder),
		"PutRolePolicy":                 inlinePut(roleHolder),
		"GetRolePolicy":                 inlineGet(roleHolder),
		"DeleteRolePolicy":              inlineDelete(roleHolder),
		"ListRolePolicies":              inlineList(roleHolder),
		"AttachUserPolicy":              attach(userHolder),
		"DetachUserPolicy":              detach(userHolder),
		"ListAttachedUserPolicies":      listAttached(userHolder),
		"AttachGroupPolicy":             attach(groupHolder),
		"DetachGroupPolicy":             detach(groupHolder),
		"ListAttachedGroupPolicies":     listAttached(groupHolder),
		"AttachRolePolicy":              attach(roleHolder),
		"DetachRolePolicy":              detach(roleHolder),
		"ListAttachedRolePolicies":      listAttached(roleHolder),
		"CreatePolicy":                  (*Service).createPolicy,
		"GetPolicy":                     (*Service).getPolicy,
		"DeletePolicy":                  (*Service).deletePolicy,
		"ListPolicies":                  (*Service).listPolicies,
		"CreatePolicyVersion":           (*Service).createPolicyVersion,
		"GetPolicyVersion":              (*Service).getPolicyVersion,
		"ListPolicyVersions":            (*Service).listPolicyVersions,
		"DeletePolicyVersion":           (*Service).deletePolicyVersion,
		"SetDefaultPolicyVersion":       (*Service).setDefaultPolicyVersion,
		"TagPolicy":                     (*Service).tagPolicy,
		"UntagPolicy":                   (*Service).untagPolicy,
		"ListPolicyTags":                (*Service).listPolicyTags,
		"ListEntitiesForPolicy":         (*Service).listEntitiesForPolicy,
		"CreateInstanceProfile":         (*Service).createInstanceProfile,
		"GetInstanceProfile":            (*Service).getInstanceProfile,
		"DeleteInstanceProfile":         (*Service).deleteInstanceProfile,
		"ListInstanceProfiles":          (*Service).listInstanceProfiles,
		"AddRoleToInstanceProfile":      (*Service).addRoleToInstanceProfile,
		"RemoveRoleFromInstanceProfile": (*Service).removeRoleFromInstanceProfile,
		"ListInstanceProfilesForRole":   (*Service).listInstanceProfilesForRole,
		"TagInstanceProfile":            (*Service).tagInstanceProfile,
		"UntagInstanceProfile":          (*Service).untagInstanceProfile,
		"ListInstanceProfileTags":       (*Service).listInstanceProfileTags,
		"GetAccountSummary":             (*Service).getAccountSummary,
		"ListAccountAliases":            (*Service).listAccountAliases,
		"CreateAccountAlias":            (*Service).createAccountAlias,
		"DeleteAccountAlias":            (*Service).deleteAccountAlias,
	}
}

// arn builds the ARN of an IAM resource: global, so without a region.
func (s *Service) arn(kind, path, name string) string {
	return "arn:aws:iam::" + s.identity.Account + ":" + kind + path + name
}

func key(name string) string { return strings.ToLower(name) }
