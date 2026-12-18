package iam

import (
	"strconv"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsquery"
)

func (s *Service) roleARN(r *role) string { return s.arn("role", r.path, r.name) }

// roleXML is the role as GetRole answers it; a list leaves out its tags,
// boundary and last use, as ListRoles does.
func (s *Service) roleXML(r *role, full bool) xmlRole {
	x := xmlRole{
		Path: r.path, RoleName: r.name, RoleID: r.id, Arn: s.roleARN(r), CreateDate: awsquery.Time(r.created),
		AssumeRolePolicyDocument: encodeDocument(r.trust), Description: r.description, MaxSessionDuration: r.maxSession,
	}
	if full {
		x.PermissionsBoundary = boundaryXML(r.boundary)
		x.Tags = tagsXML(r.tags)
		x.RoleLastUsed = &xmlRoleLastUsed{}
	}
	return x
}

func (s *Service) roleLocked(name string) (*role, error) {
	r, ok := s.roles[key(name)]
	if !ok {
		return nil, errNoSuchEntity("The role with name " + name + " cannot be found.")
	}
	return r, nil
}

func (s *Service) roleParam(q *awsquery.Request) (*role, error) {
	name := q.String("RoleName")
	if name == "" {
		return nil, errMissing("RoleName")
	}
	return s.roleLocked(name)
}

func checkMaxSession(n int) error {
	if n < maxSessionDefault || n > maxSessionLimit {
		return errValidation("1 validation error detected: Value '" + strconv.Itoa(n) +
			"' at 'maxSessionDuration' failed to satisfy constraint: Member must have value between 3600 and 43200")
	}
	return nil
}

func checkDescription(d string) error {
	if len(d) > maxDescription {
		return errValidation("1 validation error detected: Value at 'description' failed to satisfy constraint: Member must have length less than or equal to 1000")
	}
	return nil
}

type roleResult struct {
	Role xmlRole `xml:"Role"`
}

// RoleSpec is a role to create.
type RoleSpec struct {
	Name, Path, Description string
	AssumeRolePolicy        string
	// MaxSessionDuration is in seconds; zero is the default, one hour.
	MaxSessionDuration  int
	Tags                map[string]string
	PermissionsBoundary string
	// Policies are inline policies, by name; ManagedPolicies are the names or
	// ARNs of the managed policies attached. CreateRole ignores both.
	Policies        map[string]string
	ManagedPolicies []string
}

func (s *Service) createRole(q *awsquery.Request) (any, error) {
	spec := RoleSpec{Name: q.String("RoleName"), Description: q.String("Description"),
		AssumeRolePolicy: q.String("AssumeRolePolicyDocument"), PermissionsBoundary: q.String("PermissionsBoundary")}
	if spec.Name == "" {
		return nil, errMissing("RoleName")
	}
	if !q.Has("AssumeRolePolicyDocument") {
		return nil, errMissing("AssumeRolePolicyDocument")
	}
	var err error
	if spec.Path, err = pathParam(q, "Path"); err != nil {
		return nil, err
	}
	if n, ok, err := q.Int("MaxSessionDuration"); err != nil {
		return nil, err
	} else if ok {
		if err := checkMaxSession(n); err != nil {
			return nil, err
		}
		spec.MaxSessionDuration = n
	}
	tags, err := tagsParam(q)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.createRoleLocked(spec, tags)
	if err != nil {
		return nil, err
	}
	return roleResult{s.roleXML(r, true)}, nil
}

func (s *Service) createRoleLocked(spec RoleSpec, tags []tag) (*role, error) {
	if err := checkName("RoleName", spec.Name, maxRoleName); err != nil {
		return nil, err
	}
	if spec.Path == "" {
		spec.Path = "/"
	}
	if err := checkPath("Path", spec.Path); err != nil {
		return nil, err
	}
	if err := checkDescription(spec.Description); err != nil {
		return nil, err
	}
	if _, err := checkPolicy(spec.AssumeRolePolicy); err != nil {
		return nil, err
	}
	if spec.MaxSessionDuration == 0 {
		spec.MaxSessionDuration = maxSessionDefault
	}
	tags, err := mergeTags(nil, tags)
	if err != nil {
		return nil, err
	}
	if _, ok := s.roles[key(spec.Name)]; ok {
		return nil, errAlreadyExists("Role with name " + spec.Name + " already exists.")
	}
	if spec.PermissionsBoundary != "" {
		if _, err := s.policyLocked(spec.PermissionsBoundary, true); err != nil {
			return nil, err
		}
	}
	r := &role{
		name: spec.Name, path: spec.Path, id: newID("AROA"), description: spec.Description, created: s.clock.Now(),
		trust: spec.AssumeRolePolicy, maxSession: spec.MaxSessionDuration, tags: tags, boundary: spec.PermissionsBoundary,
		policies: holder{inline: map[string]string{}},
	}
	s.roles[key(spec.Name)] = r
	return r, nil
}

func (s *Service) getRole(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.roleParam(q)
	if err != nil {
		return nil, err
	}
	return roleResult{s.roleXML(r, true)}, nil
}

func (s *Service) updateRole(q *awsquery.Request) (any, error) {
	description := q.Optional("Description")
	if description != nil {
		if err := checkDescription(*description); err != nil {
			return nil, err
		}
	}
	maxSession, hasMax, err := q.Int("MaxSessionDuration")
	if err != nil {
		return nil, err
	}
	if hasMax {
		if err := checkMaxSession(maxSession); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.roleParam(q)
	if err != nil {
		return nil, err
	}
	if description != nil {
		r.description = *description
	}
	if hasMax {
		r.maxSession = maxSession
	}
	return struct{}{}, nil
}

func (s *Service) updateRoleDescription(q *awsquery.Request) (any, error) {
	description := q.String("Description")
	if !q.Has("Description") {
		return nil, errMissing("Description")
	}
	if err := checkDescription(description); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.roleParam(q)
	if err != nil {
		return nil, err
	}
	r.description = description
	return roleResult{s.roleXML(r, true)}, nil
}

func (s *Service) updateAssumeRolePolicy(q *awsquery.Request) (any, error) {
	if !q.Has("PolicyDocument") {
		return nil, errMissing("PolicyDocument")
	}
	document := q.String("PolicyDocument")
	if _, err := checkPolicy(document); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.roleParam(q)
	if err != nil {
		return nil, err
	}
	r.trust = document
	return nil, nil
}

func (s *Service) deleteRole(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.roleParam(q)
	if err != nil {
		return nil, err
	}
	switch {
	case len(r.policies.inline) > 0:
		return nil, errDeleteConflict("Cannot delete entity, must delete policies first.")
	case len(r.policies.attached) > 0:
		return nil, errDeleteConflict("Cannot delete entity, must detach all policies first.")
	case len(s.profilesOfLocked(r)) > 0:
		return nil, errDeleteConflict("Cannot delete entity, must remove roles from instance profile first.")
	}
	delete(s.roles, key(r.name))
	return nil, nil
}

type listRolesResult struct {
	Roles awsquery.List[xmlRole] `xml:"Roles"`
	page
}

func (s *Service) listRoles(q *awsquery.Request) (any, error) {
	prefix := q.String("PathPrefix")
	s.mu.Lock()
	defer s.mu.Unlock()
	var roles []*role
	for _, r := range s.roles {
		if strings.HasPrefix(r.path, prefix) {
			roles = append(roles, r)
		}
	}
	items, p, err := paginate(q, roles, func(r *role) string { return key(r.name) })
	if err != nil {
		return nil, err
	}
	out := make([]xmlRole, len(items))
	for i, r := range items {
		out[i] = s.roleXML(r, false)
	}
	return listRolesResult{awsquery.Members(out), p}, nil
}

func (s *Service) tagRole(q *awsquery.Request) (any, error) {
	tags, err := tagsParam(q)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.roleParam(q)
	if err != nil {
		return nil, err
	}
	r.tags, err = mergeTags(r.tags, tags)
	return nil, err
}

func (s *Service) untagRole(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.roleParam(q)
	if err != nil {
		return nil, err
	}
	r.tags = removeTags(r.tags, q.Strings("TagKeys"))
	return nil, nil
}

func (s *Service) listRoleTags(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.roleParam(q)
	if err != nil {
		return nil, err
	}
	return listTags(q, r.tags)
}

func (s *Service) putRolePermissionsBoundary(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.roleParam(q)
	if err != nil {
		return nil, err
	}
	arn, err := s.boundaryParamLocked(q)
	if err != nil {
		return nil, err
	}
	r.boundary = arn
	return nil, nil
}

func (s *Service) deleteRolePermissionsBoundary(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.roleParam(q)
	if err != nil {
		return nil, err
	}
	r.boundary = ""
	return nil, nil
}
