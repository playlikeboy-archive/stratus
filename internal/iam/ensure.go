package iam

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// ErrConflict is wrapped by the errors of the Ensure functions for an entity
// that exists and differs in a way that cannot be changed in place.
var ErrConflict = errors.New("cannot be changed in place")

// GroupSpec is a group to create.
type GroupSpec struct {
	Name, Path      string
	Policies        map[string]string // inline policies, by name
	ManagedPolicies []string          // names or ARNs
}

// UserSpec is a user to create.
type UserSpec struct {
	Name, Path      string
	Groups          []string
	Tags            map[string]string
	Policies        map[string]string // inline policies, by name
	ManagedPolicies []string          // names or ARNs
}

func tagList(m map[string]string) []tag {
	var out []tag
	for _, k := range slices.Sorted(maps.Keys(m)) {
		out = append(out, tag{Key: k, Value: m[k]})
	}
	return out
}

// EnsurePolicy creates the customer managed policy, or gives the one that
// exists the document as a new default version when it differs; the oldest
// version that is not the default makes room when it has five.
func (s *Service) EnsurePolicy(spec PolicySpec) error {
	if spec.Path == "" {
		spec.Path = "/"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.customerPolicyByNameLocked(spec.Name)
	if p == nil {
		_, err := s.createPolicyLocked(spec, tagList(spec.Tags))
		return err
	}
	if p.path != spec.Path {
		return fmt.Errorf("its path is %s, the manifest declares %s: %w", p.path, spec.Path, ErrConflict)
	}
	if err := checkManagedDocument(spec.Document); err != nil {
		return err
	}
	if tags, err := mergeTags(p.tags, tagList(spec.Tags)); err == nil {
		p.tags = tags
	} else {
		return err
	}
	if spec.Description != "" {
		p.description = spec.Description
	}
	for _, v := range p.versions {
		if v.id == p.defaultVersion && v.document == spec.Document {
			return nil
		}
	}
	if len(p.versions) >= maxPolicyVersions {
		i := slices.IndexFunc(p.versions, func(v *policyVersion) bool { return v.id != p.defaultVersion })
		p.versions = slices.Delete(p.versions, i, i+1)
	}
	_, err := s.addVersionLocked(p, spec.Document, true)
	return err
}

func (s *Service) customerPolicyByNameLocked(name string) *managedPolicy {
	for _, p := range s.policies {
		if !p.awsManaged && key(p.name) == key(name) {
			return p
		}
	}
	return nil
}

// resolvePoliciesLocked finds the managed policies refs names: an ARN, or
// the name of a customer managed policy.
func (s *Service) resolvePoliciesLocked(refs []string) ([]*managedPolicy, error) {
	var out []*managedPolicy
	for _, ref := range refs {
		if strings.HasPrefix(ref, "arn:") {
			p, err := s.policyLocked(ref, true)
			if err != nil {
				return nil, err
			}
			out = append(out, p)
			continue
		}
		p := s.customerPolicyByNameLocked(ref)
		if p == nil {
			return nil, errNoSuchEntity("Policy " + ref + " does not exist.")
		}
		out = append(out, p)
	}
	return out, nil
}

// applyPoliciesLocked puts the inline policies and attaches the managed
// ones; those h has besides stay.
func (s *Service) applyPoliciesLocked(k holderKind, h *holder, inline map[string]string, managed []string) error {
	for _, name := range slices.Sorted(maps.Keys(inline)) {
		if err := checkName("PolicyName", name, maxPolicyName); err != nil {
			return err
		}
		if err := k.put(h, name, inline[name]); err != nil {
			return fmt.Errorf("inline policy %q: %w", name, err)
		}
	}
	policies, err := s.resolvePoliciesLocked(managed)
	if err != nil {
		return err
	}
	for _, p := range policies {
		if err := attachLocked(h, p); err != nil {
			return err
		}
	}
	return nil
}

// EnsureGroup creates the group, or moves the one that exists to the path,
// and gives it the policies.
func (s *Service) EnsureGroup(spec GroupSpec) error {
	if spec.Path == "" {
		spec.Path = "/"
	}
	if err := checkName("GroupName", spec.Name, maxGroupName); err != nil {
		return err
	}
	if err := checkPath("Path", spec.Path); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	g, ok := s.groups[key(spec.Name)]
	if !ok {
		var err error
		if g, err = s.createGroupLocked(spec.Name, spec.Path); err != nil {
			return err
		}
	}
	g.path = spec.Path
	return s.applyPoliciesLocked(groupHolder, &g.policies, spec.Policies, spec.ManagedPolicies)
}

// EnsureRole creates the role, or gives the one that exists the trust
// policy, description, session duration, tags and policies. A role cannot
// move to another path.
func (s *Service) EnsureRole(spec RoleSpec) error {
	if spec.Path == "" {
		spec.Path = "/"
	}
	if spec.MaxSessionDuration != 0 {
		if err := checkMaxSession(spec.MaxSessionDuration); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.roles[key(spec.Name)]
	if !ok {
		var err error
		if r, err = s.createRoleLocked(spec, tagList(spec.Tags)); err != nil {
			return err
		}
	} else {
		if r.path != spec.Path {
			return fmt.Errorf("its path is %s, the manifest declares %s: %w", r.path, spec.Path, ErrConflict)
		}
		if _, err := checkPolicy(spec.AssumeRolePolicy); err != nil {
			return err
		}
		if err := checkDescription(spec.Description); err != nil {
			return err
		}
		tags, err := mergeTags(r.tags, tagList(spec.Tags))
		if err != nil {
			return err
		}
		if spec.PermissionsBoundary != "" {
			if _, err := s.policyLocked(spec.PermissionsBoundary, true); err != nil {
				return err
			}
		}
		r.trust, r.description, r.tags, r.boundary = spec.AssumeRolePolicy, spec.Description, tags, spec.PermissionsBoundary
		r.maxSession = max(spec.MaxSessionDuration, maxSessionDefault)
	}
	return s.applyPoliciesLocked(roleHolder, &r.policies, spec.Policies, spec.ManagedPolicies)
}

// EnsureUser creates the user, or moves the one that exists to the path, and
// gives it the tags, the groups and the policies.
func (s *Service) EnsureUser(spec UserSpec) error {
	if spec.Path == "" {
		spec.Path = "/"
	}
	if err := checkName("UserName", spec.Name, maxUserName); err != nil {
		return err
	}
	if err := checkPath("Path", spec.Path); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	groups := make([]*group, 0, len(spec.Groups))
	for _, name := range spec.Groups {
		g, err := s.groupLocked(name)
		if err != nil {
			return err
		}
		groups = append(groups, g)
	}
	u, ok := s.users[key(spec.Name)]
	if !ok {
		var err error
		if u, err = s.createUserLocked(spec.Name, spec.Path, nil); err != nil {
			return err
		}
	}
	tags, err := mergeTags(u.tags, tagList(spec.Tags))
	if err != nil {
		return err
	}
	u.path, u.tags = spec.Path, tags
	for _, g := range groups {
		if !slices.Contains(g.members, u) {
			g.members = append(g.members, u)
		}
	}
	return s.applyPoliciesLocked(userHolder, &u.policies, spec.Policies, spec.ManagedPolicies)
}

// Principal is an IAM user, as the owner of an access key.
type Principal struct {
	Name, ID, ARN string
	Active        bool // the key is active
}

// AccessKeyOwner returns the user whose access key id is.
func (s *Service) AccessKeyOwner(id string) (Principal, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.keys[id]
	if !ok {
		return Principal{}, false
	}
	active := false
	for _, k := range u.accessKeys {
		if k.id == id {
			active = k.status == "Active"
		}
	}
	return Principal{Name: u.name, ID: u.id, ARN: s.userARN(u), Active: active}, true
}

// RoleInfo is what STS needs to know of a role it is asked to assume.
type RoleInfo struct {
	Name, ID, ARN      string
	MaxSessionDuration int
}

// Role returns the role of this account that arn names.
func (s *Service) Role(arn string) (RoleInfo, bool) {
	prefix := "arn:aws:iam::" + s.identity.Account + ":role/"
	if !strings.HasPrefix(arn, prefix) {
		return RoleInfo{}, false
	}
	rest := strings.TrimPrefix(arn, prefix)
	name := rest[strings.LastIndex(rest, "/")+1:]
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.roles[key(name)]
	if !ok || s.roleARN(r) != arn {
		return RoleInfo{}, false
	}
	return RoleInfo{Name: r.name, ID: r.id, ARN: s.roleARN(r), MaxSessionDuration: r.maxSession}, true
}

// Account is the account id of the emulator.
func (s *Service) Account() string { return s.identity.Account }
