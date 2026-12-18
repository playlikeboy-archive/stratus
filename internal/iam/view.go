package iam

import (
	"slices"
	"strings"
	"time"
)

// This file gives read-only views of the stored identities and policies, for
// the web panel. Nothing here changes state, and no view carries an access
// key's secret.

// Entity kinds a view names.
const (
	EntityRole  = "role"
	EntityUser  = "user"
	EntityGroup = "group"
)

// PolicyRef names a managed policy attached to a user, group or role.
type PolicyRef struct {
	Name, ARN  string
	AWSManaged bool
}

// InlinePolicy is an inline policy and its document.
type InlinePolicy struct{ Name, Document string }

// AccessKeyView describes an access key without its secret.
type AccessKeyView struct {
	ID, Status string
	Created    time.Time
}

// EntityView describes a user, group or role.
type EntityView struct {
	Kind, Name, Path, ID, ARN string
	Created                   time.Time
	Description               string // roles only
	Trust                     string // roles only: the assume-role policy document
	MaxSession                int    // roles only, in seconds
	Boundary                  string // the permissions boundary's ARN, if any
	Tags                      map[string]string
	Attached                  []PolicyRef
	Inline                    []InlinePolicy  // by name
	Groups                    []string        // users: the groups they belong to, by name
	Members                   []string        // groups: their users, by name
	AccessKeys                []AccessKeyView // users only
}

// PolicyVersionView is one version of a managed policy.
type PolicyVersionView struct {
	ID, Document string
	Created      time.Time
	Default      bool
}

// EntityRef names a user, group or role.
type EntityRef struct{ Kind, Name string }

// PolicyView describes a managed policy.
type PolicyView struct {
	Name, Path, ID, ARN, Description string
	Created, Updated                 time.Time
	AWSManaged                       bool
	DefaultVersion                   string
	Document                         string // of the default version
	Versions                         []PolicyVersionView
	Tags                             map[string]string
	AttachedTo                       []EntityRef // by kind, then name
	Boundary                         []EntityRef // the entities it bounds
}

func tagMap(tags []tag) map[string]string {
	if len(tags) == 0 {
		return nil
	}
	m := make(map[string]string, len(tags))
	for _, t := range tags {
		m[t.Key] = t.Value
	}
	return m
}

func (h *holder) view(e *EntityView) {
	for _, p := range h.attached {
		e.Attached = append(e.Attached, PolicyRef{Name: p.name, ARN: p.arn, AWSManaged: p.awsManaged})
	}
	for name, doc := range h.inline {
		e.Inline = append(e.Inline, InlinePolicy{Name: name, Document: doc})
	}
	slices.SortFunc(e.Inline, func(a, b InlinePolicy) int { return strings.Compare(a.Name, b.Name) })
}

func (s *Service) roleViewLocked(r *role) EntityView {
	e := EntityView{
		Kind: EntityRole, Name: r.name, Path: r.path, ID: r.id, ARN: s.roleARN(r), Created: r.created,
		Description: r.description, Trust: r.trust, MaxSession: r.maxSession, Boundary: r.boundary, Tags: tagMap(r.tags),
	}
	r.policies.view(&e)
	return e
}

func (s *Service) userViewLocked(u *user) EntityView {
	e := EntityView{
		Kind: EntityUser, Name: u.name, Path: u.path, ID: u.id, ARN: s.userARN(u), Created: u.created,
		Boundary: u.boundary, Tags: tagMap(u.tags),
	}
	u.policies.view(&e)
	for _, g := range s.groups {
		if slices.Contains(g.members, u) {
			e.Groups = append(e.Groups, g.name)
		}
	}
	slices.Sort(e.Groups)
	for _, k := range u.accessKeys {
		e.AccessKeys = append(e.AccessKeys, AccessKeyView{ID: k.id, Status: k.status, Created: k.created})
	}
	return e
}

func (s *Service) groupViewLocked(g *group) EntityView {
	e := EntityView{Kind: EntityGroup, Name: g.name, Path: g.path, ID: g.id, ARN: s.arn("group", g.path, g.name), Created: g.created}
	g.policies.view(&e)
	for _, u := range g.members {
		e.Members = append(e.Members, u.name)
	}
	slices.Sort(e.Members)
	return e
}

// Entities lists the users, groups or roles (kind is one of the Entity
// constants), by name.
func (s *Service) Entities(kind string) []EntityView {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []EntityView
	switch kind {
	case EntityRole:
		for _, r := range s.roles {
			out = append(out, s.roleViewLocked(r))
		}
	case EntityUser:
		for _, u := range s.users {
			out = append(out, s.userViewLocked(u))
		}
	case EntityGroup:
		for _, g := range s.groups {
			out = append(out, s.groupViewLocked(g))
		}
	}
	slices.SortFunc(out, func(a, b EntityView) int { return strings.Compare(key(a.Name), key(b.Name)) })
	return out
}

// Entity describes the user, group or role named name.
func (s *Service) Entity(kind, name string) (EntityView, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch kind {
	case EntityRole:
		if r, ok := s.roles[key(name)]; ok {
			return s.roleViewLocked(r), true
		}
	case EntityUser:
		if u, ok := s.users[key(name)]; ok {
			return s.userViewLocked(u), true
		}
	case EntityGroup:
		if g, ok := s.groups[key(name)]; ok {
			return s.groupViewLocked(g), true
		}
	}
	return EntityView{}, false
}

func (s *Service) policyViewLocked(p *managedPolicy) PolicyView {
	v := PolicyView{
		Name: p.name, Path: p.path, ID: p.id, ARN: p.arn, Description: p.description,
		Created: p.created, Updated: p.updated, AWSManaged: p.awsManaged, DefaultVersion: p.defaultVersion,
		Tags: tagMap(p.tags),
	}
	for i := len(p.versions) - 1; i >= 0; i-- {
		pv := p.versions[i]
		def := pv.id == p.defaultVersion
		if def {
			v.Document = pv.document
		}
		v.Versions = append(v.Versions, PolicyVersionView{ID: pv.id, Document: pv.document, Created: pv.created, Default: def})
	}
	var attached, bounds []EntityRef
	for _, g := range s.groups {
		if slices.Contains(g.policies.attached, p) {
			attached = append(attached, EntityRef{EntityGroup, g.name})
		}
	}
	for _, r := range s.roles {
		if slices.Contains(r.policies.attached, p) {
			attached = append(attached, EntityRef{EntityRole, r.name})
		}
		if r.boundary == p.arn {
			bounds = append(bounds, EntityRef{EntityRole, r.name})
		}
	}
	for _, u := range s.users {
		if slices.Contains(u.policies.attached, p) {
			attached = append(attached, EntityRef{EntityUser, u.name})
		}
		if u.boundary == p.arn {
			bounds = append(bounds, EntityRef{EntityUser, u.name})
		}
	}
	byRef := func(a, b EntityRef) int {
		if c := strings.Compare(a.Kind, b.Kind); c != 0 {
			return c
		}
		return strings.Compare(key(a.Name), key(b.Name))
	}
	slices.SortFunc(attached, byRef)
	slices.SortFunc(bounds, byRef)
	v.AttachedTo, v.Boundary = attached, bounds
	return v
}

// ManagedPolicies lists the customer managed policies and the AWS managed
// ones in use, by name.
func (s *Service) ManagedPolicies() []PolicyView {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]PolicyView, 0, len(s.policies))
	for _, p := range s.policies {
		out = append(out, s.policyViewLocked(p))
	}
	slices.SortFunc(out, func(a, b PolicyView) int {
		if c := strings.Compare(key(a.Name), key(b.Name)); c != 0 {
			return c
		}
		return strings.Compare(a.ARN, b.ARN)
	})
	return out
}

// ManagedPolicy describes the managed policy arn names, if stratus has it.
func (s *Service) ManagedPolicy(arn string) (PolicyView, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.policies[arn]
	if !ok {
		return PolicyView{}, false
	}
	return s.policyViewLocked(p), true
}
