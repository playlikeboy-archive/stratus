package iam

import (
	"slices"
	"strings"
)

// This file is what IAM enforcement reads: the policies that apply to a
// user or a role, and the trust policy of a role. Nothing here evaluates a
// policy; internal/iampolicy does, for the server.

// PolicyDocument is one policy that applies to a principal.
type PolicyDocument struct {
	// Name is the policy's name: of an inline policy, or of a managed one.
	Name string
	// ARN is the ARN of a managed policy; empty for an inline policy.
	ARN string
	// Document is the policy as JSON: the default version of a managed
	// policy. For an AWS managed policy it is a placeholder without
	// statements, as stratus does not know AWS's documents.
	Document   string
	AWSManaged bool
}

// Permissions are the policies of a user or a role.
type Permissions struct {
	// ARN and ID are the principal's ARN, with its path, and unique id.
	ARN, ID string
	// Identity holds the identity-based policies: the inline and attached
	// policies of the principal and, for a user, of its groups.
	Identity []PolicyDocument
	// Boundary is the permissions boundary; nil when there is none. A
	// boundary that names a policy that is gone has an empty Document.
	Boundary *PolicyDocument
	// Tags are the principal's tags (aws:PrincipalTag).
	Tags map[string]string
	// Trust is a role's trust policy.
	Trust string
}

// UserPermissions returns the policies of the user arn names.
func (s *Service) UserPermissions(arn string) (Permissions, bool) {
	name := arn[strings.LastIndex(arn, "/")+1:]
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.users[key(name)]
	if !ok || s.userARN(u) != arn {
		return Permissions{}, false
	}
	p := Permissions{ARN: arn, ID: u.id, Tags: tagMapOf(u.tags), Boundary: s.boundaryLocked(u.boundary)}
	p.Identity = holderDocuments(&u.policies)
	for _, name := range sortedGroupKeys(s.groups) {
		g := s.groups[name]
		for _, member := range g.members {
			if member == u {
				p.Identity = append(p.Identity, holderDocuments(&g.policies)...)
				break
			}
		}
	}
	return p, true
}

// RolePermissions returns the policies and the trust policy of the role
// with the name, as the last part of a role's or an assumed-role session's
// ARN gives it.
func (s *Service) RolePermissions(name string) (Permissions, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.roles[key(name)]
	if !ok {
		return Permissions{}, false
	}
	return Permissions{ARN: s.roleARN(r), ID: r.id, Tags: tagMapOf(r.tags), Boundary: s.boundaryLocked(r.boundary),
		Identity: holderDocuments(&r.policies), Trust: r.trust}, true
}

// PolicyDocumentOf returns the default version of the managed policy arn names.
func (s *Service) PolicyDocumentOf(arn string) (PolicyDocument, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.policies[arn]
	if !ok {
		return PolicyDocument{}, false
	}
	return managedDocument(p), true
}

func (s *Service) boundaryLocked(arn string) *PolicyDocument {
	if arn == "" {
		return nil
	}
	if p, ok := s.policies[arn]; ok {
		d := managedDocument(p)
		return &d
	}
	return &PolicyDocument{Name: arn[strings.LastIndex(arn, "/")+1:], ARN: arn}
}

func managedDocument(p *managedPolicy) PolicyDocument {
	d := PolicyDocument{Name: p.name, ARN: p.arn, AWSManaged: p.awsManaged}
	for _, v := range p.versions {
		if v.id == p.defaultVersion {
			d.Document = v.document
		}
	}
	return d
}

func holderDocuments(h *holder) []PolicyDocument {
	out := make([]PolicyDocument, 0, len(h.inline)+len(h.attached))
	for _, name := range sortedKeys(h.inline) {
		out = append(out, PolicyDocument{Name: name, Document: h.inline[name]})
	}
	for _, p := range h.attached {
		out = append(out, managedDocument(p))
	}
	return out
}

func tagMapOf(tags []tag) map[string]string {
	if len(tags) == 0 {
		return nil
	}
	m := make(map[string]string, len(tags))
	for _, t := range tags {
		m[t.Key] = t.Value
	}
	return m
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func sortedGroupKeys(m map[string]*group) []string { return sortedKeys(m) }
