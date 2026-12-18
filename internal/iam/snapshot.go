package iam

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// snapshotFormat is the version of what Snapshot writes. Restore reads only
// this one: a state written by another version is refused, never half read.
const snapshotFormat = 1

// The names Snapshot and Restore pass to keep: the kind of entity, a slash
// and its name, such as "role/billing-worker".
const (
	KindUser            = "user"
	KindGroup           = "group"
	KindRole            = "role"
	KindPolicy          = "policy"
	KindInstanceProfile = "instance-profile"
)

// ResourceName is the name of an entity as keep is asked about it.
func ResourceName(kind, name string) string { return kind + "/" + name }

type snapshot struct {
	Format   int               `json:"format"`
	Policies []policySnapshot  `json:"policies"`
	Users    []userSnapshot    `json:"users"`
	Groups   []groupSnapshot   `json:"groups"`
	Roles    []roleSnapshot    `json:"roles"`
	Profiles []profileSnapshot `json:"instanceProfiles"`
	Aliases  []string          `json:"aliases,omitempty"`
}

type tagSnapshot struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type holderSnapshot struct {
	Inline   map[string]string `json:"inline,omitempty"`
	Attached []string          `json:"attached,omitempty"` // policy ARNs
}

type policySnapshot struct {
	ARN            string            `json:"arn"`
	Name           string            `json:"name"`
	Path           string            `json:"path"`
	ID             string            `json:"id"`
	Description    string            `json:"description,omitempty"`
	Created        time.Time         `json:"created"`
	Updated        time.Time         `json:"updated"`
	AWSManaged     bool              `json:"awsManaged,omitempty"`
	DefaultVersion string            `json:"defaultVersion"`
	NextVersion    int               `json:"nextVersion"`
	Versions       []versionSnapshot `json:"versions"`
	Tags           []tagSnapshot     `json:"tags,omitempty"`
}

type versionSnapshot struct {
	ID       string    `json:"id"`
	Document string    `json:"document"`
	Created  time.Time `json:"created"`
}

type accessKeySnapshot struct {
	ID      string    `json:"id"`
	Secret  string    `json:"secret"`
	Status  string    `json:"status"`
	Created time.Time `json:"created"`
}

type userSnapshot struct {
	Name       string              `json:"name"`
	Path       string              `json:"path"`
	ID         string              `json:"id"`
	Created    time.Time           `json:"created"`
	Tags       []tagSnapshot       `json:"tags,omitempty"`
	Boundary   string              `json:"boundary,omitempty"`
	Policies   holderSnapshot      `json:"policies"`
	AccessKeys []accessKeySnapshot `json:"accessKeys,omitempty"`
}

type groupSnapshot struct {
	Name     string         `json:"name"`
	Path     string         `json:"path"`
	ID       string         `json:"id"`
	Created  time.Time      `json:"created"`
	Members  []string       `json:"members,omitempty"`
	Policies holderSnapshot `json:"policies"`
}

type roleSnapshot struct {
	Name        string         `json:"name"`
	Path        string         `json:"path"`
	ID          string         `json:"id"`
	Description string         `json:"description,omitempty"`
	Created     time.Time      `json:"created"`
	Trust       string         `json:"trust"`
	MaxSession  int            `json:"maxSession"`
	Tags        []tagSnapshot  `json:"tags,omitempty"`
	Boundary    string         `json:"boundary,omitempty"`
	Policies    holderSnapshot `json:"policies"`
}

type profileSnapshot struct {
	Name    string        `json:"name"`
	Path    string        `json:"path"`
	ID      string        `json:"id"`
	Created time.Time     `json:"created"`
	Roles   []string      `json:"roles,omitempty"`
	Tags    []tagSnapshot `json:"tags,omitempty"`
}

func tagsSnapshot(tags []tag) []tagSnapshot {
	var out []tagSnapshot
	for _, t := range tags {
		out = append(out, tagSnapshot{t.Key, t.Value})
	}
	return out
}

func restoreTags(tags []tagSnapshot) []tag {
	var out []tag
	for _, t := range tags {
		out = append(out, tag{t.Key, t.Value})
	}
	return out
}

func snapshotHolder(h holder) holderSnapshot {
	hs := holderSnapshot{Inline: maps.Clone(h.inline)}
	for _, p := range h.attached {
		hs.Attached = append(hs.Attached, p.arn)
	}
	return hs
}

// Snapshot returns every entity, for Restore to bring back in another
// emulator. keep says which entities, by ResourceName, to include; nil
// includes every one. The AWS managed policies in use are always included.
func (s *Service) Snapshot(keep func(name string) bool) ([]byte, error) {
	kept := func(kind, name string) bool { return keep == nil || keep(ResourceName(kind, name)) }
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := snapshot{Format: snapshotFormat, Aliases: slices.Clone(s.aliases)}
	for _, p := range s.policies {
		if !p.awsManaged && !kept(KindPolicy, p.name) {
			continue
		}
		ps := policySnapshot{
			ARN: p.arn, Name: p.name, Path: p.path, ID: p.id, Description: p.description, Created: p.created,
			Updated: p.updated, AWSManaged: p.awsManaged, DefaultVersion: p.defaultVersion, NextVersion: p.nextVersion,
			Tags: tagsSnapshot(p.tags),
		}
		for _, v := range p.versions {
			ps.Versions = append(ps.Versions, versionSnapshot{v.id, v.document, v.created})
		}
		snap.Policies = append(snap.Policies, ps)
	}
	for _, u := range s.users {
		if !kept(KindUser, u.name) {
			continue
		}
		us := userSnapshot{Name: u.name, Path: u.path, ID: u.id, Created: u.created, Tags: tagsSnapshot(u.tags),
			Boundary: u.boundary, Policies: snapshotHolder(u.policies)}
		for _, k := range u.accessKeys {
			us.AccessKeys = append(us.AccessKeys, accessKeySnapshot{k.id, k.secret, k.status, k.created})
		}
		snap.Users = append(snap.Users, us)
	}
	for _, g := range s.groups {
		if !kept(KindGroup, g.name) {
			continue
		}
		gs := groupSnapshot{Name: g.name, Path: g.path, ID: g.id, Created: g.created, Policies: snapshotHolder(g.policies)}
		for _, u := range g.members {
			gs.Members = append(gs.Members, u.name)
		}
		snap.Groups = append(snap.Groups, gs)
	}
	for _, r := range s.roles {
		if !kept(KindRole, r.name) {
			continue
		}
		snap.Roles = append(snap.Roles, roleSnapshot{
			Name: r.name, Path: r.path, ID: r.id, Description: r.description, Created: r.created, Trust: r.trust,
			MaxSession: r.maxSession, Tags: tagsSnapshot(r.tags), Boundary: r.boundary, Policies: snapshotHolder(r.policies),
		})
	}
	for _, p := range s.profiles {
		if !kept(KindInstanceProfile, p.name) {
			continue
		}
		ps := profileSnapshot{Name: p.name, Path: p.path, ID: p.id, Created: p.created, Tags: tagsSnapshot(p.tags)}
		for _, r := range p.roles {
			ps.Roles = append(ps.Roles, r.name)
		}
		snap.Profiles = append(snap.Profiles, ps)
	}
	slices.SortFunc(snap.Policies, func(a, b policySnapshot) int { return strings.Compare(a.ARN, b.ARN) })
	slices.SortFunc(snap.Users, func(a, b userSnapshot) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(snap.Groups, func(a, b groupSnapshot) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(snap.Roles, func(a, b roleSnapshot) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(snap.Profiles, func(a, b profileSnapshot) int { return strings.Compare(a.Name, b.Name) })
	return json.Marshal(snap)
}

// Restore replaces every entity with those of a snapshot. keep says which
// entities of the snapshot, by ResourceName, to bring back; nil brings every
// one. A reference to an entity not brought back, such as an attachment of a
// policy that is not kept, is dropped.
func (s *Service) Restore(data []byte, keep func(name string) bool) error {
	kept := func(kind, name string) bool { return keep == nil || keep(ResourceName(kind, name)) }
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("reading the IAM state: %w", err)
	}
	if snap.Format != snapshotFormat {
		return fmt.Errorf("the IAM state is in format %d; this stratus reads format %d", snap.Format, snapshotFormat)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resetLocked()
	s.aliases = slices.Clone(snap.Aliases)
	for _, ps := range snap.Policies {
		if !ps.AWSManaged && !kept(KindPolicy, ps.Name) {
			continue
		}
		p := &managedPolicy{
			arn: ps.ARN, name: ps.Name, path: ps.Path, id: ps.ID, description: ps.Description, created: ps.Created,
			updated: ps.Updated, awsManaged: ps.AWSManaged, defaultVersion: ps.DefaultVersion, nextVersion: ps.NextVersion,
			tags: restoreTags(ps.Tags),
		}
		for _, v := range ps.Versions {
			p.versions = append(p.versions, &policyVersion{v.ID, v.Document, v.Created})
		}
		s.policies[p.arn] = p
	}
	restoreHolder := func(hs holderSnapshot) holder {
		h := holder{inline: cloneInline(hs.Inline)}
		for _, arn := range hs.Attached {
			if p, ok := s.policies[arn]; ok {
				h.attached = append(h.attached, p)
			}
		}
		return h
	}
	boundary := func(arn string) string {
		if _, ok := s.policies[arn]; ok {
			return arn
		}
		return ""
	}
	for _, us := range snap.Users {
		if !kept(KindUser, us.Name) {
			continue
		}
		u := &user{name: us.Name, path: us.Path, id: us.ID, created: us.Created, tags: restoreTags(us.Tags),
			boundary: boundary(us.Boundary), policies: restoreHolder(us.Policies)}
		for _, ks := range us.AccessKeys {
			k := &accessKey{ks.ID, ks.Secret, ks.Status, ks.Created}
			u.accessKeys = append(u.accessKeys, k)
			s.keys[k.id] = u
		}
		s.users[key(u.name)] = u
	}
	for _, gs := range snap.Groups {
		if !kept(KindGroup, gs.Name) {
			continue
		}
		g := &group{name: gs.Name, path: gs.Path, id: gs.ID, created: gs.Created, policies: restoreHolder(gs.Policies)}
		for _, name := range gs.Members {
			if u, ok := s.users[key(name)]; ok {
				g.members = append(g.members, u)
			}
		}
		s.groups[key(g.name)] = g
	}
	for _, rs := range snap.Roles {
		if !kept(KindRole, rs.Name) {
			continue
		}
		s.roles[key(rs.Name)] = &role{
			name: rs.Name, path: rs.Path, id: rs.ID, description: rs.Description, created: rs.Created, trust: rs.Trust,
			maxSession: rs.MaxSession, tags: restoreTags(rs.Tags), boundary: boundary(rs.Boundary), policies: restoreHolder(rs.Policies),
		}
	}
	for _, ps := range snap.Profiles {
		if !kept(KindInstanceProfile, ps.Name) {
			continue
		}
		p := &instanceProfile{name: ps.Name, path: ps.Path, id: ps.ID, created: ps.Created, tags: restoreTags(ps.Tags)}
		for _, name := range ps.Roles {
			if r, ok := s.roles[key(name)]; ok {
				p.roles = append(p.roles, r)
			}
		}
		s.profiles[key(p.name)] = p
	}
	return nil
}
