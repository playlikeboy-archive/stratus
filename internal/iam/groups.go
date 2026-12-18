package iam

import (
	"slices"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsquery"
)

func (s *Service) groupXML(g *group) xmlGroup {
	return xmlGroup{Path: g.path, GroupName: g.name, GroupID: g.id, Arn: s.arn("group", g.path, g.name),
		CreateDate: awsquery.Time(g.created)}
}

func (s *Service) groupLocked(name string) (*group, error) {
	g, ok := s.groups[key(name)]
	if !ok {
		return nil, errNoSuchEntity("The group with name " + name + " cannot be found.")
	}
	return g, nil
}

func (s *Service) groupParam(q *awsquery.Request) (*group, error) {
	name := q.String("GroupName")
	if name == "" {
		return nil, errMissing("GroupName")
	}
	return s.groupLocked(name)
}

type groupResult struct {
	Group xmlGroup `xml:"Group"`
}

func (s *Service) createGroup(q *awsquery.Request) (any, error) {
	name, err := requireName(q, "GroupName", maxGroupName)
	if err != nil {
		return nil, err
	}
	path, err := pathParam(q, "Path")
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.createGroupLocked(name, path)
	if err != nil {
		return nil, err
	}
	return groupResult{s.groupXML(g)}, nil
}

func (s *Service) createGroupLocked(name, path string) (*group, error) {
	if _, ok := s.groups[key(name)]; ok {
		return nil, errAlreadyExists("Group with name " + name + " already exists.")
	}
	g := &group{name: name, path: path, id: newID("AGPA"), created: s.clock.Now(), policies: holder{inline: map[string]string{}}}
	s.groups[key(name)] = g
	return g, nil
}

type getGroupResult struct {
	Group xmlGroup               `xml:"Group"`
	Users awsquery.List[xmlUser] `xml:"Users"`
	page
}

func (s *Service) getGroup(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.groupParam(q)
	if err != nil {
		return nil, err
	}
	items, p, err := paginate(q, append([]*user(nil), g.members...), func(u *user) string { return key(u.name) })
	if err != nil {
		return nil, err
	}
	users := make([]xmlUser, len(items))
	for i, u := range items {
		users[i] = s.userXML(u, false)
	}
	return getGroupResult{s.groupXML(g), awsquery.Members(users), p}, nil
}

func (s *Service) updateGroup(q *awsquery.Request) (any, error) {
	newName := q.String("NewGroupName")
	if newName != "" {
		if err := checkName("NewGroupName", newName, maxGroupName); err != nil {
			return nil, err
		}
	}
	newPath := q.String("NewPath")
	if newPath != "" {
		if err := checkPath("NewPath", newPath); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.groupParam(q)
	if err != nil {
		return nil, err
	}
	if newName != "" && key(newName) != key(g.name) {
		if _, ok := s.groups[key(newName)]; ok {
			return nil, errAlreadyExists("Group with name " + newName + " already exists.")
		}
		delete(s.groups, key(g.name))
		s.groups[key(newName)] = g
	}
	if newName != "" {
		g.name = newName
	}
	if newPath != "" {
		g.path = newPath
	}
	return nil, nil
}

func (s *Service) deleteGroup(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.groupParam(q)
	if err != nil {
		return nil, err
	}
	switch {
	case len(g.members) > 0:
		return nil, errDeleteConflict("Cannot delete entity, must remove users from group first.")
	case len(g.policies.inline) > 0:
		return nil, errDeleteConflict("Cannot delete entity, must delete policies first.")
	case len(g.policies.attached) > 0:
		return nil, errDeleteConflict("Cannot delete entity, must detach all policies first.")
	}
	delete(s.groups, key(g.name))
	return nil, nil
}

type listGroupsResult struct {
	Groups awsquery.List[xmlGroup] `xml:"Groups"`
	page
}

func (s *Service) groupsPage(q *awsquery.Request, groups []*group) (any, error) {
	items, p, err := paginate(q, groups, func(g *group) string { return key(g.name) })
	if err != nil {
		return nil, err
	}
	out := make([]xmlGroup, len(items))
	for i, g := range items {
		out[i] = s.groupXML(g)
	}
	return listGroupsResult{awsquery.Members(out), p}, nil
}

func (s *Service) listGroups(q *awsquery.Request) (any, error) {
	prefix := q.String("PathPrefix")
	s.mu.Lock()
	defer s.mu.Unlock()
	var groups []*group
	for _, g := range s.groups {
		if strings.HasPrefix(g.path, prefix) {
			groups = append(groups, g)
		}
	}
	return s.groupsPage(q, groups)
}

func (s *Service) listGroupsForUser(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := s.userParam(q)
	if err != nil {
		return nil, err
	}
	return s.groupsPage(q, s.groupsOfLocked(u))
}

func (s *Service) addUserToGroup(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.groupParam(q)
	if err != nil {
		return nil, err
	}
	u, err := s.userParam(q)
	if err != nil {
		return nil, err
	}
	if !slices.Contains(g.members, u) {
		g.members = append(g.members, u)
	}
	return nil, nil
}

func (s *Service) removeUserFromGroup(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.groupParam(q)
	if err != nil {
		return nil, err
	}
	u, err := s.userParam(q)
	if err != nil {
		return nil, err
	}
	i := slices.Index(g.members, u)
	if i < 0 {
		return nil, errNoSuchEntity("User " + u.name + " is not in group " + g.name + ".")
	}
	g.members = slices.Delete(g.members, i, i+1)
	return nil, nil
}
