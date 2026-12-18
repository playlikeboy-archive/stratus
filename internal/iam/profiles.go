package iam

import (
	"slices"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsquery"
)

func (s *Service) profileXML(p *instanceProfile, withTags bool) xmlInstanceProfile {
	roles := make([]xmlRole, len(p.roles))
	for i, r := range p.roles {
		roles[i] = s.roleXML(r, false)
	}
	x := xmlInstanceProfile{
		Path: p.path, InstanceProfileName: p.name, InstanceProfileID: p.id, Arn: s.arn("instance-profile", p.path, p.name),
		CreateDate: awsquery.Time(p.created), Roles: awsquery.Members(roles),
	}
	if withTags {
		x.Tags = tagsXML(p.tags)
	}
	return x
}

func (s *Service) profileParam(q *awsquery.Request) (*instanceProfile, error) {
	name := q.String("InstanceProfileName")
	if name == "" {
		return nil, errMissing("InstanceProfileName")
	}
	p, ok := s.profiles[key(name)]
	if !ok {
		return nil, errNoSuchEntity("Instance Profile " + name + " cannot be found.")
	}
	return p, nil
}

func (s *Service) profilesOfLocked(r *role) []*instanceProfile {
	var out []*instanceProfile
	for _, p := range s.profiles {
		if slices.Contains(p.roles, r) {
			out = append(out, p)
		}
	}
	return out
}

type profileResult struct {
	InstanceProfile xmlInstanceProfile `xml:"InstanceProfile"`
}

func (s *Service) createInstanceProfile(q *awsquery.Request) (any, error) {
	name, err := requireName(q, "InstanceProfileName", maxProfileName)
	if err != nil {
		return nil, err
	}
	path, err := pathParam(q, "Path")
	if err != nil {
		return nil, err
	}
	tags, err := tagsParam(q)
	if err != nil {
		return nil, err
	}
	if tags, err = mergeTags(nil, tags); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.profiles[key(name)]; ok {
		return nil, errAlreadyExists("Instance Profile " + name + " already exists.")
	}
	p := &instanceProfile{name: name, path: path, id: newID("AIPA"), created: s.clock.Now(), tags: tags}
	s.profiles[key(name)] = p
	return profileResult{s.profileXML(p, true)}, nil
}

func (s *Service) getInstanceProfile(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.profileParam(q)
	if err != nil {
		return nil, err
	}
	return profileResult{s.profileXML(p, true)}, nil
}

func (s *Service) deleteInstanceProfile(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.profileParam(q)
	if err != nil {
		return nil, err
	}
	if len(p.roles) > 0 {
		return nil, errDeleteConflict("Cannot delete entity, must remove roles from instance profile first.")
	}
	delete(s.profiles, key(p.name))
	return nil, nil
}

type listProfilesResult struct {
	InstanceProfiles awsquery.List[xmlInstanceProfile] `xml:"InstanceProfiles"`
	page
}

func (s *Service) profilesPage(q *awsquery.Request, profiles []*instanceProfile) (any, error) {
	items, pg, err := paginate(q, profiles, func(p *instanceProfile) string { return key(p.name) })
	if err != nil {
		return nil, err
	}
	out := make([]xmlInstanceProfile, len(items))
	for i, p := range items {
		out[i] = s.profileXML(p, false)
	}
	return listProfilesResult{awsquery.Members(out), pg}, nil
}

func (s *Service) listInstanceProfiles(q *awsquery.Request) (any, error) {
	prefix := q.String("PathPrefix")
	s.mu.Lock()
	defer s.mu.Unlock()
	var profiles []*instanceProfile
	for _, p := range s.profiles {
		if strings.HasPrefix(p.path, prefix) {
			profiles = append(profiles, p)
		}
	}
	return s.profilesPage(q, profiles)
}

func (s *Service) listInstanceProfilesForRole(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.roleParam(q)
	if err != nil {
		return nil, err
	}
	return s.profilesPage(q, s.profilesOfLocked(r))
}

func (s *Service) addRoleToInstanceProfile(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.profileParam(q)
	if err != nil {
		return nil, err
	}
	r, err := s.roleParam(q)
	if err != nil {
		return nil, err
	}
	if slices.Contains(p.roles, r) {
		return nil, errLimitExceeded("Cannot exceed quota for InstanceSessionsPerInstanceProfile: 1")
	}
	if len(p.roles) > 0 {
		return nil, errLimitExceeded("Cannot exceed quota for InstanceSessionsPerInstanceProfile: 1")
	}
	p.roles = append(p.roles, r)
	return nil, nil
}

func (s *Service) removeRoleFromInstanceProfile(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.profileParam(q)
	if err != nil {
		return nil, err
	}
	r, err := s.roleParam(q)
	if err != nil {
		return nil, err
	}
	i := slices.Index(p.roles, r)
	if i < 0 {
		return nil, errNoSuchEntity("The role with name " + r.name + " is not in instance profile " + p.name + ".")
	}
	p.roles = slices.Delete(p.roles, i, i+1)
	return nil, nil
}

func (s *Service) tagInstanceProfile(q *awsquery.Request) (any, error) {
	tags, err := tagsParam(q)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.profileParam(q)
	if err != nil {
		return nil, err
	}
	p.tags, err = mergeTags(p.tags, tags)
	return nil, err
}

func (s *Service) untagInstanceProfile(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.profileParam(q)
	if err != nil {
		return nil, err
	}
	p.tags = removeTags(p.tags, q.Strings("TagKeys"))
	return nil, nil
}

func (s *Service) listInstanceProfileTags(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.profileParam(q)
	if err != nil {
		return nil, err
	}
	return listTags(q, p.tags)
}
