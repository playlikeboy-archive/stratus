package iam

import (
	"maps"
	"slices"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsquery"
)

func (s *Service) userARN(u *user) string { return s.arn("user", u.path, u.name) }

func (s *Service) userXML(u *user, withTags bool) xmlUser {
	x := xmlUser{
		Path: u.path, UserName: u.name, UserID: u.id, Arn: s.userARN(u),
		CreateDate: awsquery.Time(u.created), PermissionsBoundary: boundaryXML(u.boundary),
	}
	if withTags {
		x.Tags = tagsXML(u.tags)
	}
	return x
}

func (s *Service) userLocked(name string) (*user, error) {
	u, ok := s.users[key(name)]
	if !ok {
		return nil, errNoSuchEntity("The user with name " + name + " cannot be found.")
	}
	return u, nil
}

// userParam finds the user the parameter UserName names.
func (s *Service) userParam(q *awsquery.Request) (*user, error) {
	name := q.String("UserName")
	if name == "" {
		return nil, errMissing("UserName")
	}
	return s.userLocked(name)
}

// callerUserLocked is the IAM user whose access key signed the request, for
// the operations whose UserName defaults to the caller's.
func (s *Service) callerUserLocked(q *awsquery.Request) (*user, bool) {
	u, ok := s.keys[q.AccessKey()]
	return u, ok
}

type userResult struct {
	User xmlUser `xml:"User"`
}

func (s *Service) createUser(q *awsquery.Request) (any, error) {
	name, err := requireName(q, "UserName", maxUserName)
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
	tags, err = mergeTags(nil, tags)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := s.createUserLocked(name, path, tags)
	if err != nil {
		return nil, err
	}
	if b := q.String("PermissionsBoundary"); b != "" {
		if _, err := s.policyLocked(b, true); err != nil {
			delete(s.users, key(name))
			return nil, err
		}
		u.boundary = b
	}
	return userResult{s.userXML(u, true)}, nil
}

func (s *Service) createUserLocked(name, path string, tags []tag) (*user, error) {
	if _, ok := s.users[key(name)]; ok {
		return nil, errAlreadyExists("User with name " + name + " already exists.")
	}
	u := &user{name: name, path: path, id: newID("AIDA"), created: s.clock.Now(), tags: tags,
		policies: holder{inline: map[string]string{}}}
	s.users[key(name)] = u
	return u, nil
}

func (s *Service) getUser(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if q.String("UserName") == "" {
		if u, ok := s.callerUserLocked(q); ok {
			return userResult{s.userXML(u, true)}, nil
		}
		// The account's root user, which every unknown key stands for.
		return userResult{xmlUser{
			Path: "/", UserID: s.identity.Account, Arn: "arn:aws:iam::" + s.identity.Account + ":root",
			CreateDate: awsquery.Time(s.started),
		}}, nil
	}
	u, err := s.userParam(q)
	if err != nil {
		return nil, err
	}
	return userResult{s.userXML(u, true)}, nil
}

func (s *Service) updateUser(q *awsquery.Request) (any, error) {
	newName := q.String("NewUserName")
	if newName != "" {
		if err := checkName("NewUserName", newName, maxUserName); err != nil {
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
	u, err := s.userParam(q)
	if err != nil {
		return nil, err
	}
	if newName != "" && key(newName) != key(u.name) {
		if _, ok := s.users[key(newName)]; ok {
			return nil, errAlreadyExists("User with name " + newName + " already exists.")
		}
		delete(s.users, key(u.name))
		s.users[key(newName)] = u
	}
	if newName != "" {
		u.name = newName
	}
	if newPath != "" {
		u.path = newPath
	}
	return nil, nil
}

func (s *Service) deleteUser(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := s.userParam(q)
	if err != nil {
		return nil, err
	}
	switch {
	case len(u.accessKeys) > 0:
		return nil, errDeleteConflict("Cannot delete entity, must delete access keys first.")
	case len(u.policies.inline) > 0:
		return nil, errDeleteConflict("Cannot delete entity, must delete policies first.")
	case len(u.policies.attached) > 0:
		return nil, errDeleteConflict("Cannot delete entity, must detach all policies first.")
	case len(s.groupsOfLocked(u)) > 0:
		return nil, errDeleteConflict("Cannot delete entity, must remove user from all groups first.")
	}
	delete(s.users, key(u.name))
	return nil, nil
}

func (s *Service) groupsOfLocked(u *user) []*group {
	var out []*group
	for _, g := range s.groups {
		if slices.Contains(g.members, u) {
			out = append(out, g)
		}
	}
	return out
}

type listUsersResult struct {
	Users awsquery.List[xmlUser] `xml:"Users"`
	page
}

func (s *Service) listUsers(q *awsquery.Request) (any, error) {
	prefix := q.String("PathPrefix")
	s.mu.Lock()
	defer s.mu.Unlock()
	var users []*user
	for _, u := range s.users {
		if strings.HasPrefix(u.path, prefix) {
			users = append(users, u)
		}
	}
	items, p, err := paginate(q, users, func(u *user) string { return key(u.name) })
	if err != nil {
		return nil, err
	}
	out := make([]xmlUser, len(items))
	for i, u := range items {
		out[i] = s.userXML(u, false)
	}
	return listUsersResult{awsquery.Members(out), p}, nil
}

func (s *Service) tagUser(q *awsquery.Request) (any, error) {
	tags, err := tagsParam(q)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := s.userParam(q)
	if err != nil {
		return nil, err
	}
	u.tags, err = mergeTags(u.tags, tags)
	return nil, err
}

func (s *Service) untagUser(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := s.userParam(q)
	if err != nil {
		return nil, err
	}
	u.tags = removeTags(u.tags, q.Strings("TagKeys"))
	return nil, nil
}

type listTagsResult struct {
	Tags awsquery.List[xmlTag] `xml:"Tags"`
	page
}

func listTags(q *awsquery.Request, tags []tag) (any, error) {
	items, p, err := paginate(q, append([]tag(nil), tags...), func(t tag) string { return t.Key })
	if err != nil {
		return nil, err
	}
	return listTagsResult{allTagsXML(items), p}, nil
}

func (s *Service) listUserTags(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := s.userParam(q)
	if err != nil {
		return nil, err
	}
	return listTags(q, u.tags)
}

func (s *Service) putUserPermissionsBoundary(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := s.userParam(q)
	if err != nil {
		return nil, err
	}
	arn, err := s.boundaryParamLocked(q)
	if err != nil {
		return nil, err
	}
	u.boundary = arn
	return nil, nil
}

func (s *Service) deleteUserPermissionsBoundary(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := s.userParam(q)
	if err != nil {
		return nil, err
	}
	u.boundary = ""
	return nil, nil
}

func (s *Service) boundaryParamLocked(q *awsquery.Request) (string, error) {
	arn := q.String("PermissionsBoundary")
	if arn == "" {
		return "", errMissing("PermissionsBoundary")
	}
	if _, err := s.policyLocked(arn, true); err != nil {
		return "", err
	}
	return arn, nil
}

// Access keys.

type createAccessKeyResult struct {
	AccessKey xmlAccessKey `xml:"AccessKey"`
}

// keyOwnerLocked is the user UserName names or, without it, the caller.
func (s *Service) keyOwnerLocked(q *awsquery.Request) (*user, error) {
	if q.String("UserName") != "" {
		return s.userParam(q)
	}
	if u, ok := s.callerUserLocked(q); ok {
		return u, nil
	}
	return nil, errValidation("stratus does not emulate the access keys of the root user: give a UserName.")
}

func (s *Service) createAccessKey(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := s.keyOwnerLocked(q)
	if err != nil {
		return nil, err
	}
	k, err := s.addAccessKeyLocked(u)
	if err != nil {
		return nil, err
	}
	return createAccessKeyResult{xmlAccessKey{
		UserName: u.name, AccessKeyID: k.id, Status: k.status, SecretAccessKey: k.secret, CreateDate: awsquery.Time(k.created),
	}}, nil
}

func (s *Service) addAccessKeyLocked(u *user) (*accessKey, error) {
	if len(u.accessKeys) >= maxAccessKeys {
		return nil, errLimitExceeded("Cannot exceed quota for AccessKeysPerUser: 2")
	}
	k := &accessKey{id: NewAccessKeyID("AKIA"), secret: NewSecret(), status: "Active", created: s.clock.Now()}
	u.accessKeys = append(u.accessKeys, k)
	s.keys[k.id] = u
	return k, nil
}

type listAccessKeysResult struct {
	AccessKeyMetadata awsquery.List[xmlAccessKey] `xml:"AccessKeyMetadata"`
	page
}

func (s *Service) listAccessKeys(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := s.keyOwnerLocked(q)
	if err != nil {
		return nil, err
	}
	items, p, err := paginate(q, append([]*accessKey(nil), u.accessKeys...), func(k *accessKey) string { return k.id })
	if err != nil {
		return nil, err
	}
	out := make([]xmlAccessKey, len(items))
	for i, k := range items {
		out[i] = xmlAccessKey{UserName: u.name, AccessKeyID: k.id, Status: k.status, CreateDate: awsquery.Time(k.created)}
	}
	return listAccessKeysResult{awsquery.Members(out), p}, nil
}

func (s *Service) accessKeyParamLocked(q *awsquery.Request) (*user, int, error) {
	id := q.String("AccessKeyId")
	if id == "" {
		return nil, 0, errMissing("AccessKeyId")
	}
	u, err := s.keyOwnerLocked(q)
	if err != nil {
		return nil, 0, err
	}
	for i, k := range u.accessKeys {
		if k.id == id {
			return u, i, nil
		}
	}
	return nil, 0, errNoSuchEntity("The Access Key with id " + id + " cannot be found.")
}

func (s *Service) updateAccessKey(q *awsquery.Request) (any, error) {
	status := q.String("Status")
	if status != "Active" && status != "Inactive" {
		return nil, errValidation("1 validation error detected: Value '" + status +
			"' at 'status' failed to satisfy constraint: Member must satisfy enum value set: [Active, Inactive]")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	u, i, err := s.accessKeyParamLocked(q)
	if err != nil {
		return nil, err
	}
	u.accessKeys[i].status = status
	return nil, nil
}

func (s *Service) deleteAccessKey(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, i, err := s.accessKeyParamLocked(q)
	if err != nil {
		return nil, err
	}
	delete(s.keys, u.accessKeys[i].id)
	u.accessKeys = slices.Delete(u.accessKeys, i, i+1)
	return nil, nil
}

type accessKeyLastUsed struct {
	Region      string `xml:"Region"`
	ServiceName string `xml:"ServiceName"`
}

type getAccessKeyLastUsedResult struct {
	UserName          string            `xml:"UserName"`
	AccessKeyLastUsed accessKeyLastUsed `xml:"AccessKeyLastUsed"`
}

func (s *Service) getAccessKeyLastUsed(q *awsquery.Request) (any, error) {
	id := q.String("AccessKeyId")
	if id == "" {
		return nil, errMissing("AccessKeyId")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.keys[id]
	if !ok {
		return nil, errNoSuchEntity("The Access Key with id " + id + " cannot be found.")
	}
	// Use is not tracked: AWS answers N/A for a key never used.
	return getAccessKeyLastUsedResult{UserName: u.name, AccessKeyLastUsed: accessKeyLastUsed{Region: "N/A", ServiceName: "N/A"}}, nil
}

// cloneInline copies an inline policy map.
func cloneInline(m map[string]string) map[string]string {
	out := maps.Clone(m)
	if out == nil {
		out = map[string]string{}
	}
	return out
}
