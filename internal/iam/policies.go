package iam

import (
	"crypto/sha256"
	"slices"
	"strconv"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsquery"
)

// awsPolicyPrefix starts the ARN of every policy AWS manages.
const awsPolicyPrefix = "arn:aws:iam::aws:policy/"

// awsPolicyDocument stands for the document of an AWS managed policy, which
// stratus does not know.
const awsPolicyDocument = `{"Version":"2012-10-17","Statement":[]}`

func (s *Service) policyXML(p *managedPolicy, withTags bool) xmlPolicy {
	x := xmlPolicy{
		PolicyName: p.name, PolicyID: p.id, Arn: p.arn, Path: p.path, DefaultVersionID: p.defaultVersion,
		AttachmentCount: s.attachmentCountLocked(p), PermissionsBoundaryUsageCount: s.boundaryCountLocked(p),
		IsAttachable: true, Description: p.description,
		CreateDate: awsquery.Time(p.created), UpdateDate: awsquery.Time(p.updated),
	}
	if withTags {
		x.Tags = tagsXML(p.tags)
	}
	return x
}

func (s *Service) attachmentCountLocked(p *managedPolicy) int {
	n := 0
	for _, u := range s.users {
		if slices.Contains(u.policies.attached, p) {
			n++
		}
	}
	for _, g := range s.groups {
		if slices.Contains(g.policies.attached, p) {
			n++
		}
	}
	for _, r := range s.roles {
		if slices.Contains(r.policies.attached, p) {
			n++
		}
	}
	return n
}

func (s *Service) boundaryCountLocked(p *managedPolicy) int {
	n := 0
	for _, u := range s.users {
		if u.boundary == p.arn {
			n++
		}
	}
	for _, r := range s.roles {
		if r.boundary == p.arn {
			n++
		}
	}
	return n
}

// policyLocked finds the managed policy arn names. An AWS managed policy is
// known by its ARN alone: with known, it is added on first use, with a
// placeholder document, so that it can be attached.
func (s *Service) policyLocked(arn string, known bool) (*managedPolicy, error) {
	if p, ok := s.policies[arn]; ok {
		return p, nil
	}
	if known && strings.HasPrefix(arn, awsPolicyPrefix) && len(arn) > len(awsPolicyPrefix) {
		rest := strings.TrimPrefix(arn, awsPolicyPrefix)
		path, name := "/", rest
		if i := strings.LastIndex(rest, "/"); i >= 0 {
			path, name = "/"+rest[:i+1], rest[i+1:]
		}
		if validName.MatchString(name) && validPath.MatchString(path) {
			sum := sha256.Sum256([]byte(arn))
			id := make([]byte, 17)
			for i := range id {
				id[i] = idAlphabet[int(sum[i])%len(idAlphabet)]
			}
			p := &managedPolicy{
				arn: arn, name: name, path: path, id: "ANPA" + string(id), awsManaged: true,
				created: s.started, updated: s.started, defaultVersion: "v1", nextVersion: 2,
				versions: []*policyVersion{{id: "v1", document: awsPolicyDocument, created: s.started}},
			}
			s.policies[arn] = p
			return p, nil
		}
	}
	return nil, errNoSuchEntity("Policy " + arn + " does not exist or is not attachable.")
}

func (s *Service) policyParam(q *awsquery.Request) (*managedPolicy, error) {
	arn := q.String("PolicyArn")
	if arn == "" {
		return nil, errMissing("PolicyArn")
	}
	return s.policyLocked(arn, true)
}

// customerPolicyParam is policyParam for the operations that change a
// policy, which AWS's own policies refuse.
func (s *Service) customerPolicyParam(q *awsquery.Request) (*managedPolicy, error) {
	p, err := s.policyParam(q)
	if err != nil {
		return nil, err
	}
	if p.awsManaged {
		return nil, errAWSManaged(p.arn)
	}
	return p, nil
}

type policyResult struct {
	Policy xmlPolicy `xml:"Policy"`
}

// PolicySpec is a customer managed policy to create.
type PolicySpec struct {
	Name, Path, Description, Document string
	Tags                              map[string]string
}

func (s *Service) createPolicy(q *awsquery.Request) (any, error) {
	spec := PolicySpec{Name: q.String("PolicyName"), Description: q.String("Description"), Document: q.String("PolicyDocument")}
	if spec.Name == "" {
		return nil, errMissing("PolicyName")
	}
	if !q.Has("PolicyDocument") {
		return nil, errMissing("PolicyDocument")
	}
	var err error
	if spec.Path, err = pathParam(q, "Path"); err != nil {
		return nil, err
	}
	tags, err := tagsParam(q)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.createPolicyLocked(spec, tags)
	if err != nil {
		return nil, err
	}
	return policyResult{s.policyXML(p, true)}, nil
}

func (s *Service) createPolicyLocked(spec PolicySpec, tags []tag) (*managedPolicy, error) {
	if err := checkName("PolicyName", spec.Name, maxPolicyName); err != nil {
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
	if err := checkManagedDocument(spec.Document); err != nil {
		return nil, err
	}
	tags, err := mergeTags(nil, tags)
	if err != nil {
		return nil, err
	}
	for _, p := range s.policies {
		if !p.awsManaged && key(p.name) == key(spec.Name) {
			return nil, errAlreadyExists("A policy called " + spec.Name + " already exists. Duplicate names are not allowed.")
		}
	}
	now := s.clock.Now()
	p := &managedPolicy{
		arn: s.arn("policy", spec.Path, spec.Name), name: spec.Name, path: spec.Path, id: newID("ANPA"),
		description: spec.Description, created: now, updated: now, defaultVersion: "v1", nextVersion: 2,
		versions: []*policyVersion{{id: "v1", document: spec.Document, created: now}}, tags: tags,
	}
	s.policies[p.arn] = p
	return p, nil
}

func checkManagedDocument(document string) error {
	size, err := checkPolicy(document)
	if err != nil {
		return err
	}
	if size > maxManagedPolicySize {
		return errLimitExceeded("Cannot exceed quota for PolicySize: " + strconv.Itoa(maxManagedPolicySize))
	}
	return nil
}

func (s *Service) getPolicy(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.policyParam(q)
	if err != nil {
		return nil, err
	}
	return policyResult{s.policyXML(p, true)}, nil
}

func (s *Service) deletePolicy(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.customerPolicyParam(q)
	if err != nil {
		return nil, err
	}
	switch {
	case s.attachmentCountLocked(p) > 0:
		return nil, errDeleteConflict("Cannot delete a policy attached to entities.")
	case s.boundaryCountLocked(p) > 0:
		return nil, errDeleteConflict("Cannot delete a policy used as a permissions boundary.")
	case len(p.versions) > 1:
		return nil, errDeleteConflict("This policy has more than one version. Before you delete a policy, you must delete the policy's versions. The default version is deleted with the policy.")
	}
	delete(s.policies, p.arn)
	return nil, nil
}

type listPoliciesResult struct {
	Policies awsquery.List[xmlPolicy] `xml:"Policies"`
	page
}

func (s *Service) listPolicies(q *awsquery.Request) (any, error) {
	scope := q.String("Scope")
	switch scope {
	case "", "All", "AWS", "Local":
	default:
		return nil, errValidation("1 validation error detected: Value '" + scope +
			"' at 'scope' failed to satisfy constraint: Member must satisfy enum value set: [All, AWS, Local]")
	}
	prefix := q.String("PathPrefix")
	onlyAttached := q.Bool("OnlyAttached")
	s.mu.Lock()
	defer s.mu.Unlock()
	var policies []*managedPolicy
	for _, p := range s.policies {
		switch {
		case scope == "AWS" && !p.awsManaged, scope == "Local" && p.awsManaged:
		case !strings.HasPrefix(p.path, prefix):
		case onlyAttached && s.attachmentCountLocked(p) == 0:
		default:
			policies = append(policies, p)
		}
	}
	items, pg, err := paginate(q, policies, func(p *managedPolicy) string { return p.arn })
	if err != nil {
		return nil, err
	}
	out := make([]xmlPolicy, len(items))
	for i, p := range items {
		out[i] = s.policyXML(p, false)
	}
	return listPoliciesResult{awsquery.Members(out), pg}, nil
}

// Versions.

type policyVersionResult struct {
	PolicyVersion xmlPolicyVersion `xml:"PolicyVersion"`
}

func versionXML(p *managedPolicy, v *policyVersion, withDocument bool) xmlPolicyVersion {
	x := xmlPolicyVersion{VersionID: v.id, IsDefaultVersion: v.id == p.defaultVersion, CreateDate: awsquery.Time(v.created)}
	if withDocument {
		x.Document = encodeDocument(v.document)
	}
	return x
}

func (s *Service) createPolicyVersion(q *awsquery.Request) (any, error) {
	if !q.Has("PolicyDocument") {
		return nil, errMissing("PolicyDocument")
	}
	document := q.String("PolicyDocument")
	if err := checkManagedDocument(document); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.customerPolicyParam(q)
	if err != nil {
		return nil, err
	}
	v, err := s.addVersionLocked(p, document, q.Bool("SetAsDefault"))
	if err != nil {
		return nil, err
	}
	return policyVersionResult{versionXML(p, v, false)}, nil
}

func (s *Service) addVersionLocked(p *managedPolicy, document string, asDefault bool) (*policyVersion, error) {
	if len(p.versions) >= maxPolicyVersions {
		return nil, errLimitExceeded("A managed policy can have up to 5 versions. Before you create a new version, you must delete an existing version.")
	}
	now := s.clock.Now()
	v := &policyVersion{id: "v" + strconv.Itoa(p.nextVersion), document: document, created: now}
	p.nextVersion++
	p.versions = append(p.versions, v)
	if asDefault {
		p.defaultVersion = v.id
	}
	p.updated = now
	return v, nil
}

func versionParam(q *awsquery.Request, p *managedPolicy) (int, error) {
	id := q.String("VersionId")
	if id == "" {
		return 0, errMissing("VersionId")
	}
	for i, v := range p.versions {
		if v.id == id {
			return i, nil
		}
	}
	return 0, errNoSuchEntity("Policy " + p.arn + " version " + id + " does not exist or is not attachable.")
}

func (s *Service) getPolicyVersion(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.policyParam(q)
	if err != nil {
		return nil, err
	}
	i, err := versionParam(q, p)
	if err != nil {
		return nil, err
	}
	return policyVersionResult{versionXML(p, p.versions[i], true)}, nil
}

type listPolicyVersionsResult struct {
	Versions awsquery.List[xmlPolicyVersion] `xml:"Versions"`
	page
}

func (s *Service) listPolicyVersions(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.policyParam(q)
	if err != nil {
		return nil, err
	}
	// Newest first, as IAM lists them.
	versions := slices.Clone(p.versions)
	items, pg, err := paginate(q, versions, func(v *policyVersion) string { return versionSortKey(v.id) })
	if err != nil {
		return nil, err
	}
	out := make([]xmlPolicyVersion, len(items))
	for i, v := range items {
		out[i] = versionXML(p, v, false)
	}
	return listPolicyVersionsResult{awsquery.Members(out), pg}, nil
}

// versionSortKey orders version ids newest first: v10 before v9.
func versionSortKey(id string) string {
	n, _ := strconv.Atoi(strings.TrimPrefix(id, "v"))
	return strconv.Itoa(999999999 - n)
}

func (s *Service) deletePolicyVersion(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.customerPolicyParam(q)
	if err != nil {
		return nil, err
	}
	i, err := versionParam(q, p)
	if err != nil {
		return nil, err
	}
	if p.versions[i].id == p.defaultVersion {
		return nil, errDeleteConflict("Cannot delete the default version of a policy.")
	}
	p.versions = slices.Delete(p.versions, i, i+1)
	return nil, nil
}

func (s *Service) setDefaultPolicyVersion(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.customerPolicyParam(q)
	if err != nil {
		return nil, err
	}
	i, err := versionParam(q, p)
	if err != nil {
		return nil, err
	}
	p.defaultVersion = p.versions[i].id
	p.updated = s.clock.Now()
	return nil, nil
}

func (s *Service) tagPolicy(q *awsquery.Request) (any, error) {
	tags, err := tagsParam(q)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.customerPolicyParam(q)
	if err != nil {
		return nil, err
	}
	p.tags, err = mergeTags(p.tags, tags)
	return nil, err
}

func (s *Service) untagPolicy(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.customerPolicyParam(q)
	if err != nil {
		return nil, err
	}
	p.tags = removeTags(p.tags, q.Strings("TagKeys"))
	return nil, nil
}

func (s *Service) listPolicyTags(q *awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.policyParam(q)
	if err != nil {
		return nil, err
	}
	return listTags(q, p.tags)
}

type policyGroup struct {
	GroupName string `xml:"GroupName"`
	GroupID   string `xml:"GroupId"`
}

type policyUser struct {
	UserName string `xml:"UserName"`
	UserID   string `xml:"UserId"`
}

type policyRole struct {
	RoleName string `xml:"RoleName"`
	RoleID   string `xml:"RoleId"`
}

type listEntitiesResult struct {
	PolicyGroups awsquery.List[policyGroup] `xml:"PolicyGroups"`
	PolicyUsers  awsquery.List[policyUser]  `xml:"PolicyUsers"`
	PolicyRoles  awsquery.List[policyRole]  `xml:"PolicyRoles"`
	page
}

// listEntitiesForPolicy lists the users, groups and roles a policy is
// attached to (or, with EntityFilter PermissionsBoundary, bounds). One page
// spans the three lists, which are paginated as one.
func (s *Service) listEntitiesForPolicy(q *awsquery.Request) (any, error) {
	filter := q.String("EntityFilter")
	switch filter {
	case "", "User", "Role", "Group", "LocalManagedPolicy", "AWSManagedPolicy", "PermissionsBoundary":
	default:
		return nil, errValidation("1 validation error detected: Value '" + filter +
			"' at 'entityFilter' failed to satisfy constraint: Member must satisfy enum value set: [User, Role, Group, LocalManagedPolicy, AWSManagedPolicy, PermissionsBoundary]")
	}
	prefix := q.String("PathPrefix")
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.policyParam(q)
	if err != nil {
		return nil, err
	}
	if (filter == "LocalManagedPolicy" && p.awsManaged) || (filter == "AWSManagedPolicy" && !p.awsManaged) {
		return listEntitiesResult{}, nil
	}
	boundary := filter == "PermissionsBoundary"
	type entity struct {
		sortKey string
		item    any
	}
	var entities []entity
	if filter == "" || filter == "Group" || filter == "LocalManagedPolicy" || filter == "AWSManagedPolicy" {
		for _, g := range s.groups {
			if slices.Contains(g.policies.attached, p) && strings.HasPrefix(g.path, prefix) {
				entities = append(entities, entity{"g/" + key(g.name), policyGroup{g.name, g.id}})
			}
		}
	}
	if filter != "Group" && filter != "Role" {
		for _, u := range s.users {
			if ((!boundary && slices.Contains(u.policies.attached, p)) || (boundary && u.boundary == p.arn)) && strings.HasPrefix(u.path, prefix) {
				entities = append(entities, entity{"u/" + key(u.name), policyUser{u.name, u.id}})
			}
		}
	}
	if filter != "Group" && filter != "User" {
		for _, r := range s.roles {
			if ((!boundary && slices.Contains(r.policies.attached, p)) || (boundary && r.boundary == p.arn)) && strings.HasPrefix(r.path, prefix) {
				entities = append(entities, entity{"r/" + key(r.name), policyRole{r.name, r.id}})
			}
		}
	}
	items, pg, err := paginate(q, entities, func(e entity) string { return e.sortKey })
	if err != nil {
		return nil, err
	}
	out := listEntitiesResult{page: pg}
	for _, e := range items {
		switch v := e.item.(type) {
		case policyGroup:
			out.PolicyGroups.Member = append(out.PolicyGroups.Member, v)
		case policyUser:
			out.PolicyUsers.Member = append(out.PolicyUsers.Member, v)
		case policyRole:
			out.PolicyRoles.Member = append(out.PolicyRoles.Member, v)
		}
	}
	return out, nil
}
