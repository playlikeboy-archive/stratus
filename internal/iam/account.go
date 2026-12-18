package iam

import (
	"regexp"
	"slices"

	"github.com/stratus-emulator/stratus/internal/awsquery"
)

type summaryEntry struct {
	Key   string `xml:"key"`
	Value int    `xml:"value"`
}

type accountSummaryResult struct {
	SummaryMap struct {
		Entry []summaryEntry `xml:"entry"`
	} `xml:"SummaryMap"`
}

// getAccountSummary counts the account's entities, with IAM's default
// quotas next to them.
func (s *Service) getAccountSummary(*awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	customer, versions := 0, 0
	for _, p := range s.policies {
		if !p.awsManaged {
			customer++
			versions += len(p.versions)
		}
	}
	counts := map[string]int{
		"Users": len(s.users), "UsersQuota": 5000,
		"Groups": len(s.groups), "GroupsQuota": 300,
		"Roles": len(s.roles), "RolesQuota": 1000,
		"InstanceProfiles": len(s.profiles), "InstanceProfilesQuota": 1000,
		"Policies": customer, "PoliciesQuota": 1500,
		"PolicyVersionsInUse": versions, "PolicyVersionsInUseQuota": 10000,
		"AttachedPoliciesPerUserQuota": maxAttachedPolicies, "AttachedPoliciesPerGroupQuota": maxAttachedPolicies,
		"AttachedPoliciesPerRoleQuota": maxAttachedPolicies, "VersionsPerPolicyQuota": maxPolicyVersions,
		"PolicySizeQuota": maxManagedPolicySize, "UserPolicySizeQuota": maxUserInlineSize,
		"GroupPolicySizeQuota": maxGroupInlineSize, "RolePolicySizeQuota": maxRoleInlineSize,
		"AccessKeysPerUserQuota": maxAccessKeys, "GroupsPerUserQuota": 10,
		"AccountAccessKeysPresent": 0, "AccountMFAEnabled": 0, "MFADevices": 0, "MFADevicesInUse": 0,
		"ServerCertificates": 0, "ServerCertificatesQuota": 20, "Providers": 0,
		"GlobalEndpointTokenVersion": 1, "AccountSigningCertificatesPresent": 0,
		"SigningCertificatesPerUserQuota": 2, "AssumeRolePolicySizeQuota": 2048,
	}
	names := make([]string, 0, len(counts))
	for k := range counts {
		names = append(names, k)
	}
	slices.Sort(names)
	var out accountSummaryResult
	for _, k := range names {
		out.SummaryMap.Entry = append(out.SummaryMap.Entry, summaryEntry{k, counts[k]})
	}
	return out, nil
}

var validAlias = regexp.MustCompile(`^[a-z0-9]([a-z0-9]|-[a-z0-9])*$`)

type listAliasesResult struct {
	AccountAliases awsquery.List[string] `xml:"AccountAliases"`
	page
}

func (s *Service) listAccountAliases(*awsquery.Request) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return listAliasesResult{AccountAliases: awsquery.Members(slices.Clone(s.aliases))}, nil
}

func (s *Service) createAccountAlias(q *awsquery.Request) (any, error) {
	alias := q.String("AccountAlias")
	if alias == "" {
		return nil, errMissing("AccountAlias")
	}
	if len(alias) < 3 || len(alias) > 63 || !validAlias.MatchString(alias) {
		return nil, errValidation("1 validation error detected: Value '" + alias +
			"' at 'accountAlias' failed to satisfy constraint: Member must satisfy regular expression pattern: ^[a-z0-9]([a-z0-9]|-(?!-)){1,61}[a-z0-9]$")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if slices.Contains(s.aliases, alias) {
		return nil, errAlreadyExists("The account alias " + alias + " already exists.")
	}
	// An account has one alias: a new one replaces it.
	s.aliases = []string{alias}
	return nil, nil
}

func (s *Service) deleteAccountAlias(q *awsquery.Request) (any, error) {
	alias := q.String("AccountAlias")
	if alias == "" {
		return nil, errMissing("AccountAlias")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.Contains(s.aliases, alias) {
		return nil, errNoSuchEntity("The account alias " + alias + " cannot be found.")
	}
	s.aliases = nil
	return nil, nil
}
