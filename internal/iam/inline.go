package iam

import (
	"maps"
	"slices"
	"strconv"

	"github.com/stratus-emulator/stratus/internal/awsquery"
)

// A holderKind is how the operations on the policies of users, groups and
// roles, which differ only in the entity, find it.
type holderKind struct {
	param, kind string // the parameter naming the entity, and its name in messages
	maxInline   int    // the size of all its inline policies together
	find        func(s *Service, name string) (*holder, error)
}

var (
	userHolder = holderKind{"UserName", "user", maxUserInlineSize, func(s *Service, name string) (*holder, error) {
		u, err := s.userLocked(name)
		if err != nil {
			return nil, err
		}
		return &u.policies, nil
	}}
	groupHolder = holderKind{"GroupName", "group", maxGroupInlineSize, func(s *Service, name string) (*holder, error) {
		g, err := s.groupLocked(name)
		if err != nil {
			return nil, err
		}
		return &g.policies, nil
	}}
	roleHolder = holderKind{"RoleName", "role", maxRoleInlineSize, func(s *Service, name string) (*holder, error) {
		r, err := s.roleLocked(name)
		if err != nil {
			return nil, err
		}
		return &r.policies, nil
	}}
)

func (k holderKind) holderParam(s *Service, q *awsquery.Request) (*holder, string, error) {
	name := q.String(k.param)
	if name == "" {
		return nil, "", errMissing(k.param)
	}
	h, err := k.find(s, name)
	return h, name, err
}

func inlinePut(k holderKind) operation {
	return func(s *Service, q *awsquery.Request) (any, error) {
		policyName, err := requireName(q, "PolicyName", maxPolicyName)
		if err != nil {
			return nil, err
		}
		if !q.Has("PolicyDocument") {
			return nil, errMissing("PolicyDocument")
		}
		document := q.String("PolicyDocument")
		s.mu.Lock()
		defer s.mu.Unlock()
		h, _, err := k.holderParam(s, q)
		if err != nil {
			return nil, err
		}
		return nil, k.put(h, policyName, document)
	}
}

// put sets the inline policy name of h, checking the document and the size
// of all of h's inline policies together.
func (k holderKind) put(h *holder, name, document string) error {
	if _, err := checkPolicy(document); err != nil {
		return err
	}
	next := maps.Clone(h.inline)
	if next == nil {
		next = map[string]string{}
	}
	next[name] = document
	total := 0
	for _, d := range next {
		total += policySize(d)
	}
	if total > k.maxInline {
		return errLimitExceeded("Maximum policy size of " + strconv.Itoa(k.maxInline) + " bytes exceeded for " + k.kind + ".")
	}
	h.inline = next
	return nil
}

type getInlineResult struct {
	UserName       string `xml:"UserName,omitempty"`
	GroupName      string `xml:"GroupName,omitempty"`
	RoleName       string `xml:"RoleName,omitempty"`
	PolicyName     string `xml:"PolicyName"`
	PolicyDocument string `xml:"PolicyDocument"`
}

func inlineGet(k holderKind) operation {
	return func(s *Service, q *awsquery.Request) (any, error) {
		policyName := q.String("PolicyName")
		if policyName == "" {
			return nil, errMissing("PolicyName")
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		h, name, err := k.holderParam(s, q)
		if err != nil {
			return nil, err
		}
		document, ok := h.inline[policyName]
		if !ok {
			return nil, errNoSuchEntity("The " + k.kind + " policy with name " + policyName + " cannot be found.")
		}
		out := getInlineResult{PolicyName: policyName, PolicyDocument: encodeDocument(document)}
		switch k.param {
		case "UserName":
			out.UserName = name
		case "GroupName":
			out.GroupName = name
		default:
			out.RoleName = name
		}
		return out, nil
	}
}

func inlineDelete(k holderKind) operation {
	return func(s *Service, q *awsquery.Request) (any, error) {
		policyName := q.String("PolicyName")
		if policyName == "" {
			return nil, errMissing("PolicyName")
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		h, _, err := k.holderParam(s, q)
		if err != nil {
			return nil, err
		}
		if _, ok := h.inline[policyName]; !ok {
			return nil, errNoSuchEntity("The " + k.kind + " policy with name " + policyName + " cannot be found.")
		}
		delete(h.inline, policyName)
		return nil, nil
	}
}

type listInlineResult struct {
	PolicyNames awsquery.List[string] `xml:"PolicyNames"`
	page
}

func inlineList(k holderKind) operation {
	return func(s *Service, q *awsquery.Request) (any, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		h, _, err := k.holderParam(s, q)
		if err != nil {
			return nil, err
		}
		names := slices.Collect(maps.Keys(h.inline))
		items, p, err := paginate(q, names, func(n string) string { return n })
		if err != nil {
			return nil, err
		}
		return listInlineResult{awsquery.Members(items), p}, nil
	}
}

// Managed policies attached.

func attach(k holderKind) operation {
	return func(s *Service, q *awsquery.Request) (any, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		h, _, err := k.holderParam(s, q)
		if err != nil {
			return nil, err
		}
		p, err := s.policyParam(q)
		if err != nil {
			return nil, err
		}
		return nil, attachLocked(h, p)
	}
}

func attachLocked(h *holder, p *managedPolicy) error {
	if slices.Contains(h.attached, p) {
		return nil
	}
	if len(h.attached) >= maxAttachedPolicies {
		return errLimitExceeded("Cannot exceed quota for PoliciesPerEntity: " + strconv.Itoa(maxAttachedPolicies))
	}
	h.attached = append(h.attached, p)
	return nil
}

func detach(k holderKind) operation {
	return func(s *Service, q *awsquery.Request) (any, error) {
		arn := q.String("PolicyArn")
		if arn == "" {
			return nil, errMissing("PolicyArn")
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		h, _, err := k.holderParam(s, q)
		if err != nil {
			return nil, err
		}
		i := slices.IndexFunc(h.attached, func(p *managedPolicy) bool { return p.arn == arn })
		if i < 0 {
			return nil, errNoSuchEntity("Policy " + arn + " was not found.")
		}
		h.attached = slices.Delete(h.attached, i, i+1)
		return nil, nil
	}
}

type listAttachedResult struct {
	AttachedPolicies awsquery.List[xmlAttachedPolicy] `xml:"AttachedPolicies"`
	page
}

func listAttached(k holderKind) operation {
	return func(s *Service, q *awsquery.Request) (any, error) {
		prefix := q.String("PathPrefix")
		s.mu.Lock()
		defer s.mu.Unlock()
		h, _, err := k.holderParam(s, q)
		if err != nil {
			return nil, err
		}
		var policies []*managedPolicy
		for _, p := range h.attached {
			if len(p.path) >= len(prefix) && p.path[:len(prefix)] == prefix {
				policies = append(policies, p)
			}
		}
		items, pg, err := paginate(q, policies, func(p *managedPolicy) string { return p.arn })
		if err != nil {
			return nil, err
		}
		out := make([]xmlAttachedPolicy, len(items))
		for i, p := range items {
			out[i] = xmlAttachedPolicy{PolicyName: p.name, PolicyArn: p.arn}
		}
		return listAttachedResult{awsquery.Members(out), pg}, nil
	}
}
