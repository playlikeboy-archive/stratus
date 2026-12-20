package server

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/iam"
)

// IAM in the panel: roles, users, groups and customer managed policies, with
// their documents. It is mostly for reading; what it changes (create,
// delete, attach and detach a managed policy) goes through the IAM API.

// defaultTrust is the trust policy the create form starts from.
const defaultTrust = `{
  "Version": "2012-10-17",
  "Statement": [{"Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"}, "Action": "sts:AssumeRole"}]
}`

// defaultPolicy is the document the create form starts from.
const defaultPolicy = `{
  "Version": "2012-10-17",
  "Statement": [{"Effect": "Allow", "Action": "sqs:SendMessage", "Resource": "*"}]
}`

// iamPrefixes are the paths of the IAM detail pages, by entity kind.
var iamPrefixes = map[string]string{iam.EntityRole: "iam/role", iam.EntityUser: "iam/user", iam.EntityGroup: "iam/group", "policy": "iam/policy"}

// iamSummary is a card of the overview.
type iamSummary struct {
	Kind, Name string
	Policies   int    // attached and inline; for a policy, what it is attached to
	Detail     string // a second figure: members, groups, versions
}

// Link is the path of the card's page.
func (c iamSummary) Link() string {
	return "/_stratus/ui/" + iamPrefixes[c.Kind] + "/" + url.PathEscape(c.Name)
}

// entityInfo is what a role, user or group page shows. Attached and Inline
// are the policies the filter keeps.
type entityInfo struct {
	iam.EntityView
	Policies []string // customer managed policies it could attach, by ARN
	Attached []iam.PolicyRef
	Inline   []iam.InlinePolicy
}

// policyInfo is what a policy page shows.
type policyInfo struct {
	iam.PolicyView
	Versions []iam.PolicyVersionView
}

func (s *account) iamSummaries() []iamSummary {
	var out []iamSummary
	t := s.targets.IAM
	for _, kind := range []string{iam.EntityRole, iam.EntityUser, iam.EntityGroup} {
		for _, e := range t.Entities(kind) {
			c := iamSummary{Kind: kind, Name: e.Name, Policies: len(e.Attached) + len(e.Inline)}
			switch kind {
			case iam.EntityUser:
				c.Detail = plural(len(e.Groups), "group", "groups")
			case iam.EntityGroup:
				c.Detail = plural(len(e.Members), "member", "members")
			default:
				c.Detail = "max session " + humanDuration(time.Duration(e.MaxSession)*time.Second)
			}
			out = append(out, c)
		}
	}
	for _, p := range t.ManagedPolicies() {
		if p.AWSManaged {
			continue
		}
		out = append(out, iamSummary{Kind: "policy", Name: p.Name, Policies: len(p.AttachedTo), Detail: plural(len(p.Versions), "version", "versions")})
	}
	return out
}

func plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

// customerPolicy finds a customer managed policy by name.
func (s *account) customerPolicy(name string) (iam.PolicyView, bool) {
	for _, p := range s.targets.IAM.ManagedPolicies() {
		if !p.AWSManaged && strings.EqualFold(p.Name, name) {
			return s.targets.IAM.ManagedPolicy(p.ARN)
		}
	}
	return iam.PolicyView{}, false
}

func (s *account) loadEntity(kind string) func(p *detailPage, r *http.Request) error {
	return func(p *detailPage, _ *http.Request) error {
		e, ok := s.targets.IAM.Entity(kind, p.Name)
		if !ok || e.Name != p.Name {
			return fmt.Errorf("the %s %s does not exist", kind, p.Name)
		}
		info := &entityInfo{EntityView: e}
		for _, pol := range s.targets.IAM.ManagedPolicies() {
			if !pol.AWSManaged && !slices.ContainsFunc(e.Attached, func(a iam.PolicyRef) bool { return a.ARN == pol.ARN }) {
				info.Policies = append(info.Policies, pol.ARN)
			}
		}
		q := strings.ToLower(p.F.Q)
		for _, a := range e.Attached {
			if q == "" || strings.Contains(strings.ToLower(a.Name), q) {
				info.Attached = append(info.Attached, a)
			}
		}
		for _, in := range e.Inline {
			if q == "" || strings.Contains(strings.ToLower(in.Name), q) {
				info.Inline = append(info.Inline, in)
			}
		}
		p.Entity = info
		p.Summary = shown(len(info.Attached)+len(info.Inline), len(e.Attached)+len(e.Inline), "policy", "policies")
		return nil
	}
}

func (s *account) loadPolicy(p *detailPage, _ *http.Request) error {
	v, ok := s.customerPolicy(p.Name)
	if !ok || v.Name != p.Name {
		return fmt.Errorf("the customer managed policy %s does not exist", p.Name)
	}
	info := &policyInfo{PolicyView: v}
	q := strings.ToLower(p.F.Q)
	for _, ver := range v.Versions {
		if q == "" || strings.Contains(strings.ToLower(ver.ID+" "+ver.Document), q) {
			info.Versions = append(info.Versions, ver)
		}
	}
	p.Policy = info
	p.Summary = shown(len(info.Versions), len(v.Versions), "version", "versions")
	return nil
}

// iamCall makes an IAM call and returns its XML answer.
func (s *account) iamCall(r *http.Request, action string, params url.Values) ([]byte, error) {
	return s.callQuery(r.Host, "iam", action, params)
}

// iamParam is the parameter that names an entity of kind in IAM calls.
func iamParam(kind string) string {
	switch kind {
	case iam.EntityUser:
		return "UserName"
	case iam.EntityGroup:
		return "GroupName"
	}
	return "RoleName"
}

// iamAction is an IAM action on an entity of kind: "Attach" and "Policy"
// make AttachRolePolicy for a role.
func iamAction(verb, kind, noun string) string {
	return verb + strings.ToUpper(kind[:1]) + kind[1:] + noun
}

func (s *account) registerUIIAM() {
	for _, kind := range []string{iam.EntityRole, iam.EntityUser, iam.EntityGroup} {
		prefix, load := iamPrefixes[kind], s.loadEntity(kind)
		// The pages of roles, users and groups are of one kind, identity: the
		// schedule groups of EventBridge Scheduler are the panel's groups.
		s.detail(prefix, "identity", "IAM", load)
		op := func(name string, do operation) { s.operation(prefix, "identity", "IAM", load, name, do) }
		op("attach", func(p *detailPage, r *http.Request) (string, error) {
			arn := formValue(r, "arn")
			if arn == "" {
				arn = formValue(r, "other")
			}
			if arn == "" {
				return "", errors.New("choose a policy, or give the ARN of an AWS managed one")
			}
			_, err := s.iamCall(r, iamAction("Attach", kind, "Policy"), url.Values{iamParam(kind): {p.Name}, "PolicyArn": {arn}})
			return "Attached " + lastPathPart(arn) + ".", err
		})
		op("detach", func(p *detailPage, r *http.Request) (string, error) {
			arn := r.FormValue("arn")
			_, err := s.iamCall(r, iamAction("Detach", kind, "Policy"), url.Values{iamParam(kind): {p.Name}, "PolicyArn": {arn}})
			return "Detached " + lastPathPart(arn) + ".", err
		})
		s.deleteResource(prefix, func(r *http.Request, name string) error { return s.deleteEntity(r, kind, name) })
	}
	s.detail(iamPrefixes["policy"], "policy", "IAM", s.loadPolicy)
	s.operation(iamPrefixes["policy"], "policy", "IAM", s.loadPolicy, "put-version", func(p *detailPage, r *http.Request) (string, error) {
		v, ok := s.customerPolicy(p.Name)
		if !ok {
			return "", fmt.Errorf("the customer managed policy %s does not exist", p.Name)
		}
		if len(v.Versions) >= 5 { // IAM keeps five: the oldest that is not the default goes
			for i := len(v.Versions) - 1; i >= 0; i-- {
				if !v.Versions[i].Default {
					if _, err := s.iamCall(r, "DeletePolicyVersion", url.Values{"PolicyArn": {v.ARN}, "VersionId": {v.Versions[i].ID}}); err != nil {
						return "", err
					}
					break
				}
			}
		}
		body, err := s.iamCall(r, "CreatePolicyVersion", url.Values{"PolicyArn": {v.ARN}, "PolicyDocument": {r.FormValue("document")}, "SetAsDefault": {"true"}})
		if err != nil {
			return "", err
		}
		var out struct {
			ID string `xml:"CreatePolicyVersionResult>PolicyVersion>VersionId"`
		}
		_ = xml.Unmarshal(body, &out)
		return "Stored version " + out.ID + " as the default.", nil
	})
	s.deleteResource(iamPrefixes["policy"], s.deletePolicy)

	s.control.HandleFunc("POST /_stratus/ui/create/role", s.uiAction(func(r *http.Request) (string, error) {
		name := formValue(r, "name")
		params := url.Values{"RoleName": {name}, "AssumeRolePolicyDocument": {r.FormValue("trust")}}
		if d := formValue(r, "description"); d != "" {
			params.Set("Description", d)
		}
		_, err := s.iamCall(r, "CreateRole", params)
		return "Created role " + name + ".", err
	}))
	s.control.HandleFunc("POST /_stratus/ui/create/user", s.uiAction(func(r *http.Request) (string, error) {
		name := formValue(r, "name")
		_, err := s.iamCall(r, "CreateUser", url.Values{"UserName": {name}})
		return "Created user " + name + ".", err
	}))
	s.control.HandleFunc("POST /_stratus/ui/create/group", s.uiAction(func(r *http.Request) (string, error) {
		name := formValue(r, "name")
		_, err := s.iamCall(r, "CreateGroup", url.Values{"GroupName": {name}})
		return "Created group " + name + ".", err
	}))
	s.control.HandleFunc("POST /_stratus/ui/create/policy", s.uiAction(func(r *http.Request) (string, error) {
		name := formValue(r, "name")
		params := url.Values{"PolicyName": {name}, "PolicyDocument": {r.FormValue("document")}}
		if d := formValue(r, "description"); d != "" {
			params.Set("Description", d)
		}
		_, err := s.iamCall(r, "CreatePolicy", params)
		return "Created policy " + name + ".", err
	}))
}

func lastPathPart(arn string) string { return arn[strings.LastIndex(arn, "/")+1:] }

// deleteEntity deletes a role, user or group with what IAM wants gone first:
// its policies, its memberships, a user's access keys, a role's instance
// profiles.
func (s *account) deleteEntity(r *http.Request, kind, name string) error {
	e, ok := s.targets.IAM.Entity(kind, name)
	if !ok {
		return fmt.Errorf("the %s %s does not exist", kind, name)
	}
	param := iamParam(kind)
	call := func(action string, params url.Values) error {
		params.Set(param, e.Name)
		_, err := s.iamCall(r, action, params)
		return err
	}
	for _, a := range e.Attached {
		if err := call(iamAction("Detach", kind, "Policy"), url.Values{"PolicyArn": {a.ARN}}); err != nil {
			return err
		}
	}
	for _, in := range e.Inline {
		if err := call(iamAction("Delete", kind, "Policy"), url.Values{"PolicyName": {in.Name}}); err != nil {
			return err
		}
	}
	switch kind {
	case iam.EntityUser:
		for _, g := range e.Groups {
			if err := call("RemoveUserFromGroup", url.Values{"GroupName": {g}}); err != nil {
				return err
			}
		}
		for _, k := range e.AccessKeys {
			if err := call("DeleteAccessKey", url.Values{"AccessKeyId": {k.ID}}); err != nil {
				return err
			}
		}
	case iam.EntityGroup:
		for _, u := range e.Members {
			if err := call("RemoveUserFromGroup", url.Values{"UserName": {u}}); err != nil {
				return err
			}
		}
	case iam.EntityRole:
		body, err := s.iamCall(r, "ListInstanceProfilesForRole", url.Values{"RoleName": {e.Name}})
		if err != nil {
			return err
		}
		var out struct {
			Names []string `xml:"ListInstanceProfilesForRoleResult>InstanceProfiles>member>InstanceProfileName"`
		}
		if err := xml.Unmarshal(body, &out); err != nil {
			return err
		}
		for _, p := range out.Names {
			if err := call("RemoveRoleFromInstanceProfile", url.Values{"InstanceProfileName": {p}}); err != nil {
				return err
			}
		}
	}
	return call(iamAction("Delete", kind, ""), url.Values{})
}

// deletePolicy deletes a customer managed policy: it is detached from every
// entity, stops bounding any, and loses its older versions first.
func (s *account) deletePolicy(r *http.Request, name string) error {
	v, ok := s.customerPolicy(name)
	if !ok {
		return fmt.Errorf("the customer managed policy %s does not exist", name)
	}
	for _, e := range v.AttachedTo {
		if _, err := s.iamCall(r, iamAction("Detach", e.Kind, "Policy"), url.Values{iamParam(e.Kind): {e.Name}, "PolicyArn": {v.ARN}}); err != nil {
			return err
		}
	}
	for _, e := range v.Boundary {
		if _, err := s.iamCall(r, iamAction("Delete", e.Kind, "PermissionsBoundary"), url.Values{iamParam(e.Kind): {e.Name}}); err != nil {
			return err
		}
	}
	for _, ver := range v.Versions {
		if !ver.Default {
			if _, err := s.iamCall(r, "DeletePolicyVersion", url.Values{"PolicyArn": {v.ARN}, "VersionId": {ver.ID}}); err != nil {
				return err
			}
		}
	}
	_, err := s.iamCall(r, "DeletePolicy", url.Values{"PolicyArn": {v.ARN}})
	return err
}
