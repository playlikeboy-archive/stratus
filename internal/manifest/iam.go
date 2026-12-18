package manifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/stratus-emulator/stratus/internal/iam"
)

// IAM declares identities and policies. IAM is global: they are the same in
// every region.
type IAM struct {
	// Persistence keeps every role, user, group and policy across a restart of
	// an emulator given -state-dir; unset, it follows the manifest's.
	Persistence *bool       `yaml:"persistence"`
	Policies    []IAMPolicy `yaml:"policies"`
	Groups      []IAMGroup  `yaml:"groups"`
	Roles       []IAMRole   `yaml:"roles"`
	Users       []IAMUser   `yaml:"users"`
}

// IAMPolicy is a customer managed policy.
type IAMPolicy struct {
	Name        string            `yaml:"name"`
	Path        string            `yaml:"path"`
	Description string            `yaml:"description"`
	Document    PolicyDocument    `yaml:"document"`
	Tags        map[string]string `yaml:"tags"`
	Persistence *bool             `yaml:"persistence"`
}

// IAMGroup is a group with its policies.
type IAMGroup struct {
	Name            string         `yaml:"name"`
	Path            string         `yaml:"path"`
	Policies        []InlinePolicy `yaml:"policies"`
	ManagedPolicies []string       `yaml:"managedPolicies"`
	Persistence     *bool          `yaml:"persistence"`
}

// IAMRole is a role with its trust policy and permissions.
type IAMRole struct {
	Name               string            `yaml:"name"`
	Path               string            `yaml:"path"`
	Description        string            `yaml:"description"`
	AssumeRolePolicy   PolicyDocument    `yaml:"assumeRolePolicy"`
	MaxSessionDuration int               `yaml:"maxSessionDuration"`
	Policies           []InlinePolicy    `yaml:"policies"`
	ManagedPolicies    []string          `yaml:"managedPolicies"`
	Tags               map[string]string `yaml:"tags"`
	Persistence        *bool             `yaml:"persistence"`
}

// IAMUser is a user with its groups and permissions.
type IAMUser struct {
	Name            string            `yaml:"name"`
	Path            string            `yaml:"path"`
	Groups          []string          `yaml:"groups"`
	Policies        []InlinePolicy    `yaml:"policies"`
	ManagedPolicies []string          `yaml:"managedPolicies"`
	Tags            map[string]string `yaml:"tags"`
	Persistence     *bool             `yaml:"persistence"`
}

// PolicyDocument is a policy given inline, as JSON or as YAML, or as the name
// of a file relative to the manifest.
type PolicyDocument struct {
	// JSON is the document; empty until File is read.
	JSON string
	// File is the file the document is in, when it is not inline.
	File string
}

func (d *PolicyDocument) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		value := strings.TrimSpace(node.Value)
		if strings.HasPrefix(value, "{") {
			d.JSON = value
		} else {
			d.File = value
		}
		return nil
	}
	var v any
	if err := node.Decode(&v); err != nil {
		return err
	}
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("line %d: the policy cannot be written as JSON: %w", node.Line, err)
	}
	d.JSON = string(data)
	return nil
}

func (d PolicyDocument) empty() bool { return d.JSON == "" && d.File == "" }

// read loads the document from its file, named relative to dir.
func (d *PolicyDocument) read(dir string) error {
	if d.File == "" || d.JSON != "" {
		return nil
	}
	file := d.File
	if !filepath.IsAbs(file) {
		file = filepath.Join(dir, file)
	}
	data, err := os.ReadFile(file) //nolint:gosec // the operator names the file
	if err != nil {
		return err
	}
	d.JSON = string(data)
	return nil
}

// InlinePolicy is an inline policy: the name of a file, whose base name
// without its extension names the policy, or a name and a document.
type InlinePolicy struct {
	Name     string
	Document PolicyDocument
}

func (p *InlinePolicy) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		p.Document.File = node.Value
		base := filepath.Base(node.Value)
		p.Name = strings.TrimSuffix(base, filepath.Ext(base))
		return nil
	}
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("line %d: an inline policy is a file name, or a name and a document", node.Line)
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		k, v := node.Content[i], node.Content[i+1]
		switch k.Value {
		case "name":
			if err := v.Decode(&p.Name); err != nil {
				return err
			}
		case "document":
			if err := v.Decode(&p.Document); err != nil {
				return err
			}
		default:
			return fmt.Errorf("line %d: field %s not found in an inline policy", k.Line, k.Value)
		}
	}
	return nil
}

func inlineMap(policies []InlinePolicy) map[string]string {
	out := map[string]string{}
	for _, p := range policies {
		out[p.Name] = p.Document.JSON
	}
	return out
}

func (m IAM) validate() error {
	declared := func(section string, i int, name string, seen map[string]bool) error {
		if name == "" {
			return fmt.Errorf("iam.%s[%d]: name is required", section, i)
		}
		if seen[strings.ToLower(name)] {
			return fmt.Errorf("iam.%s: %q is declared twice", section, name)
		}
		seen[strings.ToLower(name)] = true
		return nil
	}
	policies, groups, roles, users := map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
	for i, p := range m.Policies {
		if err := declared("policies", i, p.Name, policies); err != nil {
			return err
		}
		if p.Document.empty() {
			return fmt.Errorf("iam.policies: %q needs a document", p.Name)
		}
	}
	checkPolicies := func(section, name string, inline []InlinePolicy, managed []string) error {
		names := map[string]bool{}
		for _, p := range inline {
			if p.Name == "" || p.Document.empty() {
				return fmt.Errorf("iam.%s: %q has an inline policy without a name or a document", section, name)
			}
			if names[p.Name] {
				return fmt.Errorf("iam.%s: %q has the inline policy %q twice", section, name, p.Name)
			}
			names[p.Name] = true
		}
		for _, ref := range managed {
			if !strings.HasPrefix(ref, "arn:") && !policies[strings.ToLower(ref)] {
				return fmt.Errorf("iam.%s: %q attaches the policy %q, which is not declared in iam.policies (an AWS managed policy is given by its ARN)", section, name, ref)
			}
		}
		return nil
	}
	for i, g := range m.Groups {
		if err := declared("groups", i, g.Name, groups); err != nil {
			return err
		}
		if err := checkPolicies("groups", g.Name, g.Policies, g.ManagedPolicies); err != nil {
			return err
		}
	}
	for i, r := range m.Roles {
		if err := declared("roles", i, r.Name, roles); err != nil {
			return err
		}
		if r.AssumeRolePolicy.empty() {
			return fmt.Errorf("iam.roles: %q needs an assumeRolePolicy", r.Name)
		}
		if err := checkPolicies("roles", r.Name, r.Policies, r.ManagedPolicies); err != nil {
			return err
		}
	}
	for i, u := range m.Users {
		if err := declared("users", i, u.Name, users); err != nil {
			return err
		}
		for _, g := range u.Groups {
			if !groups[strings.ToLower(g)] {
				return fmt.Errorf("iam.users: %q is in the group %q, which is not declared", u.Name, g)
			}
		}
		if err := checkPolicies("users", u.Name, u.Policies, u.ManagedPolicies); err != nil {
			return err
		}
	}
	return nil
}

// readFiles loads the policy documents kept in files named relative to dir.
func (m IAM) readFiles(dir string) error {
	read := func(what string, d *PolicyDocument) error {
		if err := d.read(dir); err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		return nil
	}
	readInline := func(kind, name string, policies []InlinePolicy) error {
		for i := range policies {
			if err := read(fmt.Sprintf("iam %s %q, inline policy %q", kind, name, policies[i].Name), &policies[i].Document); err != nil {
				return err
			}
		}
		return nil
	}
	for i := range m.Policies {
		if err := read(fmt.Sprintf("iam policy %q", m.Policies[i].Name), &m.Policies[i].Document); err != nil {
			return err
		}
	}
	for i := range m.Groups {
		if err := readInline("group", m.Groups[i].Name, m.Groups[i].Policies); err != nil {
			return err
		}
	}
	for i := range m.Roles {
		r := &m.Roles[i]
		if err := read(fmt.Sprintf("iam role %q, assumeRolePolicy", r.Name), &r.AssumeRolePolicy); err != nil {
			return err
		}
		if err := readInline("role", r.Name, r.Policies); err != nil {
			return err
		}
	}
	for i := range m.Users {
		if err := readInline("user", m.Users[i].Name, m.Users[i].Policies); err != nil {
			return err
		}
	}
	return nil
}

// apply creates the identities and policies: the policies first, so that the
// others can attach them, then the groups, so that users can join them.
// Documents still in files, as in a manifest given by Parse, are read
// relative to the working directory.
func (m IAM) apply(t *iam.Service) error {
	if err := m.readFiles("."); err != nil {
		return err
	}
	wrap := func(kind, name string, err error) error {
		if errors.Is(err, iam.ErrConflict) {
			return conflict("iam "+kind, name, err)
		}
		return fmt.Errorf("iam %s %q: %w", kind, name, err)
	}
	for _, p := range m.Policies {
		if err := t.EnsurePolicy(iam.PolicySpec{Name: p.Name, Path: p.Path, Description: p.Description,
			Document: p.Document.JSON, Tags: p.Tags}); err != nil {
			return wrap("policy", p.Name, err)
		}
	}
	for _, g := range m.Groups {
		if err := t.EnsureGroup(iam.GroupSpec{Name: g.Name, Path: g.Path, Policies: inlineMap(g.Policies),
			ManagedPolicies: g.ManagedPolicies}); err != nil {
			return wrap("group", g.Name, err)
		}
	}
	for _, r := range m.Roles {
		if err := t.EnsureRole(iam.RoleSpec{Name: r.Name, Path: r.Path, Description: r.Description,
			AssumeRolePolicy: r.AssumeRolePolicy.JSON, MaxSessionDuration: r.MaxSessionDuration, Tags: r.Tags,
			Policies: inlineMap(r.Policies), ManagedPolicies: r.ManagedPolicies}); err != nil {
			return wrap("role", r.Name, err)
		}
	}
	for _, u := range m.Users {
		if err := t.EnsureUser(iam.UserSpec{Name: u.Name, Path: u.Path, Groups: u.Groups, Tags: u.Tags,
			Policies: inlineMap(u.Policies), ManagedPolicies: u.ManagedPolicies}); err != nil {
			return wrap("user", u.Name, err)
		}
	}
	return nil
}

// persistence records the resources' own persistence settings, by the names
// the IAM service's Snapshot asks about.
func (m IAM) persistence(set func(service, name string, v *bool)) {
	for _, p := range m.Policies {
		set(ServiceIAM, iam.ResourceName(iam.KindPolicy, p.Name), p.Persistence)
	}
	for _, g := range m.Groups {
		set(ServiceIAM, iam.ResourceName(iam.KindGroup, g.Name), g.Persistence)
	}
	for _, r := range m.Roles {
		set(ServiceIAM, iam.ResourceName(iam.KindRole, r.Name), r.Persistence)
	}
	for _, u := range m.Users {
		set(ServiceIAM, iam.ResourceName(iam.KindUser, u.Name), u.Persistence)
	}
}
