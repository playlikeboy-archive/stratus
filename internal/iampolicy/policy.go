// Package iampolicy evaluates IAM policy documents the way AWS does
// ("Policy evaluation logic" in the IAM User Guide). A document is parsed once
// into a Policy, which can then be evaluated for many requests: Evaluate
// decides between an allow, an explicit deny and an implicit deny and says
// which kind of policy decided, so that callers can build AWS's
// AccessDenied messages.
//
// The package knows nothing of the emulated services: callers supply the
// principal, the action, the resource ARN and the condition keys of each
// request.
//
// Parse rejects what it could not evaluate (unknown elements, operators or
// principal types, values of the wrong type), so evaluation never meets a
// statement it does not understand. At evaluation, a condition that can't be
// evaluated does not match, as AWS documents: a context value of the wrong
// type (a number that does not parse) satisfies neither an operator nor its
// negation, and a policy variable without a value matches nothing, so a
// Resource holding one matches no resource.
package iampolicy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// The versions of the policy language. Policy variables exist only in
// Version2012; a document of an older version, or with no version, treats
// "${...}" as literal text, as AWS does.
const (
	Version2012 = "2012-10-17"
	Version2008 = "2008-10-17"
)

// Policy is a parsed policy document. It is immutable once parsed except for
// Name, and safe for concurrent evaluation.
type Policy struct {
	// Name identifies the policy in results and messages: an ARN for a
	// managed policy, a name for an inline one. Parse leaves it empty.
	Name    string
	Version string
	ID      string

	statements []*statement
}

// Statements returns the number of statements of the policy.
func (p *Policy) Statements() int { return len(p.statements) }

type statement struct {
	index int
	sid   string
	deny  bool

	actions   []template
	notAction bool

	resources   []template
	notResource bool
	anyResource bool // no Resource element: a trust policy's statements

	principals   *principalSet // nil: no Principal or NotPrincipal element
	notPrincipal bool

	conditions []*condition
}

// ErrMalformed is wrapped by every error of Parse.
var ErrMalformed = errors.New("malformed policy document")

func malformed(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrMalformed, fmt.Sprintf(format, args...))
}

// DecodeDocument returns a policy document as JSON. IAM returns documents
// URL-encoded (and internal/iam encodes them only on the wire), so a document
// that does not start with "{" is URL-decoded.
func DecodeDocument(document string) (string, error) {
	trimmed := strings.TrimSpace(document)
	if trimmed == "" || trimmed[0] == '{' {
		return document, nil
	}
	decoded, err := url.QueryUnescape(trimmed)
	if err != nil {
		return "", malformed("document is neither JSON nor URL-encoded JSON")
	}
	return decoded, nil
}

// Parse reads a policy document, plain or URL-encoded JSON. It rejects what
// AWS rejects when a policy is saved and anything this package could not
// evaluate, such as an unknown condition operator, so that evaluation never
// meets a statement it does not understand.
func Parse(document string) (*Policy, error) {
	doc, err := DecodeDocument(document)
	if err != nil {
		return nil, err
	}
	top, err := object([]byte(doc), "policy document")
	if err != nil {
		return nil, err
	}
	p := &Policy{}
	var rawStatements json.RawMessage
	for key, raw := range top {
		switch key {
		case "Version":
			if p.Version, err = str(raw, "Version"); err != nil {
				return nil, err
			}
			if p.Version != Version2012 && p.Version != Version2008 {
				return nil, malformed("unknown Version %q", p.Version)
			}
		case "Id":
			if p.ID, err = str(raw, "Id"); err != nil {
				return nil, err
			}
		case "Statement":
			rawStatements = raw
		default:
			return nil, malformed("unknown element %q", key)
		}
	}
	if rawStatements == nil {
		return nil, malformed("a policy needs a Statement")
	}
	var items []json.RawMessage
	switch firstByte(rawStatements) {
	case '{':
		items = []json.RawMessage{rawStatements}
	case '[':
		if err := json.Unmarshal(rawStatements, &items); err != nil {
			return nil, malformed("Statement: %v", err)
		}
	default:
		return nil, malformed("Statement must be an object or a list")
	}
	variables := p.Version == Version2012
	for i, item := range items {
		st, err := parseStatement(item, variables)
		if err != nil {
			return nil, fmt.Errorf("statement %d: %w", i, err)
		}
		st.index = i
		p.statements = append(p.statements, st)
	}
	return p, nil
}

func parseStatement(raw json.RawMessage, variables bool) (*statement, error) {
	fields, err := object(raw, "a statement")
	if err != nil {
		return nil, err
	}
	st := &statement{}
	has := func(k string) bool { _, ok := fields[k]; return ok }
	if has("Action") == has("NotAction") {
		return nil, malformed("a statement needs exactly one of Action and NotAction")
	}
	if has("Resource") && has("NotResource") {
		return nil, malformed("a statement can't have both Resource and NotResource")
	}
	if has("Principal") && has("NotPrincipal") {
		return nil, malformed("a statement can't have both Principal and NotPrincipal")
	}
	st.anyResource = !has("Resource") && !has("NotResource")
	for key, value := range fields {
		switch key {
		case "Sid":
			if st.sid, err = str(value, "Sid"); err != nil {
				return nil, err
			}
		case "Effect":
			effect, err := str(value, "Effect")
			if err != nil {
				return nil, err
			}
			switch effect {
			case "Allow":
			case "Deny":
				st.deny = true
			default:
				return nil, malformed("invalid Effect %q", effect)
			}
		case "Action", "NotAction":
			list, err := strings1(value, key)
			if err != nil {
				return nil, err
			}
			st.notAction = key == "NotAction"
			for _, a := range list {
				if a == "" {
					return nil, malformed("%s: empty action", key)
				}
				st.actions = append(st.actions, compileTemplate(a, true, false))
			}
		case "Resource", "NotResource":
			list, err := strings1(value, key)
			if err != nil {
				return nil, err
			}
			st.notResource = key == "NotResource"
			for _, r := range list {
				if r == "" {
					return nil, malformed("%s: empty resource", key)
				}
				st.resources = append(st.resources, compileARNTemplate(r, variables))
			}
		case "Principal", "NotPrincipal":
			if st.principals, err = parsePrincipals(value, key); err != nil {
				return nil, err
			}
			st.notPrincipal = key == "NotPrincipal"
		case "Condition":
			if st.conditions, err = parseConditions(value, variables); err != nil {
				return nil, err
			}
		default:
			return nil, malformed("unknown statement element %q", key)
		}
	}
	if _, ok := fields["Effect"]; !ok {
		return nil, malformed("missing required field Effect")
	}
	if st.notPrincipal && !st.deny {
		// AWS supports NotPrincipal only with Deny.
		return nil, malformed("NotPrincipal must be used with \"Effect\":\"Deny\"")
	}
	return st, nil
}

// principalSet is a Principal or NotPrincipal element.
type principalSet struct {
	all       bool // "*" or {"AWS": "*"}
	aws       []string
	service   []string
	federated []string
	canonical []string // accepted but matches no principal of the emulator
}

func parsePrincipals(raw json.RawMessage, element string) (*principalSet, error) {
	ps := &principalSet{}
	if firstByte(raw) == '"' {
		s, _ := str(raw, element)
		if s != "*" {
			return nil, malformed("%s must be \"*\" or an object", element)
		}
		ps.all = true
		return ps, nil
	}
	fields, err := object(raw, element)
	if err != nil {
		return nil, err
	}
	for key, value := range fields {
		list, err := strings1(value, element+"."+key)
		if err != nil {
			return nil, err
		}
		switch key {
		case "AWS":
			for _, v := range list {
				if v == "*" {
					ps.all = true
				} else {
					ps.aws = append(ps.aws, v)
				}
			}
		case "Service":
			ps.service = append(ps.service, list...)
		case "Federated":
			ps.federated = append(ps.federated, list...)
		case "CanonicalUser":
			ps.canonical = append(ps.canonical, list...)
		default:
			return nil, malformed("unknown principal type %q", key)
		}
	}
	return ps, nil
}

// object reads a JSON object. Of duplicate keys the last one wins.
func object(raw []byte, what string) (map[string]json.RawMessage, error) {
	if firstByte(raw) != '{' {
		return nil, malformed("%s must be a JSON object", what)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, malformed("%s: %v", what, err)
	}
	return m, nil
}

func str(raw json.RawMessage, what string) (string, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", malformed("%s must be a string", what)
	}
	return s, nil
}

// strings1 reads a string or a non-empty list of strings.
func strings1(raw json.RawMessage, what string) ([]string, error) {
	if firstByte(raw) == '"' {
		s, err := str(raw, what)
		return []string{s}, err
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err != nil || firstByte(raw) != '[' {
		return nil, malformed("%s must be a string or a list of strings", what)
	}
	if len(list) == 0 {
		return nil, malformed("%s must not be empty", what)
	}
	return list, nil
}

func firstByte(raw []byte) byte {
	raw = bytes.TrimLeft(raw, " \t\r\n")
	if len(raw) == 0 {
		return 0
	}
	return raw[0]
}
