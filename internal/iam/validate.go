package iam

import (
	"crypto/rand"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"github.com/stratus-emulator/stratus/internal/awsquery"
)

var (
	validName = regexp.MustCompile(`^[\w+=,.@-]+$`)
	validPath = regexp.MustCompile(`^(/|/[\x21-\x7E]*/)$`)
)

// Name length limits of IAM.
const (
	maxUserName    = 64
	maxRoleName    = 64
	maxGroupName   = 128
	maxPolicyName  = 128
	maxProfileName = 128
	maxPath        = 512
	maxDescription = 1000
)

// Policy size limits of IAM, in characters without white space.
const (
	maxManagedPolicySize = 6144
	maxRoleInlineSize    = 10240
	maxUserInlineSize    = 2048
	maxGroupInlineSize   = 5120
	maxPolicyVersions    = 5
	maxAttachedPolicies  = 20
	maxAccessKeys        = 2
	maxTags              = 50
	maxSessionDefault    = 3600
	maxSessionLimit      = 43200
)

// requireName reads the name parameter param and checks it against IAM's
// rules for names of up to max characters.
func requireName(q *awsquery.Request, param string, max int) (string, error) {
	name := q.String(param)
	if name == "" {
		return "", errMissing(param)
	}
	return name, checkName(param, name, max)
}

func checkName(param, name string, max int) error {
	if len(name) > max || !validName.MatchString(name) {
		return errValidation("1 validation error detected: Value '" + name + "' at '" + lowerFirst(param) +
			"' failed to satisfy constraint: Member must have length less than or equal to " + strconv.Itoa(max) +
			" and satisfy the regular expression pattern: [\\w+=,.@-]+")
	}
	return nil
}

// pathParam reads an optional path parameter; it defaults to "/".
func pathParam(q *awsquery.Request, param string) (string, error) {
	p := q.String(param)
	if p == "" {
		return "/", nil
	}
	if err := checkPath(param, p); err != nil {
		return "", err
	}
	return p, nil
}

func checkPath(param, p string) error {
	if len(p) > maxPath || !validPath.MatchString(p) {
		return errValidation("The specified value for " + lowerFirst(param) + " is invalid. It must begin and end with / and contain only alphanumeric characters and/or / characters.")
	}
	return nil
}

// checkPolicy checks that document is a policy IAM would accept: a JSON
// object with a Statement whose every statement has an Effect of Allow or
// Deny. It returns the document's size without white space.
func checkPolicy(document string) (int, error) {
	if strings.TrimSpace(document) == "" {
		return 0, errMalformedPolicy("Syntax errors in policy.")
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(document), &doc); err != nil {
		return 0, errMalformedPolicy("Syntax errors in policy.")
	}
	if v, ok := doc["Version"]; ok && v != "2012-10-17" && v != "2008-10-17" {
		return 0, errMalformedPolicy("The policy failed legacy parsing")
	}
	var statements []any
	switch st := doc["Statement"].(type) {
	case nil:
		return 0, errMalformedPolicy("Syntax errors in policy: a policy needs a Statement.")
	case map[string]any:
		statements = []any{st}
	case []any:
		statements = st
	default:
		return 0, errMalformedPolicy("Syntax errors in policy: Statement must be an object or a list.")
	}
	for _, item := range statements {
		st, ok := item.(map[string]any)
		if !ok {
			return 0, errMalformedPolicy("Syntax errors in policy: a statement must be an object.")
		}
		switch effect := st["Effect"]; effect {
		case "Allow", "Deny":
		case nil:
			return 0, errMalformedPolicy("Missing required field Effect")
		default:
			return 0, errMalformedPolicy("Invalid effect: " + toString(effect))
		}
	}
	return policySize(document), nil
}

func toString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	b, _ := json.Marshal(v)
	return string(b)
}

func policySize(document string) int {
	n := 0
	for _, r := range document {
		if !unicode.IsSpace(r) {
			n++
		}
	}
	return n
}

// newID returns a unique id of IAM's form: a prefix telling the kind of
// entity, such as AROA for a role, and 17 characters.
func newID(prefix string) string { return prefix + randomString(17) }

// NewAccessKeyID returns an access key id with prefix: AKIA for a long-term
// key, ASIA for a temporary one.
func NewAccessKeyID(prefix string) string { return prefix + randomString(16) }

const idAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"

func randomString(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	for i := range b {
		b[i] = idAlphabet[int(b[i])%len(idAlphabet)]
	}
	return string(b)
}

// NewSecret returns a secret access key: 40 characters, as AWS's.
func NewSecret() string {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	b := make([]byte, 40)
	_, _ = rand.Read(b)
	for i := range b {
		b[i] = alphabet[int(b[i])%len(alphabet)]
	}
	return string(b)
}

// tagsParam reads Tags.member.N.Key/Value and checks them.
func tagsParam(q *awsquery.Request) ([]tag, error) {
	var tags []tag
	for _, m := range q.Structs("Tags", "Key", "Value") {
		tags = append(tags, tag{Key: m["Key"], Value: m["Value"]})
	}
	for _, t := range tags {
		if t.Key == "" || len(t.Key) > 128 || len(t.Value) > 256 {
			return nil, errValidation("Tag keys must be 1 to 128 characters, and tag values at most 256.")
		}
		if strings.HasPrefix(strings.ToLower(t.Key), "aws:") {
			return nil, errInvalidInput("User-defined tag keys can't start with aws:.")
		}
	}
	return tags, nil
}

// mergeTags adds tags to have, replacing the value of a key it has.
func mergeTags(have, tags []tag) ([]tag, error) {
	out := append([]tag(nil), have...)
next:
	for _, t := range tags {
		for i := range out {
			if out[i].Key == t.Key {
				out[i].Value = t.Value
				continue next
			}
		}
		out = append(out, t)
	}
	if len(out) > maxTags {
		return nil, errLimitExceeded("The number of tags has reached the maximum limit of 50.")
	}
	return out, nil
}

func removeTags(have []tag, keys []string) []tag {
	var out []tag
	for _, t := range have {
		drop := false
		for _, k := range keys {
			if t.Key == k {
				drop = true
			}
		}
		if !drop {
			out = append(out, t)
		}
	}
	return out
}
