// Package ssm emulates the Parameter Store of AWS Systems Manager: parameters
// with versions and labels, tags, hierarchies and paging. SecureString values
// are kept as plain text. Every other Systems Manager operation answers an
// error that names it.
package ssm

import (
	"encoding/base64"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
)

const (
	targetPrefix = "AmazonSSM."

	typeString       = "String"
	typeStringList   = "StringList"
	typeSecureString = "SecureString"

	tierStandard    = "Standard"
	tierAdvanced    = "Advanced"
	tierIntelligent = "Intelligent-Tiering"

	dataText  = "text"
	dataImage = "aws:ec2:image"

	dataIntegration = "aws:ssm:integration"

	defaultKeyID = "alias/aws/ssm"

	maxVersions         = 100
	maxLabelsPerVersion = 10
	maxTags             = 50
	maxStandardParams   = 10000
	standardValueBytes  = 4096
	advancedValueBytes  = 8192
	maxNameLength       = 1011
	maxHierarchyLevels  = 15
)

// Service is the Parameter Store emulator. It is safe for concurrent use.
type Service struct {
	identity awsapi.Identity
	clock    clock.Clock
	// authz is set when IAM enforcement is on; nil checks nothing.
	authz awsapi.Authorizer
	// faults is set when faults can be injected; nil injects none.
	faults awsapi.FaultInjector

	mu     sync.Mutex
	params map[string]*parameter // by name, as created
}

type parameter struct {
	name     string
	versions []*pversion // oldest first; numbers rise, but the oldest may have been dropped
	tags     map[string]string
}

type pversion struct {
	version        int64
	value          string
	typ            string
	keyID          string
	description    string
	allowedPattern string
	tier           string
	dataType       string
	policies       string
	modified       time.Time
	labels         []string
}

func (p *parameter) latest() *pversion { return p.versions[len(p.versions)-1] }

func (p *parameter) version(n int64) *pversion {
	for _, v := range p.versions {
		if v.version == n {
			return v
		}
	}
	return nil
}

func (p *parameter) byLabel(label string) *pversion {
	for _, v := range p.versions {
		if slices.Contains(v.labels, label) {
			return v
		}
	}
	return nil
}

// New returns an empty service of the given account and region.
func New(identity awsapi.Identity, c clock.Clock) *Service {
	return &Service{identity: identity, clock: c, params: map[string]*parameter{}}
}

func (s *Service) Name() string         { return "ssm" }
func (s *Service) TargetPrefix() string { return targetPrefix }

// Reset drops all parameters.
func (s *Service) Reset() {
	s.mu.Lock()
	s.params = map[string]*parameter{}
	s.mu.Unlock()
}

// EnsureParameter creates a parameter of the given type (String when empty)
// when none of that name exists. One that exists, as after a restore, is left
// as it is.
func (s *Service) EnsureParameter(name, value, typ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.params[name]; ok {
		return nil
	}
	_, err := s.put(putParameterInput{Name: name, Value: value, Type: typ})
	return err
}

func (s *Service) arn(name string) string {
	if strings.HasPrefix(name, "/") {
		return s.identity.ARN("ssm", "parameter"+name)
	}
	return s.identity.ARN("ssm", "parameter/"+name)
}

// split separates a reference to a parameter, a name or an ARN, followed by
// an optional ":version" or ":label" selector, into the names it may mean and
// the selector. A name without a leading slash and one with it have the same
// ARN, so an ARN stands for both.
func (s *Service) split(ref string) (names []string, selector string, err error) {
	if ref == "" {
		return nil, "", errConstraint("name", "Member must have length greater than or equal to 1")
	}
	if strings.HasPrefix(ref, "arn:") {
		prefix := s.identity.ARN("ssm", "parameter")
		rest, ok := strings.CutPrefix(ref, prefix)
		if !ok || !strings.HasPrefix(rest, "/") {
			return nil, "", errValidation("Invalid parameter ARN: " + ref)
		}
		rest, selector, _ = strings.Cut(rest, ":")
		return []string{rest, strings.TrimPrefix(rest, "/")}, selector, nil
	}
	name, selector, _ := strings.Cut(ref, ":")
	return []string{name}, selector, nil
}

// lookup finds the parameter a reference names and, if the reference carries a
// selector, the version it selects; without one, the latest. The caller holds
// s.mu.
func (s *Service) lookup(ref string) (*parameter, *pversion, string, error) {
	names, sel, err := s.split(ref)
	if err != nil {
		return nil, nil, "", err
	}
	var p *parameter
	for _, n := range names {
		if p = s.params[n]; p != nil {
			break
		}
	}
	if p == nil {
		return nil, nil, "", errParameterNotFound(names[0])
	}
	if sel == "" {
		return p, p.latest(), "", nil
	}
	if n, ok := parseVersion(sel); ok {
		v := p.version(n)
		if v == nil {
			return nil, nil, "", errVersionNotFound(fmt.Sprintf("Systems Manager could not find version %d of %s. Verify the version and try again.", n, p.name))
		}
		return p, v, ":" + sel, nil
	}
	v := p.byLabel(sel)
	if v == nil {
		return nil, nil, "", errVersionNotFound("Systems Manager could not find label " + sel + " of " + p.name + ". Verify the label and try again.")
	}
	return p, v, ":" + sel, nil
}

func parseVersion(sel string) (int64, bool) {
	var n int64
	if sel == "" {
		return 0, false
	}
	for _, c := range sel {
		if c < '0' || c > '9' || n > 1<<50 {
			return 0, false
		}
		n = n*10 + int64(c-'0')
	}
	return n, true
}

// find is lookup that ignores selectors: the parameter a name or ARN names.
func (s *Service) find(ref string) (*parameter, error) {
	names, sel, err := s.split(ref)
	if err != nil {
		return nil, err
	}
	if sel != "" {
		return nil, errValidation("A version or label selector isn't allowed here: " + ref)
	}
	for _, n := range names {
		if p := s.params[n]; p != nil {
			return p, nil
		}
	}
	return nil, errParameterNotFound(names[0])
}

// shown is a version's value as a reader without decryption sees it. Real
// Parameter Store answers a ciphertext; stratus answers a value that is
// recognisably not the plain one.
func shown(v *pversion, decrypt bool) string {
	if v.typ == typeSecureString && !decrypt {
		return "kms:" + v.keyID + ":" + v.value
	}
	return v.value
}

// pageBy returns one page of items sorted by key, resuming after the key in
// token, which is that of the last item of the previous page.
func pageBy[T any](items []T, key func(T) string, maxResults int, token string) ([]T, string, error) {
	sort.SliceStable(items, func(i, j int) bool { return key(items[i]) < key(items[j]) })
	if token != "" {
		raw, err := base64.RawURLEncoding.DecodeString(token)
		if err != nil {
			return nil, "", errInvalidToken()
		}
		last := string(raw)
		i := 0
		for i < len(items) && key(items[i]) <= last {
			i++
		}
		items = items[i:]
	}
	if len(items) <= maxResults {
		return items, "", nil
	}
	items = items[:maxResults]
	return items, base64.RawURLEncoding.EncodeToString([]byte(key(items[len(items)-1]))), nil
}

func (s *Service) modifiedBy() string { return "arn:aws:iam::" + s.identity.Account + ":root" }
