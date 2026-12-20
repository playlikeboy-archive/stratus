// Package secretsmanager emulates AWS Secrets Manager: secrets with versions
// and staging labels, tags, resource policies (evaluated only with IAM enforcement on) and
// scheduled deletion. Values are kept as they are sent; nothing is encrypted
// and rotation is stored but never run.
package secretsmanager

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"math/big"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
)

const (
	targetPrefix = "secretsmanager."

	stageCurrent  = "AWSCURRENT"
	stagePrevious = "AWSPREVIOUS"

	maxVersions         = 100
	maxValueBytes       = 65536
	defaultRecoveryDays = 30
	minRecoveryDays     = 7
	maxRecoveryDays     = 30
	maxTags             = 50
	maxPolicyBytes      = 20480
)

var (
	namePattern  = regexp.MustCompile(`^[a-zA-Z0-9/_+=.@!-]{1,512}$`)
	stagePattern = regexp.MustCompile(`^.{1,256}$`)
	arnSuffix    = regexp.MustCompile(`-[a-zA-Z0-9]{6}$`)
)

// Service is the Secrets Manager emulator. It is safe for concurrent use.
type Service struct {
	identity awsapi.Identity
	clock    clock.Clock
	// authz is set when IAM enforcement is on; nil checks nothing.
	authz awsapi.Authorizer
	// faults is set when faults can be injected; nil injects none.
	faults awsapi.FaultInjector

	mu      sync.Mutex
	secrets map[string]*secret // by name
}

type secret struct {
	name        string
	arn         string
	description string
	kmsKeyID    string
	tags        map[string]string
	created     time.Time
	changed     time.Time
	accessed    time.Time
	deleted     time.Time // the scheduled deletion; zero: not deleted
	versions    map[string]*version
	policy      string

	rotationEnabled bool
	rotationLambda  string
	rotationRules   *rotationRules
	lastRotated     time.Time
	nextRotation    time.Time
}

type rotationRules struct {
	AutomaticallyAfterDays int64  `json:",omitempty"`
	Duration               string `json:",omitempty"`
	ScheduleExpression     string `json:",omitempty"`
}

type version struct {
	id       string
	str      *string
	bin      []byte
	stages   []string
	created  time.Time
	accessed time.Time
}

func (v *version) has(stage string) bool { return slices.Contains(v.stages, stage) }

func (v *version) add(stage string) {
	if !v.has(stage) {
		v.stages = append(v.stages, stage)
		sort.Strings(v.stages)
	}
}

func (v *version) remove(stage string) {
	v.stages = slices.DeleteFunc(v.stages, func(s string) bool { return s == stage })
}

func (v *version) sameValue(str *string, bin []byte) bool {
	if (v.str == nil) != (str == nil) {
		return false
	}
	if str != nil && *v.str != *str {
		return false
	}
	return bytes.Equal(v.bin, bin)
}

// New returns an empty service of the given account and region.
func New(identity awsapi.Identity, c clock.Clock) *Service {
	return &Service{identity: identity, clock: c, secrets: map[string]*secret{}}
}

func (s *Service) Name() string         { return "secretsmanager" }
func (s *Service) TargetPrefix() string { return targetPrefix }

// Reset drops all secrets.
func (s *Service) Reset() {
	s.mu.Lock()
	s.secrets = map[string]*secret{}
	s.mu.Unlock()
}

// EnsureSecret creates a secret holding value when none of that name exists.
// One that exists, as after a restore, is left as it is.
func (s *Service) EnsureSecret(name, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.purgeLocked()
	if _, ok := s.secrets[name]; ok {
		return nil
	}
	_, err := s.create(createSecretInput{Name: name, SecretString: &value})
	return err
}

// purgeLocked removes the secrets whose recovery window is over.
func (s *Service) purgeLocked() {
	now := s.clock.Now()
	for name, sec := range s.secrets {
		if !sec.deleted.IsZero() && !sec.deleted.After(now) {
			delete(s.secrets, name)
		}
	}
}

// find resolves a secret id: a name, a full ARN, or an ARN without the
// random suffix. The caller holds s.mu.
func (s *Service) find(id string) (*secret, error) {
	s.purgeLocked()
	if id == "" {
		return nil, errConstraint("secretId", "Member must have length greater than or equal to 1")
	}
	if !strings.HasPrefix(id, "arn:") {
		if sec, ok := s.secrets[id]; ok {
			return sec, nil
		}
		return nil, errSecretNotFound()
	}
	prefix := s.identity.ARN("secretsmanager", "secret:")
	rest, ok := strings.CutPrefix(id, prefix)
	if !ok {
		if parts := strings.SplitN(id, ":", 7); len(parts) == 7 && parts[2] == "secretsmanager" && parts[5] == "secret" {
			return nil, errSecretNotFound()
		}
		return nil, errInvalidParameter("Invalid secret ARN: " + id)
	}
	for _, sec := range s.secrets {
		if sec.arn == id {
			return sec, nil
		}
	}
	// A partial ARN names the secret with no suffix.
	if sec, ok := s.secrets[rest]; ok {
		return sec, nil
	}
	return nil, errSecretNotFound()
}

// findActive is find for the operations a secret marked for deletion refuses.
func (s *Service) findActive(id string) (*secret, error) {
	sec, err := s.find(id)
	if err != nil {
		return nil, err
	}
	if !sec.deleted.IsZero() {
		return nil, errMarkedForDeletion()
	}
	return sec, nil
}

func (s *Service) newARN(name string) string {
	return s.identity.ARN("secretsmanager", "secret:"+name+"-"+randomString(6))
}

const alnum = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

func randomString(n int) string {
	var b strings.Builder
	for range n {
		b.WriteByte(alnum[randInt(len(alnum))])
	}
	return b.String()
}

// randInt returns a uniform number in [0, n).
func randInt(n int) int {
	v, err := rand.Int(rand.Reader, big.NewInt(int64(n)))
	if err != nil {
		panic("secretsmanager: crypto/rand failed: " + err.Error())
	}
	return int(v.Int64())
}

func checkToken(token string) error {
	if token != "" && (len(token) < 32 || len(token) > 64) {
		return errConstraint("clientRequestToken", "Member must have length between 32 and 64")
	}
	return nil
}

func checkValue(str *string, bin []byte) error {
	if str != nil && bin != nil {
		return errInvalidParameter("You can't specify both SecretString and SecretBinary.")
	}
	if str != nil && (len(*str) < 1 || len(*str) > maxValueBytes) {
		return errConstraint("secretString", "Member must have length between 1 and 65536")
	}
	if bin != nil && (len(bin) < 1 || len(bin) > maxValueBytes) {
		return errConstraint("secretBinary", "Member must have length between 1 and 65536")
	}
	return nil
}

// addVersion stores a version, or recognises a retry: the same token with the
// same value is the version that exists, the same token with another value is
// an error. A version gets the given stages, each moved off the version that
// had it; AWSCURRENT passes to the new version and AWSPREVIOUS to the one it
// replaced. The caller holds s.mu.
func (s *Service) addVersion(sec *secret, token string, str *string, bin []byte, stages []string) (*version, error) {
	if token == "" {
		token = awsapi.NewID()
	}
	if v, ok := sec.versions[token]; ok {
		if !v.sameValue(str, bin) {
			return nil, errExists("You can't modify an existing secret version.")
		}
		return v, nil
	}
	now := s.clock.Now().Truncate(time.Millisecond)
	v := &version{id: token, str: str, bin: bin, created: now}
	if sec.versions == nil {
		sec.versions = map[string]*version{}
	}
	sec.versions[token] = v
	for _, st := range stages {
		sec.setStage(st, v)
	}
	sec.changed = now
	sec.prune()
	return v, nil
}

// withStage is the version that has the stage, if any.
func (sec *secret) withStage(stage string) *version {
	for _, v := range sec.versions {
		if v.has(stage) {
			return v
		}
	}
	return nil
}

// setStage moves a stage to v. Moving AWSCURRENT makes the version that held
// it AWSPREVIOUS.
func (sec *secret) setStage(stage string, v *version) {
	old := sec.withStage(stage)
	if old == v {
		return
	}
	if old != nil {
		old.remove(stage)
	}
	v.add(stage)
	if stage == stageCurrent && old != nil {
		for _, o := range sec.versions {
			o.remove(stagePrevious)
		}
		old.add(stagePrevious)
	}
}

// prune drops the oldest versions without a stage while there are more than
// maxVersions, as Secrets Manager does with deprecated versions.
func (sec *secret) prune() {
	for len(sec.versions) > maxVersions {
		var oldest *version
		for _, v := range sec.versions {
			if len(v.stages) == 0 && (oldest == nil || v.created.Before(oldest.created) ||
				(v.created.Equal(oldest.created) && v.id < oldest.id)) {
				oldest = v
			}
		}
		if oldest == nil {
			return
		}
		delete(sec.versions, oldest.id)
	}
}

// sortedVersions lists versions oldest first.
func (sec *secret) sortedVersions() []*version {
	out := make([]*version, 0, len(sec.versions))
	for _, v := range sec.versions {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].created.Equal(out[j].created) {
			return out[i].created.Before(out[j].created)
		}
		return out[i].id < out[j].id
	})
	return out
}

// today truncates a time to midnight UTC: Secrets Manager keeps the date of
// the last access, not the instant.
func today(t time.Time) time.Time {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

// pageBy returns one page of items sorted by key, resuming after the key in
// token, which is that of the last item of the previous page.
func pageBy[T any](items []T, key func(T) string, desc bool, maxResults int, token string) ([]T, string, error) {
	sort.SliceStable(items, func(i, j int) bool {
		if desc {
			return key(items[i]) > key(items[j])
		}
		return key(items[i]) < key(items[j])
	})
	if token != "" {
		raw, err := base64.RawURLEncoding.DecodeString(token)
		if err != nil {
			return nil, "", errInvalidToken()
		}
		last := string(raw)
		i := 0
		for i < len(items) {
			k := key(items[i])
			if (!desc && k > last) || (desc && k < last) {
				break
			}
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
