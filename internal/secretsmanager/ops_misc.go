package secretsmanager

import (
	"encoding/json"
	"strings"
	"time"
	"unicode"
)

// ---- filters ----

type filter struct {
	Key    string
	Values []string
}

var filterKeys = map[string]bool{
	"description": true, "name": true, "tag-key": true, "tag-value": true,
	"primary-region": true, "owning-service": true, "all": true,
}

func validateFilters(fs []filter) error {
	for _, f := range fs {
		if !filterKeys[f.Key] {
			return errInvalidParameter("Invalid filter key: " + f.Key)
		}
		if len(f.Values) == 0 {
			return errInvalidParameter("Filter " + f.Key + " has no values.")
		}
	}
	return nil
}

// matchFilters is true when the secret satisfies every filter. A filter's
// values are alternatives; a value starting with "!" excludes the secrets that
// match the rest of it.
func matchFilters(sec *secret, fs []filter) bool {
	for _, f := range fs {
		var attrs []string
		fold, words := false, false
		switch f.Key {
		case "name":
			attrs = []string{sec.name}
		case "description":
			// The one prefix filter that is not case-sensitive (API_Filter).
			attrs, fold = []string{sec.description}, true
		case "tag-key":
			for k := range sec.tags {
				attrs = append(attrs, k)
			}
		case "tag-value":
			for _, v := range sec.tags {
				attrs = append(attrs, v)
			}
		case "all":
			words = true
			attrs = append(attrs, sec.name, sec.description)
			for k, v := range sec.tags {
				attrs = append(attrs, k, v)
			}
		}
		positive, any := false, false
		for _, v := range f.Values {
			neg := strings.HasPrefix(v, "!")
			v = strings.TrimPrefix(v, "!")
			hit := anyMatch(attrs, v, fold, words)
			if neg && hit {
				return false
			}
			if !neg {
				any = true
				positive = positive || hit
			}
		}
		if any && !positive {
			return false
		}
	}
	return true
}

// anyMatch is true when value is a prefix of one of attrs, ignoring case if
// fold is set. With words it is the "all" match instead.
func anyMatch(attrs []string, value string, fold, words bool) bool {
	if !words {
		for _, a := range attrs {
			if strings.HasPrefix(a, value) || fold && strings.HasPrefix(strings.ToLower(a), strings.ToLower(value)) {
				return true
			}
		}
		return false
	}
	// "all": every word of the value starts a word of some attribute, ignoring case.
	var tokens []string
	for _, a := range attrs {
		tokens = append(tokens, strings.FieldsFunc(strings.ToLower(a), func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsDigit(r)
		})...)
	}
	for _, word := range strings.Fields(strings.ToLower(value)) {
		found := false
		for _, t := range tokens {
			if strings.HasPrefix(t, word) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// ---- tags ----

type tagInput struct {
	SecretId string
	Tags     []tagKV
	TagKeys  []string
}

func (s *Service) tagResource(in tagInput) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.findActive(in.SecretId)
	if err != nil {
		return nil, err
	}
	if len(in.Tags) == 0 {
		return nil, errInvalidParameter("Tags is required.")
	}
	if err := mergeTags(sec.tags, in.Tags); err != nil {
		return nil, err
	}
	return empty{}, nil
}

func (s *Service) untagResource(in tagInput) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.findActive(in.SecretId)
	if err != nil {
		return nil, err
	}
	if len(in.TagKeys) == 0 {
		return nil, errInvalidParameter("TagKeys is required.")
	}
	for _, k := range in.TagKeys {
		delete(sec.tags, k)
	}
	return empty{}, nil
}

// ---- resource policies (evaluated only with IAM enforcement on) ----

type putPolicyInput struct {
	SecretId          string
	ResourcePolicy    string
	BlockPublicPolicy *bool
}

func checkPolicy(policy string) error {
	if policy == "" {
		return errConstraint("resourcePolicy", "Member must have length greater than or equal to 1")
	}
	if len(policy) > maxPolicyBytes {
		return errConstraint("resourcePolicy", "Member must have length less than or equal to 20480")
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(policy), &doc); err != nil || doc == nil {
		return errMalformedPolicy("This resource policy is not valid JSON.")
	}
	return nil
}

func (s *Service) putResourcePolicy(in putPolicyInput) (any, error) {
	if err := checkPolicy(in.ResourcePolicy); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.findActive(in.SecretId)
	if err != nil {
		return nil, err
	}
	sec.policy = in.ResourcePolicy
	return map[string]any{"ARN": sec.arn, "Name": sec.name}, nil
}

func (s *Service) getResourcePolicy(in secretRef) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.find(in.SecretId)
	if err != nil {
		return nil, err
	}
	out := map[string]any{"ARN": sec.arn, "Name": sec.name}
	if sec.policy != "" {
		out["ResourcePolicy"] = sec.policy
	}
	return out, nil
}

func (s *Service) deleteResourcePolicy(in secretRef) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.findActive(in.SecretId)
	if err != nil {
		return nil, err
	}
	sec.policy = ""
	return map[string]any{"ARN": sec.arn, "Name": sec.name}, nil
}

type validatePolicyInput struct {
	SecretId          string
	ResourcePolicy    string
	BlockPublicPolicy *bool
}

// validateResourcePolicy accepts any policy that is a JSON object: the
// emulator has no policy engine to find more to say.
func (s *Service) validateResourcePolicy(in validatePolicyInput) (any, error) {
	if err := checkPolicy(in.ResourcePolicy); err != nil {
		return nil, err
	}
	if in.SecretId != "" {
		s.mu.Lock()
		_, err := s.findActive(in.SecretId)
		s.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}
	return map[string]any{"PolicyValidationPassed": true, "ValidationErrors": []any{}}, nil
}

// ---- rotation: the configuration is stored, nothing is ever rotated ----

type rotateInput struct {
	SecretId           string
	ClientRequestToken string
	RotationLambdaARN  string
	RotationRules      *rotationRules
	RotateImmediately  *bool
}

func (s *Service) rotateSecret(in rotateInput) (any, error) {
	if err := checkToken(in.ClientRequestToken); err != nil {
		return nil, err
	}
	if r := in.RotationRules; r != nil {
		if r.AutomaticallyAfterDays < 0 || r.AutomaticallyAfterDays > 1000 {
			return nil, errConstraint("rotationRules.automaticallyAfterDays", "Member must have value between 1 and 1000")
		}
		if r.AutomaticallyAfterDays > 0 && r.ScheduleExpression != "" {
			return nil, errInvalidParameter("You can't specify both AutomaticallyAfterDays and ScheduleExpression.")
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.findActive(in.SecretId)
	if err != nil {
		return nil, err
	}
	sec.rotationEnabled = true
	if in.RotationLambdaARN != "" {
		sec.rotationLambda = in.RotationLambdaARN
	}
	if in.RotationRules != nil {
		sec.rotationRules = in.RotationRules
		sec.nextRotation = time.Time{}
		if d := in.RotationRules.AutomaticallyAfterDays; d > 0 {
			sec.nextRotation = s.clock.Now().Add(time.Duration(d) * 24 * time.Hour).Truncate(time.Millisecond)
		}
	}
	// No rotation runs and no version is made: the answer names the secret only.
	return map[string]any{"ARN": sec.arn, "Name": sec.name}, nil
}

func (s *Service) cancelRotateSecret(in secretRef) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.findActive(in.SecretId)
	if err != nil {
		return nil, err
	}
	sec.rotationEnabled = false
	sec.nextRotation = time.Time{}
	return map[string]any{"ARN": sec.arn, "Name": sec.name}, nil
}

// ---- GetRandomPassword ----

type randomPasswordInput struct {
	PasswordLength          *int64
	ExcludeCharacters       string
	ExcludeNumbers          bool
	ExcludePunctuation      bool
	ExcludeUppercase        bool
	ExcludeLowercase        bool
	IncludeSpace            bool
	RequireEachIncludedType *bool
}

const (
	lowerChars       = "abcdefghijklmnopqrstuvwxyz"
	upperChars       = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	digitChars       = "0123456789"
	punctuationChars = "!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~"
)

func (s *Service) getRandomPassword(in randomPasswordInput) (any, error) {
	length := int64(32)
	if in.PasswordLength != nil {
		length = *in.PasswordLength
		if length < 1 || length > 4096 {
			return nil, errInvalidParameter("The PasswordLength must be between 1 and 4096.")
		}
	}
	var classes []string
	add := func(skip bool, chars string) {
		if skip {
			return
		}
		kept := strings.Map(func(r rune) rune {
			if strings.ContainsRune(in.ExcludeCharacters, r) {
				return -1
			}
			return r
		}, chars)
		if kept != "" {
			classes = append(classes, kept)
		}
	}
	add(in.ExcludeLowercase, lowerChars)
	add(in.ExcludeUppercase, upperChars)
	add(in.ExcludeNumbers, digitChars)
	add(in.ExcludePunctuation, punctuationChars)
	add(!in.IncludeSpace, " ")
	if len(classes) == 0 {
		return nil, errInvalidParameter("You excluded all of the character types.")
	}
	require := in.RequireEachIncludedType == nil || *in.RequireEachIncludedType
	if require && int(length) < len(classes) {
		return nil, errInvalidParameter("The PasswordLength is too short to include every required character type.")
	}
	all := strings.Join(classes, "")
	pw := make([]byte, 0, length)
	if require {
		for _, c := range classes {
			pw = append(pw, c[randInt(len(c))])
		}
	}
	for int64(len(pw)) < length {
		pw = append(pw, all[randInt(len(all))])
	}
	for i := len(pw) - 1; i > 0; i-- {
		j := randInt(i + 1)
		pw[i], pw[j] = pw[j], pw[i]
	}
	return map[string]string{"RandomPassword": string(pw)}, nil
}
