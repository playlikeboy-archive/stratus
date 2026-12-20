package secretsmanager

import (
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

type tagKV struct {
	Key   string
	Value string
}

type createSecretInput struct {
	Name                        string
	ClientRequestToken          string
	Description                 string
	KmsKeyId                    string
	SecretBinary                []byte
	SecretString                *string
	Tags                        []tagKV
	AddReplicaRegions           []map[string]any
	ForceOverwriteReplicaSecret bool
}

func (s *Service) createSecret(in createSecretInput) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.purgeLocked()
	if len(in.AddReplicaRegions) > 0 {
		return nil, errUnsupported("CreateSecret with AddReplicaRegions (replication)")
	}
	sec, err := s.create(in)
	if err != nil {
		return nil, err
	}
	out := map[string]any{"ARN": sec.arn, "Name": sec.name}
	if v := sec.withStage(stageCurrent); v != nil {
		out["VersionId"] = v.id
	}
	return out, nil
}

// create makes a secret, or recognises the retry of a create that made it.
func (s *Service) create(in createSecretInput) (*secret, error) {
	if in.Name == "" {
		return nil, errConstraint("name", "Member must have length greater than or equal to 1")
	}
	if !namePattern.MatchString(in.Name) {
		return nil, errInvalidParameter("Invalid name. Must be a valid name containing alphanumeric characters, or any of the following: -/_+=.@!")
	}
	if err := checkToken(in.ClientRequestToken); err != nil {
		return nil, err
	}
	if err := checkValue(in.SecretString, in.SecretBinary); err != nil {
		return nil, err
	}
	if len(in.Description) > 2048 {
		return nil, errConstraint("description", "Member must have length less than or equal to 2048")
	}
	tags, err := newTags(in.Tags)
	if err != nil {
		return nil, err
	}
	if existing, ok := s.secrets[in.Name]; ok {
		if !existing.deleted.IsZero() {
			return nil, errInvalidRequest("You can't create this secret because a secret with this name is already scheduled for deletion.")
		}
		// A retry carries the token of the version it created, with its value.
		if v, ok := existing.versions[in.ClientRequestToken]; ok && in.ClientRequestToken != "" && v.sameValue(in.SecretString, in.SecretBinary) {
			return existing, nil
		}
		return nil, errExists("The operation failed because the secret " + in.Name + " already exists.")
	}
	now := s.clock.Now().Truncate(time.Millisecond)
	sec := &secret{
		name: in.Name, arn: s.newARN(in.Name), description: in.Description, kmsKeyID: in.KmsKeyId,
		tags: tags, created: now, changed: now, versions: map[string]*version{},
	}
	if in.SecretString != nil || in.SecretBinary != nil {
		if _, err := s.addVersion(sec, in.ClientRequestToken, in.SecretString, in.SecretBinary, []string{stageCurrent}); err != nil {
			return nil, err
		}
	}
	s.secrets[in.Name] = sec
	return sec, nil
}

func newTags(in []tagKV) (map[string]string, error) {
	tags := map[string]string{}
	return tags, mergeTags(tags, in)
}

// mergeTags adds the tags to dst, those of an existing key replacing it.
func mergeTags(dst map[string]string, in []tagKV) error {
	merged := maps.Clone(dst)
	for _, t := range in {
		if len(t.Key) < 1 || len(t.Key) > 128 {
			return errConstraint("tags.key", "Member must have length between 1 and 128")
		}
		if len(t.Value) > 256 {
			return errConstraint("tags.value", "Member must have length less than or equal to 256")
		}
		if len(t.Key) >= 4 && (t.Key[:4] == "aws:" || t.Key[:4] == "AWS:") {
			return errInvalidParameter("Invalid tag key. Tag keys can't start with the reserved prefix aws:.")
		}
		merged[t.Key] = t.Value
	}
	if len(merged) > maxTags {
		return errInvalidRequest("You can't have more than 50 tags on a secret.")
	}
	clear(dst)
	maps.Copy(dst, merged)
	return nil
}

func tagList(tags map[string]string) []tagKV {
	if len(tags) == 0 {
		return nil
	}
	out := make([]tagKV, 0, len(tags))
	for k, v := range tags {
		out = append(out, tagKV{k, v})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

type secretValue struct {
	ARN           string
	Name          string
	VersionId     string
	SecretString  *string  `json:",omitempty"`
	SecretBinary  []byte   `json:",omitempty"`
	VersionStages []string `json:",omitempty"`
	CreatedDate   float64
}

func valueOf(sec *secret, v *version) secretValue {
	return secretValue{
		ARN: sec.arn, Name: sec.name, VersionId: v.id, SecretString: v.str, SecretBinary: v.bin,
		VersionStages: v.stages, CreatedDate: epoch(v.created),
	}
}

type getSecretValueInput struct {
	SecretId     string
	VersionId    string
	VersionStage string
}

func (s *Service) getSecretValue(in getSecretValueInput) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.findActive(in.SecretId)
	if err != nil {
		return nil, err
	}
	v, err := s.pick(sec, in)
	if err != nil {
		return nil, err
	}
	s.touch(sec, v)
	return valueOf(sec, v), nil
}

// pick selects the version a read asks for; with neither id nor stage, the
// AWSCURRENT one.
func (s *Service) pick(sec *secret, in getSecretValueInput) (*version, error) {
	if in.VersionId != "" && (len(in.VersionId) < 32 || len(in.VersionId) > 64) {
		return nil, errConstraint("versionId", "Member must have length between 32 and 64")
	}
	if in.VersionStage != "" && !stagePattern.MatchString(in.VersionStage) {
		return nil, errConstraint("versionStage", "Member must have length between 1 and 256")
	}
	stage := in.VersionStage
	if stage == "" && in.VersionId == "" {
		stage = stageCurrent
	}
	var v *version
	switch {
	case in.VersionId != "":
		v = sec.versions[in.VersionId]
		if v == nil {
			return nil, errNotFound("Secrets Manager can't find the specified secret value for VersionId: " + in.VersionId)
		}
		if stage != "" && !v.has(stage) {
			return nil, errNotFound("Secrets Manager can't find the specified secret value for VersionId: " + in.VersionId + " and staging label: " + stage)
		}
	default:
		v = sec.withStage(stage)
		if v == nil {
			return nil, errNotFound("Secrets Manager can't find the specified secret value for staging label: " + stage)
		}
	}
	return v, nil
}

func (s *Service) touch(sec *secret, v *version) {
	day := today(s.clock.Now())
	sec.accessed = day
	v.accessed = day
}

type putSecretValueInput struct {
	SecretId           string
	ClientRequestToken string
	SecretBinary       []byte
	SecretString       *string
	VersionStages      []string
	RotationToken      string
}

func (s *Service) putSecretValue(in putSecretValueInput) (any, error) {
	if err := checkToken(in.ClientRequestToken); err != nil {
		return nil, err
	}
	if in.SecretString == nil && in.SecretBinary == nil {
		return nil, errInvalidRequest("You must provide either SecretString or SecretBinary.")
	}
	if err := checkValue(in.SecretString, in.SecretBinary); err != nil {
		return nil, err
	}
	stages := in.VersionStages
	if len(stages) == 0 {
		stages = []string{stageCurrent}
	}
	for _, st := range stages {
		if !stagePattern.MatchString(st) {
			return nil, errConstraint("versionStages", "Member must have length between 1 and 256")
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.findActive(in.SecretId)
	if err != nil {
		return nil, err
	}
	v, err := s.addVersion(sec, in.ClientRequestToken, in.SecretString, in.SecretBinary, stages)
	if err != nil {
		return nil, err
	}
	return map[string]any{"ARN": sec.arn, "Name": sec.name, "VersionId": v.id, "VersionStages": v.stages}, nil
}

type updateSecretInput struct {
	SecretId           string
	ClientRequestToken string
	Description        *string
	KmsKeyId           *string
	SecretBinary       []byte
	SecretString       *string
}

func (s *Service) updateSecret(in updateSecretInput) (any, error) {
	if err := checkToken(in.ClientRequestToken); err != nil {
		return nil, err
	}
	if err := checkValue(in.SecretString, in.SecretBinary); err != nil {
		return nil, err
	}
	if in.Description != nil && len(*in.Description) > 2048 {
		return nil, errConstraint("description", "Member must have length less than or equal to 2048")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.findActive(in.SecretId)
	if err != nil {
		return nil, err
	}
	out := map[string]any{"ARN": sec.arn, "Name": sec.name}
	if in.SecretString != nil || in.SecretBinary != nil {
		v, err := s.addVersion(sec, in.ClientRequestToken, in.SecretString, in.SecretBinary, []string{stageCurrent})
		if err != nil {
			return nil, err
		}
		out["VersionId"] = v.id
	}
	if in.Description != nil {
		sec.description = *in.Description
	}
	if in.KmsKeyId != nil {
		sec.kmsKeyID = *in.KmsKeyId
	}
	sec.changed = s.clock.Now().Truncate(time.Millisecond)
	return out, nil
}

// secretInfo is DescribeSecret's answer and, with SecretVersionsToStages in
// place of VersionIdsToStages, an entry of ListSecrets.
type secretInfo struct {
	ARN                    string
	Name                   string
	Description            string              `json:",omitempty"`
	KmsKeyId               string              `json:",omitempty"`
	RotationEnabled        *bool               `json:",omitempty"`
	RotationLambdaARN      string              `json:",omitempty"`
	RotationRules          *rotationRules      `json:",omitempty"`
	LastRotatedDate        *float64            `json:",omitempty"`
	LastChangedDate        *float64            `json:",omitempty"`
	LastAccessedDate       *float64            `json:",omitempty"`
	DeletedDate            *float64            `json:",omitempty"`
	NextRotationDate       *float64            `json:",omitempty"`
	Tags                   []tagKV             `json:",omitempty"`
	VersionIdsToStages     map[string][]string `json:",omitempty"`
	SecretVersionsToStages map[string][]string `json:",omitempty"`
	CreatedDate            float64
}

func (sec *secret) info(list bool) secretInfo {
	i := secretInfo{
		ARN: sec.arn, Name: sec.name, Description: sec.description, KmsKeyId: sec.kmsKeyID,
		RotationLambdaARN: sec.rotationLambda, RotationRules: sec.rotationRules,
		LastRotatedDate: epochPtr(sec.lastRotated), LastChangedDate: epochPtr(sec.changed),
		LastAccessedDate: epochPtr(sec.accessed), DeletedDate: epochPtr(sec.deleted),
		NextRotationDate: epochPtr(sec.nextRotation), Tags: tagList(sec.tags), CreatedDate: epoch(sec.created),
	}
	if sec.rotationEnabled {
		t := true
		i.RotationEnabled = &t
	}
	stages := map[string][]string{}
	for id, v := range sec.versions {
		if len(v.stages) > 0 {
			stages[id] = v.stages
		}
	}
	if len(stages) > 0 {
		if list {
			i.SecretVersionsToStages = stages
		} else {
			i.VersionIdsToStages = stages
		}
	}
	return i
}

type secretRef struct {
	SecretId string
}

func (s *Service) describeSecret(in secretRef) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.find(in.SecretId)
	if err != nil {
		return nil, err
	}
	return sec.info(false), nil
}

type listSecretsInput struct {
	Filters                []filter
	IncludePlannedDeletion bool
	MaxResults             *int
	NextToken              string
	SortBy                 string
	SortOrder              string
}

// listSortKey is the key ListSecrets orders by: the SortBy attribute, then
// the name, so that keys are unique and a NextToken names one position.
func listSortKey(sortBy string) func(*secret) string {
	stamp := func(t time.Time) string {
		if t.IsZero() {
			return fmt.Sprintf("%020d", 0)
		}
		return fmt.Sprintf("%020d", t.UnixNano())
	}
	switch sortBy {
	case "name":
		return func(x *secret) string { return x.name }
	case "last-accessed-date":
		return func(x *secret) string { return stamp(x.accessed) + "\x00" + x.name }
	case "last-changed-date":
		return func(x *secret) string { return stamp(x.changed) + "\x00" + x.name }
	default: // created-date, the default
		return func(x *secret) string { return stamp(x.created) + "\x00" + x.name }
	}
}

func (s *Service) listSecrets(in listSecretsInput) (any, error) {
	max := 100
	if in.MaxResults != nil {
		max = *in.MaxResults
		if max < 1 || max > 100 {
			return nil, errConstraint("maxResults", "Member must have value between 1 and 100")
		}
	}
	if in.SortOrder != "" && in.SortOrder != "asc" && in.SortOrder != "desc" {
		return nil, errConstraint("sortOrder", "Member must satisfy enum value set: [asc, desc]")
	}
	switch in.SortBy {
	case "", "created-date", "last-accessed-date", "last-changed-date", "name":
	default:
		return nil, errConstraint("sortBy", "Member must satisfy enum value set: [created-date, last-accessed-date, last-changed-date, name]")
	}
	if err := validateFilters(in.Filters); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.purgeLocked()
	var secs []*secret
	for _, sec := range s.secrets {
		if !sec.deleted.IsZero() && !in.IncludePlannedDeletion {
			continue
		}
		if matchFilters(sec, in.Filters) {
			secs = append(secs, sec)
		}
	}
	// The token carries the ordering it was made for, so that one handed back
	// with another SortBy or SortOrder is refused rather than misread.
	order := in.SortBy
	if order == "" {
		order = "created-date"
	}
	order += "/" + in.SortOrder
	token := ""
	if in.NextToken != "" {
		raw, err := base64.RawURLEncoding.DecodeString(in.NextToken)
		if err != nil {
			return nil, errInvalidToken()
		}
		var ok bool
		if token, ok = strings.CutPrefix(string(raw), order+"\x00"); !ok {
			return nil, errInvalidToken()
		}
		token = base64.RawURLEncoding.EncodeToString([]byte(token))
	}
	page, next, err := pageBy(secs, listSortKey(in.SortBy), in.SortOrder == "desc", max, token)
	if err != nil {
		return nil, err
	}
	if next != "" {
		raw, _ := base64.RawURLEncoding.DecodeString(next)
		next = base64.RawURLEncoding.EncodeToString(append([]byte(order+"\x00"), raw...))
	}
	list := make([]secretInfo, len(page))
	for i, sec := range page {
		list[i] = sec.info(true)
	}
	out := map[string]any{"SecretList": list}
	if next != "" {
		out["NextToken"] = next
	}
	return out, nil
}

type deleteSecretInput struct {
	SecretId                   string
	RecoveryWindowInDays       *int64
	ForceDeleteWithoutRecovery bool
}

func (s *Service) deleteSecret(in deleteSecretInput) (any, error) {
	if in.ForceDeleteWithoutRecovery && in.RecoveryWindowInDays != nil {
		return nil, errInvalidParameter("You can't use ForceDeleteWithoutRecovery in conjunction with RecoveryWindowInDays.")
	}
	days := int64(defaultRecoveryDays)
	if in.RecoveryWindowInDays != nil {
		days = *in.RecoveryWindowInDays
		if days < minRecoveryDays || days > maxRecoveryDays {
			return nil, errInvalidParameter("The RecoveryWindowInDays value must be between 7 and 30 days (inclusive).")
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.find(in.SecretId)
	now := s.clock.Now().Truncate(time.Millisecond)
	if err != nil {
		// A forced delete of a secret that is not there succeeds: "If you
		// forcibly delete an already deleted or nonexistent secret, the
		// operation does not return ResourceNotFoundException."
		var ae *awsapi.Error
		if in.ForceDeleteWithoutRecovery && errors.As(err, &ae) && ae.Code == "ResourceNotFoundException" {
			arn, name := s.missingRef(in.SecretId)
			return map[string]any{"ARN": arn, "Name": name, "DeletionDate": epoch(now)}, nil
		}
		return nil, err
	}
	if in.ForceDeleteWithoutRecovery {
		delete(s.secrets, sec.name)
		return map[string]any{"ARN": sec.arn, "Name": sec.name, "DeletionDate": epoch(now)}, nil
	}
	if sec.deleted.IsZero() {
		sec.deleted = now.Add(time.Duration(days) * 24 * time.Hour)
	}
	return map[string]any{"ARN": sec.arn, "Name": sec.name, "DeletionDate": epoch(sec.deleted)}, nil
}

// missingRef is the ARN and name a forced DeleteSecret reports for a secret
// that does not exist: an ARN is echoed and its name taken from it, a name
// gets an ARN of the form a new secret of that name would have.
func (s *Service) missingRef(id string) (arn, name string) {
	if !strings.HasPrefix(id, "arn:") {
		return s.newARN(id), id
	}
	name = id
	if i := strings.Index(id, ":secret:"); i >= 0 {
		name = id[i+len(":secret:"):]
	}
	if arnSuffix.MatchString(name) {
		name = name[:len(name)-7]
	}
	return id, name
}

func (s *Service) restoreSecret(in secretRef) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.find(in.SecretId)
	if err != nil {
		return nil, err
	}
	sec.deleted = time.Time{}
	return map[string]any{"ARN": sec.arn, "Name": sec.name}, nil
}

type batchGetInput struct {
	SecretIdList []string
	Filters      []filter
	MaxResults   *int
	NextToken    string
}

type batchError struct {
	SecretId  string
	ErrorCode string
	Message   string
}

func (s *Service) batchGetSecretValue(in batchGetInput) (any, error) {
	if len(in.SecretIdList) > 0 && len(in.Filters) > 0 {
		return nil, errInvalidParameter("You can't specify both SecretIdList and Filters.")
	}
	if len(in.SecretIdList) == 0 && len(in.Filters) == 0 {
		return nil, errInvalidParameter("You must specify either SecretIdList or Filters.")
	}
	if len(in.SecretIdList) > 20 {
		return nil, errConstraint("secretIdList", "Member must have length less than or equal to 20")
	}
	max := 20
	if in.MaxResults != nil {
		max = *in.MaxResults
		if max < 1 || max > 20 {
			return nil, errConstraint("maxResults", "Member must have value between 1 and 20")
		}
	}
	if err := validateFilters(in.Filters); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	values := []secretValue{}
	var failures []batchError
	out := map[string]any{}
	if len(in.SecretIdList) > 0 {
		for _, id := range in.SecretIdList {
			sec, err := s.findActive(id)
			if err == nil {
				var v *version
				if v = sec.withStage(stageCurrent); v == nil {
					err = errNotFound("Secrets Manager can't find the specified secret value for staging label: " + stageCurrent)
				}
				if err == nil {
					s.touch(sec, v)
					values = append(values, valueOf(sec, v))
					continue
				}
			}
			failures = append(failures, batchFailure(id, err))
		}
	} else {
		var secs []*secret
		for _, sec := range s.secrets {
			if sec.deleted.IsZero() && matchFilters(sec, in.Filters) && sec.withStage(stageCurrent) != nil {
				secs = append(secs, sec)
			}
		}
		page, next, err := pageBy(secs, func(x *secret) string { return x.name }, false, max, in.NextToken)
		if err != nil {
			return nil, err
		}
		for _, sec := range page {
			v := sec.withStage(stageCurrent)
			s.touch(sec, v)
			values = append(values, valueOf(sec, v))
		}
		if next != "" {
			out["NextToken"] = next
		}
	}
	out["SecretValues"] = values
	if len(failures) > 0 {
		out["Errors"] = failures
	}
	return out, nil
}

func batchFailure(id string, err error) batchError {
	var apiErr *awsapi.Error
	if errors.As(err, &apiErr) {
		return batchError{SecretId: id, ErrorCode: apiErr.Code, Message: apiErr.Message}
	}
	return batchError{SecretId: id, ErrorCode: "InternalFailure", Message: err.Error()}
}
