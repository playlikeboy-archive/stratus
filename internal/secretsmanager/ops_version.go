package secretsmanager

import (
	"strconv"
)

type listVersionsInput struct {
	SecretId          string
	IncludeDeprecated bool
	MaxResults        *int
	NextToken         string
}

type versionInfo struct {
	VersionId        string
	VersionStages    []string `json:",omitempty"`
	LastAccessedDate *float64 `json:",omitempty"`
	CreatedDate      float64
}

func (s *Service) listSecretVersionIds(in listVersionsInput) (any, error) {
	max := 100
	if in.MaxResults != nil {
		max = *in.MaxResults
		if max < 1 || max > 100 {
			return nil, errConstraint("maxResults", "Member must have value between 1 and 100")
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.find(in.SecretId)
	if err != nil {
		return nil, err
	}
	var vs []*version
	for _, v := range sec.versions {
		if len(v.stages) > 0 || in.IncludeDeprecated {
			vs = append(vs, v)
		}
	}
	// Oldest first: the key is the creation time, then the id.
	key := func(v *version) string { return strconv.FormatInt(v.created.UnixNano()+1<<62, 10) + v.id }
	page, next, err := pageBy(vs, key, false, max, in.NextToken)
	if err != nil {
		return nil, err
	}
	list := make([]versionInfo, len(page))
	for i, v := range page {
		list[i] = versionInfo{VersionId: v.id, VersionStages: v.stages, LastAccessedDate: epochPtr(v.accessed), CreatedDate: epoch(v.created)}
	}
	out := map[string]any{"ARN": sec.arn, "Name": sec.name, "Versions": list}
	if next != "" {
		out["NextToken"] = next
	}
	return out, nil
}

type updateStageInput struct {
	SecretId            string
	VersionStage        string
	RemoveFromVersionId string
	MoveToVersionId     string
}

func (s *Service) updateSecretVersionStage(in updateStageInput) (any, error) {
	if in.VersionStage == "" || len(in.VersionStage) > 256 {
		return nil, errConstraint("versionStage", "Member must have length between 1 and 256")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, err := s.findActive(in.SecretId)
	if err != nil {
		return nil, err
	}
	holder := sec.withStage(in.VersionStage)
	if in.RemoveFromVersionId != "" {
		from := sec.versions[in.RemoveFromVersionId]
		if from == nil {
			return nil, errNotFound("Secrets Manager can't find the specified secret value for VersionId: " + in.RemoveFromVersionId)
		}
		if !from.has(in.VersionStage) {
			return nil, errInvalidParameter("VersionStage " + in.VersionStage + " is not attached to version " + in.RemoveFromVersionId + ".")
		}
	}
	var to *version
	if in.MoveToVersionId != "" {
		if to = sec.versions[in.MoveToVersionId]; to == nil {
			return nil, errNotFound("Secrets Manager can't find the specified secret value for VersionId: " + in.MoveToVersionId)
		}
	}
	if holder != nil && holder != to && in.RemoveFromVersionId != holder.id {
		return nil, errInvalidParameter("The staging label " + in.VersionStage + " is currently attached to version " + holder.id +
			", so you must explicitly reference that version in RemoveFromVersionId.")
	}
	// Moving a stage takes it off the version that holds it, which hands
	// AWSPREVIOUS on when the stage is AWSCURRENT; removing it alone just drops it.
	if to != nil {
		sec.setStage(in.VersionStage, to)
	} else if in.RemoveFromVersionId != "" {
		sec.versions[in.RemoveFromVersionId].remove(in.VersionStage)
	}
	sec.changed = s.clock.Now()
	sec.prune()
	return map[string]any{"ARN": sec.arn, "Name": sec.name}, nil
}
