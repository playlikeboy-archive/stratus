package secretsmanager

import (
	"encoding/json"
	"fmt"
	"maps"
	"sort"
	"time"
)

// snapshotFormat is the version of what Snapshot writes. Restore reads only
// this one: a state written by another version is refused, never half read.
const snapshotFormat = 1

type snapshot struct {
	Format  int              `json:"format"`
	Secrets []secretSnapshot `json:"secrets"`
}

type secretSnapshot struct {
	Name            string            `json:"name"`
	ARN             string            `json:"arn"`
	Description     string            `json:"description,omitempty"`
	KmsKeyID        string            `json:"kmsKeyId,omitempty"`
	Tags            map[string]string `json:"tags,omitempty"`
	Created         time.Time         `json:"created"`
	Changed         time.Time         `json:"changed"`
	Accessed        time.Time         `json:"accessed,omitzero"`
	Deleted         time.Time         `json:"deleted,omitzero"`
	Policy          string            `json:"policy,omitempty"`
	RotationEnabled bool              `json:"rotationEnabled,omitempty"`
	RotationLambda  string            `json:"rotationLambda,omitempty"`
	RotationRules   *rotationRules    `json:"rotationRules,omitempty"`
	LastRotated     time.Time         `json:"lastRotated,omitzero"`
	NextRotation    time.Time         `json:"nextRotation,omitzero"`
	Versions        []versionSnapshot `json:"versions"`
}

type versionSnapshot struct {
	ID       string    `json:"id"`
	String   *string   `json:"string,omitempty"`
	Binary   []byte    `json:"binary,omitempty"`
	Stages   []string  `json:"stages,omitempty"`
	Created  time.Time `json:"created"`
	Accessed time.Time `json:"accessed,omitzero"`
}

// Snapshot returns every secret with its versions, for Restore to bring back
// in another emulator. keep says which secrets, by name, to include; nil
// includes every one.
func (s *Service) Snapshot(keep func(name string) bool) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := snapshot{Format: snapshotFormat, Secrets: []secretSnapshot{}}
	for name, sec := range s.secrets {
		if keep != nil && !keep(name) {
			continue
		}
		ss := secretSnapshot{
			Name: sec.name, ARN: sec.arn, Description: sec.description, KmsKeyID: sec.kmsKeyID,
			Tags: maps.Clone(sec.tags), Created: sec.created, Changed: sec.changed, Accessed: sec.accessed,
			Deleted: sec.deleted, Policy: sec.policy, RotationEnabled: sec.rotationEnabled,
			RotationLambda: sec.rotationLambda, RotationRules: sec.rotationRules,
			LastRotated: sec.lastRotated, NextRotation: sec.nextRotation,
			Versions: []versionSnapshot{},
		}
		for _, v := range sec.sortedVersions() {
			ss.Versions = append(ss.Versions, versionSnapshot{
				ID: v.id, String: v.str, Binary: v.bin, Stages: v.stages, Created: v.created, Accessed: v.accessed,
			})
		}
		snap.Secrets = append(snap.Secrets, ss)
	}
	sort.Slice(snap.Secrets, func(i, j int) bool { return snap.Secrets[i].Name < snap.Secrets[j].Name })
	return json.Marshal(snap)
}

// Restore replaces every secret with those of a snapshot. keep says which
// secrets of the snapshot, by name, to bring back; nil brings every one.
func (s *Service) Restore(data []byte, keep func(name string) bool) error {
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("reading the Secrets Manager state: %w", err)
	}
	if snap.Format != snapshotFormat {
		return fmt.Errorf("the Secrets Manager state is in format %d; this stratus reads format %d", snap.Format, snapshotFormat)
	}
	secrets := make(map[string]*secret, len(snap.Secrets))
	for _, ss := range snap.Secrets {
		if keep != nil && !keep(ss.Name) {
			continue
		}
		sec := &secret{
			name: ss.Name, arn: ss.ARN, description: ss.Description, kmsKeyID: ss.KmsKeyID,
			tags: maps.Clone(ss.Tags), created: ss.Created, changed: ss.Changed, accessed: ss.Accessed,
			deleted: ss.Deleted, policy: ss.Policy, rotationEnabled: ss.RotationEnabled,
			rotationLambda: ss.RotationLambda, rotationRules: ss.RotationRules,
			lastRotated: ss.LastRotated, nextRotation: ss.NextRotation,
			versions: make(map[string]*version, len(ss.Versions)),
		}
		if sec.tags == nil {
			sec.tags = map[string]string{}
		}
		for _, vs := range ss.Versions {
			sec.versions[vs.ID] = &version{
				id: vs.ID, str: vs.String, bin: vs.Binary, stages: vs.Stages, created: vs.Created, accessed: vs.Accessed,
			}
		}
		secrets[ss.Name] = sec
	}
	s.mu.Lock()
	s.secrets = secrets
	s.mu.Unlock()
	return nil
}
