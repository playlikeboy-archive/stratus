package ssm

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
	Format     int                 `json:"format"`
	Parameters []parameterSnapshot `json:"parameters"`
}

type parameterSnapshot struct {
	Name     string            `json:"name"`
	Tags     map[string]string `json:"tags,omitempty"`
	Versions []versionSnapshot `json:"versions"`
}

type versionSnapshot struct {
	Version        int64     `json:"version"`
	Value          string    `json:"value"`
	Type           string    `json:"type"`
	KeyID          string    `json:"keyId,omitempty"`
	Description    string    `json:"description,omitempty"`
	AllowedPattern string    `json:"allowedPattern,omitempty"`
	Tier           string    `json:"tier"`
	DataType       string    `json:"dataType"`
	Policies       string    `json:"policies,omitempty"`
	Modified       time.Time `json:"modified"`
	Labels         []string  `json:"labels,omitempty"`
}

// Snapshot returns every parameter with its versions, for Restore to bring
// back in another emulator. keep says which parameters, by name, to include;
// nil includes every one.
func (s *Service) Snapshot(keep func(name string) bool) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := snapshot{Format: snapshotFormat, Parameters: []parameterSnapshot{}}
	for name, p := range s.params {
		if keep != nil && !keep(name) {
			continue
		}
		ps := parameterSnapshot{Name: p.name, Tags: maps.Clone(p.tags), Versions: make([]versionSnapshot, len(p.versions))}
		for i, v := range p.versions {
			ps.Versions[i] = versionSnapshot{
				Version: v.version, Value: v.value, Type: v.typ, KeyID: v.keyID, Description: v.description,
				AllowedPattern: v.allowedPattern, Tier: v.tier, DataType: v.dataType, Policies: v.policies,
				Modified: v.modified, Labels: v.labels,
			}
		}
		snap.Parameters = append(snap.Parameters, ps)
	}
	sort.Slice(snap.Parameters, func(i, j int) bool { return snap.Parameters[i].Name < snap.Parameters[j].Name })
	return json.Marshal(snap)
}

// Restore replaces every parameter with those of a snapshot. keep says which
// parameters of the snapshot, by name, to bring back; nil brings every one.
func (s *Service) Restore(data []byte, keep func(name string) bool) error {
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("reading the SSM state: %w", err)
	}
	if snap.Format != snapshotFormat {
		return fmt.Errorf("the SSM state is in format %d; this stratus reads format %d", snap.Format, snapshotFormat)
	}
	params := make(map[string]*parameter, len(snap.Parameters))
	for _, ps := range snap.Parameters {
		if keep != nil && !keep(ps.Name) {
			continue
		}
		if len(ps.Versions) == 0 {
			return fmt.Errorf("ssm parameter %q: it has no versions", ps.Name)
		}
		p := &parameter{name: ps.Name, tags: maps.Clone(ps.Tags)}
		if p.tags == nil {
			p.tags = map[string]string{}
		}
		for _, vs := range ps.Versions {
			p.versions = append(p.versions, &pversion{
				version: vs.Version, value: vs.Value, typ: vs.Type, keyID: vs.KeyID, description: vs.Description,
				allowedPattern: vs.AllowedPattern, tier: vs.Tier, dataType: vs.DataType, policies: vs.Policies,
				modified: vs.Modified, labels: vs.Labels,
			})
		}
		params[ps.Name] = p
	}
	s.mu.Lock()
	s.params = params
	s.mu.Unlock()
	return nil
}
