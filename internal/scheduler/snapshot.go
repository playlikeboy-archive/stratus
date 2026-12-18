package scheduler

import (
	"encoding/json"
	"fmt"
	"maps"
	"time"
)

// snapshotFormat is the version of what Snapshot writes. Restore reads only
// this one: a state written by another version is refused, never half read.
const snapshotFormat = 1

type snapshot struct {
	Format int             `json:"format"`
	Groups []groupSnapshot `json:"groups"`
}

type groupSnapshot struct {
	Name      string             `json:"name"`
	Created   time.Time          `json:"created"`
	Modified  time.Time          `json:"modified"`
	Tags      map[string]string  `json:"tags,omitempty"`
	Schedules []scheduleSnapshot `json:"schedules,omitempty"`
}

type scheduleSnapshot struct {
	Name     string    `json:"name"`
	Spec     Spec      `json:"spec"`
	Created  time.Time `json:"created"`
	Modified time.Time `json:"modified"`
	Next     time.Time `json:"next,omitzero"`
	Done     bool      `json:"done,omitempty"`
}

// Snapshot returns every group with its schedules. keep says which groups,
// by name, to include; nil includes every one.
func (s *Service) Snapshot(keep func(name string) bool) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := snapshot{Format: snapshotFormat, Groups: []groupSnapshot{}}
	for _, g := range sortedGroups(s.groups) {
		if keep != nil && !keep(g.name) {
			continue
		}
		gs := groupSnapshot{Name: g.name, Created: g.created, Modified: g.modified, Tags: maps.Clone(g.tags)}
		for _, sc := range sortedSchedules(g.entries) {
			gs.Schedules = append(gs.Schedules, scheduleSnapshot{
				Name: sc.name, Spec: sc.spec, Created: sc.created, Modified: sc.modified, Next: sc.next, Done: sc.done,
			})
		}
		snap.Groups = append(snap.Groups, gs)
	}
	return json.Marshal(snap)
}

// Restore replaces every group and schedule with those of a snapshot. keep
// says which groups to bring back; nil brings every one. The default group
// exists afterwards in any case.
func (s *Service) Restore(data []byte, keep func(name string) bool) error {
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("reading the EventBridge Scheduler state: %w", err)
	}
	if snap.Format != snapshotFormat {
		return fmt.Errorf("the EventBridge Scheduler state is in format %d; this stratus reads format %d", snap.Format, snapshotFormat)
	}
	groups := s.initialGroups()
	for _, gs := range snap.Groups {
		if keep != nil && !keep(gs.Name) {
			continue
		}
		g := s.newGroup(gs.Name, gs.Created)
		g.modified = gs.Modified
		maps.Copy(g.tags, gs.Tags)
		for _, ss := range gs.Schedules {
			spec := ss.Spec
			parsed, at, err := compile(&spec)
			if err != nil {
				return fmt.Errorf("the EventBridge Scheduler state: schedule %s/%s: %w", gs.Name, ss.Name, err)
			}
			g.entries[ss.Name] = &schedule{
				name: ss.Name, group: gs.Name, arn: s.scheduleARN(gs.Name, ss.Name), spec: spec, parsed: parsed,
				at: at, created: ss.Created, modified: ss.Modified, next: ss.Next, done: ss.Done,
			}
		}
		groups[g.name] = g
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.groups = groups
	return nil
}
