package events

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
	Format int           `json:"format"`
	Buses  []busSnapshot `json:"buses"`
}

type busSnapshot struct {
	Name        string            `json:"name"`
	Description string            `json:"description,omitempty"`
	Created     time.Time         `json:"created"`
	Modified    time.Time         `json:"modified"`
	Policy      *policy           `json:"policy,omitempty"`
	Tags        map[string]string `json:"tags,omitempty"`
	Rules       []ruleSnapshot    `json:"rules,omitempty"`
}

type ruleSnapshot struct {
	Name        string            `json:"name"`
	Description string            `json:"description,omitempty"`
	Pattern     string            `json:"pattern,omitempty"`
	Schedule    string            `json:"schedule,omitempty"`
	State       string            `json:"state"`
	RoleARN     string            `json:"roleArn,omitempty"`
	ManagedBy   string            `json:"managedBy,omitempty"`
	Tags        map[string]string `json:"tags,omitempty"`
	Targets     []Target          `json:"targets,omitempty"`
	Next        time.Time         `json:"next,omitzero"`
}

// Snapshot returns every bus with its rules and targets, for Restore to
// bring back in another emulator. keep says which buses, by name, to
// include; nil includes every one.
func (s *Service) Snapshot(keep func(name string) bool) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := snapshot{Format: snapshotFormat, Buses: []busSnapshot{}}
	for _, b := range sortedBuses(s.buses) {
		if keep != nil && !keep(b.name) {
			continue
		}
		bs := busSnapshot{
			Name: b.name, Description: b.description, Created: b.created, Modified: b.modified,
			Policy: b.policy, Tags: maps.Clone(b.tags),
		}
		for _, r := range sortedRules(b.rules) {
			bs.Rules = append(bs.Rules, ruleSnapshot{
				Name: r.name, Description: r.description, Pattern: r.pattern, Schedule: r.schedule, State: r.state,
				RoleARN: r.roleARN, ManagedBy: r.managedBy, Tags: maps.Clone(r.tags),
				Targets: append([]Target(nil), r.targets...), Next: r.next,
			})
		}
		snap.Buses = append(snap.Buses, bs)
	}
	return json.Marshal(snap)
}

// Restore replaces every bus with those of a snapshot. keep says which buses
// of the snapshot, by name, to bring back; nil brings every one. The default
// bus exists afterwards in any case.
func (s *Service) Restore(data []byte, keep func(name string) bool) error {
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("reading the EventBridge state: %w", err)
	}
	if snap.Format != snapshotFormat {
		return fmt.Errorf("the EventBridge state is in format %d; this stratus reads format %d", snap.Format, snapshotFormat)
	}
	buses := s.initialBuses()
	for _, bs := range snap.Buses {
		if keep != nil && !keep(bs.Name) {
			continue
		}
		b := s.newBus(bs.Name, bs.Created)
		b.description, b.modified, b.policy = bs.Description, bs.Modified, bs.Policy
		maps.Copy(b.tags, bs.Tags)
		for _, rs := range bs.Rules {
			r := &rule{
				name: rs.Name, arn: s.RuleARN(bs.Name, rs.Name), bus: bs.Name, description: rs.Description,
				pattern: rs.Pattern, schedule: rs.Schedule, state: rs.State, roleARN: rs.RoleARN,
				managedBy: rs.ManagedBy, tags: maps.Clone(rs.Tags), targets: rs.Targets, next: rs.Next,
			}
			if r.tags == nil {
				r.tags = map[string]string{}
			}
			if r.pattern != "" {
				p, err := compilePattern(r.pattern)
				if err != nil {
					return fmt.Errorf("the EventBridge state: rule %s: %w", r.arn, err)
				}
				r.compiled = p
			}
			if r.schedule != "" {
				sched, err := parseRuleSchedule(r.schedule)
				if err != nil {
					return fmt.Errorf("the EventBridge state: rule %s: %w", r.arn, err)
				}
				r.sched = sched
			}
			b.rules[r.name] = r
		}
		buses[b.name] = b
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buses = buses
	return nil
}
