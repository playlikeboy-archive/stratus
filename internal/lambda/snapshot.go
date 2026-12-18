package lambda

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"time"
)

// snapshotFormat is the version of what Snapshot writes. Restore reads only
// this one: a state written by another version is refused, never half read.
const snapshotFormat = 1

type snapshot struct {
	Format    int                `json:"format"`
	Functions []functionSnapshot `json:"functions"`
	Mappings  []*mapping         `json:"mappings,omitempty"`
}

type functionSnapshot struct {
	Name          string                        `json:"name"`
	Created       time.Time                     `json:"created"`
	Latest        *version                      `json:"latest"`
	Versions      []*version                    `json:"versions,omitempty"`
	NextVersion   int                           `json:"nextVersion"`
	Aliases       []*alias                      `json:"aliases,omitempty"`
	Policy        []statement                   `json:"policy,omitempty"`
	PolicyRev     string                        `json:"policyRev,omitempty"`
	Reserved      *int                          `json:"reserved,omitempty"`
	InvokeConfigs map[string]*eventInvokeConfig `json:"invokeConfigs,omitempty"`
	URLs          map[string]*urlConfig         `json:"urls,omitempty"`
	Tags          map[string]string             `json:"tags,omitempty"`
}

// Snapshot returns every function, with its versions, aliases and
// configuration, and the event source mappings of those functions with
// their checkpoints, for Restore to bring back in another emulator. The
// code stays in the files of the service's directory. keep says which
// functions, by name, to include; nil includes every one.
func (s *Service) Snapshot(keep func(name string) bool) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := snapshot{Format: snapshotFormat, Functions: []functionSnapshot{}}
	for _, name := range slices.Sorted(maps.Keys(s.functions)) {
		if keep != nil && !keep(name) {
			continue
		}
		f := s.functions[name]
		fs := functionSnapshot{
			Name: f.name, Created: f.created, Latest: f.latest, Versions: f.versions, NextVersion: f.nextVersion,
			Policy: f.policy, PolicyRev: f.policyRev, Reserved: f.reserved, InvokeConfigs: f.invokeConfigs,
			URLs: f.urls, Tags: f.tags,
		}
		for _, n := range slices.Sorted(maps.Keys(f.aliases)) {
			fs.Aliases = append(fs.Aliases, f.aliases[n])
		}
		snap.Functions = append(snap.Functions, fs)
	}
	for _, id := range slices.Sorted(maps.Keys(s.mappings)) {
		m := s.mappings[id]
		if keep == nil || keep(m.FunctionName) {
			snap.Mappings = append(snap.Mappings, m)
		}
	}
	return json.Marshal(snap)
}

// Restore replaces every function and mapping with those of a snapshot,
// and starts the pollers of the enabled mappings. keep says which
// functions of the snapshot, by name, to bring back; nil brings every one.
// A function whose code file is gone is dropped with a warning.
func (s *Service) Restore(data []byte, keep func(name string) bool) error {
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("reading the Lambda state: %w", err)
	}
	if snap.Format != snapshotFormat {
		return fmt.Errorf("the Lambda state is in format %d; this stratus reads format %d", snap.Format, snapshotFormat)
	}
	functions := map[string]*function{}
	for _, fs := range snap.Functions {
		if (keep != nil && !keep(fs.Name)) || fs.Latest == nil {
			continue
		}
		if missing := s.missingCode(fs); missing != "" {
			slog.Warn("the code of a function is gone; the function is dropped", "function", fs.Name, "file", missing)
			continue
		}
		f := &function{
			name: fs.Name, arn: s.functionARN(fs.Name), created: fs.Created, latest: fs.Latest,
			versions: fs.Versions, nextVersion: max(fs.NextVersion, 1), aliases: map[string]*alias{},
			policy: fs.Policy, policyRev: fs.PolicyRev, reserved: fs.Reserved,
			invokeConfigs: fs.InvokeConfigs, urls: fs.URLs, tags: fs.Tags,
		}
		for _, a := range fs.Aliases {
			f.aliases[a.Name] = a
		}
		if f.invokeConfigs == nil {
			f.invokeConfigs = map[string]*eventInvokeConfig{}
		}
		if f.urls == nil {
			f.urls = map[string]*urlConfig{}
		}
		if f.tags == nil {
			f.tags = map[string]string{}
		}
		functions[f.name] = f
	}
	s.mu.Lock()
	old, pools := s.work, s.pools
	s.functions = functions
	s.mappings = map[string]*mapping{}
	s.inflight = map[string]int{}
	s.pools = map[string]*pool{}
	s.work = newWorkGroup()
	for _, m := range snap.Mappings {
		if _, ok := functions[m.FunctionName]; !ok {
			continue
		}
		if m.Checkpoints == nil {
			m.Checkpoints = map[string]string{}
		}
		s.mappings[m.UUID] = m
		if m.Enabled {
			s.startPollerLocked(m, nil)
		}
	}
	var arns []string
	for _, f := range functions {
		arns = append(arns, f.invokableARNs()...)
	}
	s.mu.Unlock()
	stopWork(old, pools)
	s.announce(arns...)
	return nil
}

// missingCode names a code file of the function that is not on disk.
func (s *Service) missingCode(fs functionSnapshot) string {
	for _, v := range append([]*version{fs.Latest}, fs.Versions...) {
		if v.Code.File == "" {
			continue
		}
		if _, err := os.Stat(s.codePath(v.Code.File)); err != nil {
			return strings.TrimPrefix(s.codePath(v.Code.File), s.dir+string(os.PathSeparator))
		}
	}
	return ""
}
