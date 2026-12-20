package sfn

import (
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Versions and aliases of state machines. A version is an immutable copy of
// a machine's revision; an alias routes executions to one or two versions.

// lineage is what a state machine has besides its latest revision.
type lineage struct {
	versions map[int]*machine
	last     int // the last version number given: numbers are never reused
	aliases  map[string]*alias
	aliasSeq int64 // orders aliases created in the same millisecond
}

// alias is a named route to one or two versions of one state machine.
type alias struct {
	machine, name, arn string
	description        string
	routes             []route
	created, updated   time.Time
	seq                int64
}

// route sends weight percent of an alias's executions to a version.
type route struct {
	version int
	weight  int
}

const (
	maxVersions       = 1000
	maxAliases        = 100
	maxDescription    = 256
	initialRevisionID = "INITIAL" // the revision of a machine never updated
)

// target is what a state machine ARN names: the machine, one of its
// versions or one of its aliases.
type target struct {
	name    string
	version int    // 0: not a version
	alias   string // empty: not an alias
}

func (t target) qualified() bool { return t.version != 0 || t.alias != "" }

// parseTarget reads an unqualified, version or alias state machine ARN.
func (s *Service) parseTarget(arn string) (target, error) {
	full, err := s.machineName(arn)
	if err != nil {
		return target{}, err
	}
	name, qual, ok := strings.Cut(full, ":")
	if !ok {
		return target{name: name}, nil
	}
	if name == "" || qual == "" || strings.Contains(qual, ":") {
		return target{}, errInvalidArn(arn)
	}
	if strings.Trim(qual, "0123456789") == "" {
		n, err := strconv.Atoi(qual)
		if err != nil || n < 1 {
			return target{}, errInvalidArn(arn)
		}
		return target{name: name, version: n}, nil
	}
	return target{name: name, alias: qual}, nil
}

// unqualifiedMachine reads the ARN of a state machine, refusing a version or
// alias ARN.
func (s *Service) unqualifiedMachine(arn string) (string, error) {
	t, err := s.parseTarget(arn)
	if err != nil {
		return "", err
	}
	if t.qualified() {
		return "", errInvalidArn(arn)
	}
	return t.name, nil
}

func (s *Service) versionARN(name string, n int) string {
	return s.StateMachineARN(name) + ":" + strconv.Itoa(n)
}

func (s *Service) aliasARN(name, aliasName string) string {
	return s.StateMachineARN(name) + ":" + aliasName
}

func (s *Service) lineageLocked(name string) *lineage {
	l := s.lineages[name]
	if l == nil {
		l = &lineage{versions: map[int]*machine{}, aliases: map[string]*alias{}}
		s.lineages[name] = l
	}
	return l
}

func (s *Service) versionLocked(name string, n int) *machine {
	if l := s.lineages[name]; l != nil {
		return l.versions[n]
	}
	return nil
}

func (s *Service) aliasLocked(name, aliasName string) *alias {
	if l := s.lineages[name]; l != nil {
		return l.aliases[aliasName]
	}
	return nil
}

// randLocked picks a number in [0, n) for an alias's routing. Tests set
// s.pick to make the choice predictable.
func (s *Service) randLocked(n int) int {
	if s.pick != nil {
		return s.pick(n)
	}
	return rand.IntN(n) //nolint:gosec // routing, not security
}

// startTarget is the machine an execution starts with, and the version and
// alias it is associated with (empty when started from the machine itself).
type startTarget struct {
	m                    *machine
	versionARN, aliasARN string
}

// resolveStartLocked finds what StartExecution runs for an ARN. A missing
// machine, version or alias is StateMachineDoesNotExist, as StartExecution
// reports it.
func (s *Service) resolveStartLocked(arn string) (startTarget, error) {
	t, err := s.parseTarget(arn)
	if err != nil {
		return startTarget{}, err
	}
	m, ok := s.machines[t.name]
	if !ok {
		return startTarget{}, errMachineNotFound(arn)
	}
	switch {
	case t.version != 0:
		v := s.versionLocked(t.name, t.version)
		if v == nil {
			return startTarget{}, errMachineNotFound(arn)
		}
		return startTarget{m: v, versionARN: s.versionARN(t.name, t.version)}, nil
	case t.alias != "":
		a := s.aliasLocked(t.name, t.alias)
		if a == nil {
			return startTarget{}, errMachineNotFound(arn)
		}
		n := a.routes[0].version
		if len(a.routes) == 2 && s.randLocked(100) >= a.routes[0].weight {
			n = a.routes[1].version
		}
		v := s.versionLocked(t.name, n)
		if v == nil { // an alias's versions cannot be deleted
			return startTarget{}, errMachineNotFound(arn)
		}
		return startTarget{m: v, versionARN: s.versionARN(t.name, n), aliasARN: a.arn}, nil
	}
	return startTarget{m: m}, nil
}

// setStartedFromLocked records the version and alias a new execution
// started from, on it and on its ExecutionStarted event.
func (e *execution) setStartedFromLocked(st startTarget) {
	e.versionARN, e.aliasARN = st.versionARN, st.aliasARN
	if len(e.history) == 0 {
		return
	}
	details := e.history[0].details
	if st.versionARN != "" {
		details["stateMachineVersionArn"] = st.versionARN
	}
	if st.aliasARN != "" {
		details["stateMachineAliasArn"] = st.aliasARN
	}
}

func checkDescription(field, d string) error {
	if len(d) > maxDescription {
		return errValidation("Value at '" + field + "' failed to satisfy constraint: Member must have length less than or equal to 256")
	}
	return nil
}

// publishLocked publishes the revision cur as a version, or returns the
// version that already holds that revision.
func (s *Service) publishLocked(cur *machine, description string) (*machine, error) {
	l := s.lineageLocked(cur.name)
	for _, v := range l.versions {
		if v.revision == cur.revision {
			return v, nil
		}
	}
	if len(l.versions) >= maxVersions {
		return nil, errQuotaExceeded("The state machine " + cur.arn + " already has 1000 versions.")
	}
	l.last++
	v := *cur
	v.version, v.description = l.last, description
	v.created = s.clock.Now()
	v.updated = v.created
	l.versions[v.version] = &v
	return &v, nil
}

// publishVersion publishes the current revision of a machine. A non-empty
// revisionID must be that revision's ID, or INITIAL for a machine never
// updated.
func (s *Service) publishVersion(arn, revisionID, description string) (*machine, error) {
	name, err := s.unqualifiedMachine(arn)
	if err != nil {
		return nil, err
	}
	if err := checkDescription("description", description); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.machines[name]
	if !ok {
		return nil, errMachineNotFound(arn)
	}
	if revisionID != "" {
		current := m.revision
		if current == "" {
			current = initialRevisionID
		}
		if revisionID != current {
			return nil, errConflict("The revision ID '" + revisionID + "' is not the current revision of " + m.arn + ".")
		}
	}
	return s.publishLocked(m, description)
}

// updateMachine changes a machine's definition and role, giving it a new
// revision when either differs, and with publish set publishes the result.
func (s *Service) updateMachine(arn, definition, roleARN string, publish bool, description string) (machine, *machine, error) {
	name, err := s.unqualifiedMachine(arn)
	if err != nil {
		return machine{}, nil, err
	}
	var def *Definition
	if definition != "" {
		if def, err = s.compile(definition); err != nil {
			return machine{}, nil, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	old, ok := s.machines[name]
	if !ok {
		return machine{}, nil, errMachineNotFound(arn)
	}
	next := *old
	next.updated = s.clock.Now()
	changed := false
	if def != nil && definition != old.definition {
		next.definition, next.def, changed = definition, def, true
	}
	if roleARN != "" && roleARN != old.roleARN {
		next.roleARN, changed = roleARN, true
	}
	if changed {
		next.revision = newName()
	}
	var version *machine
	if publish {
		if version, err = s.publishLocked(&next, description); err != nil {
			return machine{}, nil, err
		}
	}
	s.machines[name] = &next
	return next, version, nil
}

// describeTarget is a machine or, for a version ARN, that version with the
// version's ARN.
func (s *Service) describeTarget(arn string) (machine, error) {
	t, err := s.parseTarget(arn)
	if err != nil {
		return machine{}, err
	}
	if t.alias != "" {
		return machine{}, errInvalidArn(arn)
	}
	if t.version == 0 {
		return s.describeMachine(arn)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.machines[t.name]; !ok {
		return machine{}, errMachineNotFound(arn)
	}
	v := s.versionLocked(t.name, t.version)
	if v == nil {
		return machine{}, errMachineNotFound(arn)
	}
	out := *v
	out.arn = s.versionARN(t.name, t.version)
	return out, nil
}

// versionItem is a version as ListStateMachineVersions shows it.
type versionItem struct {
	arn     string
	created time.Time
}

func (s *Service) listVersions(arn string) ([]versionItem, error) {
	name, err := s.unqualifiedMachine(arn)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.machines[name]; !ok {
		return nil, errMachineNotFound(arn)
	}
	var numbers []int
	if l := s.lineages[name]; l != nil {
		for n := range l.versions {
			numbers = append(numbers, n)
		}
	}
	slices.Sort(numbers)
	slices.Reverse(numbers)
	out := make([]versionItem, len(numbers))
	for i, n := range numbers {
		out[i] = versionItem{arn: s.versionARN(name, n), created: s.lineages[name].versions[n].created}
	}
	return out, nil
}

// deleteVersion deletes a version no alias routes to. Deleting a missing
// version succeeds; its running executions go on.
func (s *Service) deleteVersion(arn string) error {
	t, err := s.parseTarget(arn)
	if err != nil {
		return err
	}
	if t.version == 0 {
		return errInvalidArn(arn)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.lineages[t.name]
	if l == nil || l.versions[t.version] == nil {
		return nil
	}
	for _, a := range sortedAliases(l) {
		for _, r := range a.routes {
			if r.version == t.version {
				return errConflict("Version " + arn + " can not be deleted: the alias " + a.arn + " routes executions to it.")
			}
		}
	}
	delete(l.versions, t.version)
	return nil
}

// routeInput is one entry of a routingConfiguration on the wire.
type routeInput struct {
	StateMachineVersionArn string //nolint:revive // the wire name
	Weight                 int
}

// parseRouting validates a routing configuration and returns the machine
// its versions belong to. Whether the versions exist is checked under the
// lock, by checkRoutesLocked.
func (s *Service) parseRouting(in []routeInput) (string, []route, error) {
	if len(in) < 1 || len(in) > 2 {
		return "", nil, errValidation("routingConfiguration must have one or two entries.")
	}
	var name string
	routes := make([]route, len(in))
	sum := 0
	for i, r := range in {
		t, err := s.parseTarget(r.StateMachineVersionArn)
		if err != nil || t.version == 0 {
			return "", nil, errValidation("Invalid version ARN in routingConfiguration: '" + r.StateMachineVersionArn + "'")
		}
		if i > 0 && t.name != name {
			return "", nil, errValidation("The versions of a routingConfiguration must belong to the same state machine.")
		}
		if i > 0 && t.version == routes[0].version {
			return "", nil, errValidation("A routingConfiguration must not name the same version twice.")
		}
		if r.Weight < 0 || r.Weight > 100 {
			return "", nil, errValidation("A routing weight must be between 0 and 100.")
		}
		name = t.name
		routes[i] = route{version: t.version, weight: r.Weight}
		sum += r.Weight
	}
	if sum != 100 {
		return "", nil, errValidation("The weights of a routingConfiguration must add up to 100.")
	}
	return name, routes, nil
}

func (s *Service) checkRoutesLocked(name string, routes []route) error {
	if _, ok := s.machines[name]; !ok {
		return errResourceNotFound(s.StateMachineARN(name))
	}
	for _, r := range routes {
		if s.versionLocked(name, r.version) == nil {
			return errResourceNotFound(s.versionARN(name, r.version))
		}
	}
	return nil
}

func checkAliasName(name string) error {
	ok := name != "" && len(name) <= 80 && strings.Trim(name, "0123456789") != ""
	for _, c := range name {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.') {
			ok = false
		}
	}
	if !ok {
		return errValidation("Value '" + name + "' at 'name' failed to satisfy constraint: an alias name has 1 to 80 letters, " +
			"digits, '_', '-' or '.', and is not a number")
	}
	return nil
}

// createAlias creates an alias of the machine its versions belong to.
// Creating the same alias again returns it; a different one of the same
// name is a ConflictException.
func (s *Service) createAlias(name, description string, in []routeInput) (alias, error) {
	if err := checkAliasName(name); err != nil {
		return alias{}, err
	}
	if err := checkDescription("description", description); err != nil {
		return alias{}, err
	}
	machineName, routes, err := s.parseRouting(in)
	if err != nil {
		return alias{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkRoutesLocked(machineName, routes); err != nil {
		return alias{}, err
	}
	l := s.lineageLocked(machineName)
	if old, ok := l.aliases[name]; ok {
		if old.description == description && slices.Equal(old.routes, routes) {
			return *old, nil
		}
		return alias{}, errConflict("An alias named '" + name + "' already exists with a different configuration.")
	}
	if len(l.aliases) >= maxAliases {
		return alias{}, errQuotaExceeded("The state machine " + s.StateMachineARN(machineName) + " already has 100 aliases.")
	}
	now := s.clock.Now()
	l.aliasSeq++
	a := &alias{machine: machineName, name: name, arn: s.aliasARN(machineName, name), description: description,
		routes: routes, created: now, updated: now, seq: l.aliasSeq}
	l.aliases[name] = a
	return *a, nil
}

// lookupAliasLocked finds the alias an alias ARN names.
func (s *Service) lookupAliasLocked(arn string) (*alias, error) {
	t, err := s.parseTarget(arn)
	if err != nil {
		return nil, err
	}
	if t.alias == "" {
		return nil, errInvalidArn(arn)
	}
	a := s.aliasLocked(t.name, t.alias)
	if a == nil || s.machines[t.name] == nil {
		return nil, errResourceNotFound(arn)
	}
	return a, nil
}

func (s *Service) describeAlias(arn string) (alias, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, err := s.lookupAliasLocked(arn)
	if err != nil {
		return alias{}, err
	}
	return *a, nil
}

func (s *Service) updateAlias(arn string, description *string, in []routeInput) (time.Time, error) {
	if description == nil && in == nil {
		return time.Time{}, errValidation("Either the description or the routingConfiguration must be specified.")
	}
	if description != nil {
		if err := checkDescription("description", *description); err != nil {
			return time.Time{}, err
		}
	}
	var routes []route
	var machineName string
	if in != nil {
		var err error
		if machineName, routes, err = s.parseRouting(in); err != nil {
			return time.Time{}, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	a, err := s.lookupAliasLocked(arn)
	if err != nil {
		return time.Time{}, err
	}
	if routes != nil {
		if machineName != a.machine {
			return time.Time{}, errValidation("The versions of a routingConfiguration must belong to the alias's state machine.")
		}
		if err := s.checkRoutesLocked(machineName, routes); err != nil {
			return time.Time{}, err
		}
		a.routes = routes
	}
	if description != nil {
		a.description = *description
	}
	a.updated = s.clock.Now()
	return a.updated, nil
}

func (s *Service) deleteAlias(arn string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, err := s.lookupAliasLocked(arn)
	if err != nil {
		return err
	}
	delete(s.lineages[a.machine].aliases, a.name)
	return nil
}

func sortedAliases(l *lineage) []*alias {
	out := make([]*alias, 0, len(l.aliases))
	for _, a := range l.aliases {
		out = append(out, a)
	}
	slices.SortFunc(out, func(a, b *alias) int {
		if c := b.created.Compare(a.created); c != 0 {
			return c
		}
		return int(b.seq - a.seq)
	})
	return out
}

// listAliases returns the aliases of a machine, or with a version ARN those
// that route to that version, newest first.
func (s *Service) listAliases(arn string) ([]alias, error) {
	t, err := s.parseTarget(arn)
	if err != nil {
		return nil, err
	}
	if t.alias != "" {
		return nil, errInvalidArn(arn)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.machines[t.name]; !ok {
		return nil, errMachineNotFound(arn)
	}
	if t.version != 0 && s.versionLocked(t.name, t.version) == nil {
		return nil, errResourceNotFound(arn)
	}
	out := []alias{}
	l := s.lineages[t.name]
	if l == nil {
		return out, nil
	}
	for _, a := range sortedAliases(l) {
		if t.version == 0 || slices.ContainsFunc(a.routes, func(r route) bool { return r.version == t.version }) {
			out = append(out, *a)
		}
	}
	return out, nil
}

// executionFilterLocked returns, for ListExecutions, the machine name and a
// test of the version or alias an ARN names.
func (s *Service) executionFilterLocked(arn string) (string, func(*execution) bool, error) {
	t, err := s.parseTarget(arn)
	if err != nil {
		return "", nil, err
	}
	m, ok := s.machines[t.name]
	if !ok {
		return "", nil, errMachineNotFound(arn)
	}
	if m.typ == typeExpress {
		return "", nil, errTypeNotSupported("This operation is not supported by this type of state machine")
	}
	switch {
	case t.version != 0:
		if s.versionLocked(t.name, t.version) == nil {
			return "", nil, errResourceNotFound(arn)
		}
		want := s.versionARN(t.name, t.version)
		return t.name, func(e *execution) bool { return e.versionARN == want }, nil
	case t.alias != "":
		if s.aliasLocked(t.name, t.alias) == nil {
			return "", nil, errResourceNotFound(arn)
		}
		want := s.aliasARN(t.name, t.alias)
		return t.name, func(e *execution) bool { return e.aliasARN == want }, nil
	}
	return t.name, func(*execution) bool { return true }, nil
}

func errConflict(message string) error {
	e := apiError("ConflictException", message)
	e.Status = http.StatusConflict
	return e
}

func errQuotaExceeded(message string) error {
	e := apiError("ServiceQuotaExceededException", message)
	e.Status = http.StatusPaymentRequired
	return e
}

// aliasSnapshot is an alias in a snapshot.
type aliasSnapshot struct {
	Machine     string          `json:"machine"`
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Routes      []routeSnapshot `json:"routes"`
	Created     time.Time       `json:"created"`
	Updated     time.Time       `json:"updated"`
	Seq         int64           `json:"seq"`
}

type routeSnapshot struct {
	Version int `json:"version"`
	Weight  int `json:"weight"`
}

// snapshotLineagesLocked adds the versions and aliases of the kept machines.
func (s *Service) snapshotLineagesLocked(snap *snapshot, kept func(string) bool) {
	for _, name := range sortedKeys(s.lineages) {
		l := s.lineages[name]
		if !kept(name) || s.machines[name] == nil {
			continue
		}
		if l.last > 0 {
			if snap.LastVersions == nil {
				snap.LastVersions = map[string]int{}
			}
			snap.LastVersions[name] = l.last
		}
		numbers := make([]int, 0, len(l.versions))
		for n := range l.versions {
			numbers = append(numbers, n)
		}
		slices.Sort(numbers)
		for _, n := range numbers {
			snap.Versions = append(snap.Versions, snapshotMachine(l.versions[n]))
		}
		for _, a := range slices.Backward(sortedAliases(l)) {
			as := aliasSnapshot{Machine: name, Name: a.name, Description: a.description, Created: a.created,
				Updated: a.updated, Seq: a.seq}
			for _, r := range a.routes {
				as.Routes = append(as.Routes, routeSnapshot{Version: r.version, Weight: r.weight})
			}
			snap.Aliases = append(snap.Aliases, as)
		}
	}
}

// restoreLineages brings back the versions and aliases of the restored
// machines.
func (s *Service) restoreLineages(snap snapshot, machines map[string]*machine) (map[string]*lineage, error) {
	lineages := map[string]*lineage{}
	get := func(name string) *lineage {
		l := lineages[name]
		if l == nil {
			l = &lineage{versions: map[int]*machine{}, aliases: map[string]*alias{}, last: snap.LastVersions[name]}
			lineages[name] = l
		}
		return l
	}
	for name := range snap.LastVersions {
		if machines[name] != nil {
			get(name)
		}
	}
	for _, vs := range snap.Versions {
		if machines[vs.Name] == nil {
			continue
		}
		v, err := s.restoreMachine(vs)
		if err != nil {
			return nil, fmt.Errorf("version %d: %w", vs.Version, err)
		}
		l := get(vs.Name)
		l.versions[vs.Version] = v
		l.last = max(l.last, vs.Version)
	}
	for _, as := range snap.Aliases {
		if machines[as.Machine] == nil {
			continue
		}
		l := get(as.Machine)
		a := &alias{machine: as.Machine, name: as.Name, arn: s.aliasARN(as.Machine, as.Name), description: as.Description,
			created: as.Created, updated: as.Updated, seq: as.Seq}
		for _, r := range as.Routes {
			if l.versions[r.Version] == nil {
				return nil, fmt.Errorf("alias %s routes to version %d, which is not in the state", a.arn, r.Version)
			}
			a.routes = append(a.routes, route{version: r.Version, weight: r.Weight})
		}
		l.aliases[as.Name] = a
		l.aliasSeq = max(l.aliasSeq, as.Seq)
	}
	return lineages, nil
}
