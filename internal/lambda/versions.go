package lambda

import (
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// publishLocked publishes $LATEST as the next version, unless the latest
// published version has the same code and configuration, which Lambda then
// returns instead.
func (f *function) publishLocked(description string, now time.Time) *version {
	if n := len(f.versions); n > 0 {
		last := f.versions[n-1]
		if last.Code.Sha256 == f.latest.Code.Sha256 && sameSettings(last.Settings, f.latest.Settings) {
			return last
		}
	}
	v := *f.latest
	v.Number = strconv.Itoa(f.nextVersion)
	v.Description = description
	v.LastModified = now
	v.RevisionID = awsapi.NewID()
	f.nextVersion++
	f.versions = append(f.versions, &v)
	return &v
}

func sameSettings(a, b settings) bool {
	return a.Runtime == b.Runtime && a.Role == b.Role && a.Handler == b.Handler && a.Description == b.Description &&
		a.Timeout == b.Timeout && a.MemorySize == b.MemorySize && maps.Equal(a.Environment, b.Environment) &&
		slices.Equal(a.Layers, b.Layers) && slices.Equal(a.Architectures, b.Architectures) &&
		a.DeadLetterTarget == b.DeadLetterTarget && a.TracingMode == b.TracingMode
}

type publishVersionInput struct {
	CodeSha256  string
	Description string
	RevisionId  string //nolint:revive // the wire name
}

func (s *Service) publishVersion(ref string, in publishVersionInput) (functionConfiguration, error) {
	name, qualifier, err := s.parseFunctionRef(ref)
	if err != nil {
		return functionConfiguration{}, err
	}
	if qualifier != "" {
		return functionConfiguration{}, errInvalidParameter("PublishVersion takes a function name without a qualifier.")
	}
	s.mu.Lock()
	f, err := s.functionLocked(name)
	if err != nil {
		s.mu.Unlock()
		return functionConfiguration{}, err
	}
	if in.RevisionId != "" && in.RevisionId != f.latest.RevisionID {
		s.mu.Unlock()
		return functionConfiguration{}, errPreconditionFailed()
	}
	if in.CodeSha256 != "" && in.CodeSha256 != f.latest.Code.Sha256 {
		s.mu.Unlock()
		return functionConfiguration{}, errInvalidParameter("CodeSHA256 (" + in.CodeSha256 + ") is different from current CodeSHA256 in $LATEST (" + f.latest.Code.Sha256 + "). Please try again with the CodeSHA256 in $LATEST.")
	}
	v := f.publishLocked(in.Description, s.now())
	out := s.configurationLocked(f, v, "")
	arn := f.arn + ":" + v.Number
	s.mu.Unlock()
	s.announce(arn)
	return out, nil
}

type listVersionsOutput struct {
	Versions   []functionConfiguration
	NextMarker string `json:",omitempty"`
}

func (s *Service) listVersions(ref, marker string, maxItems int) (listVersionsOutput, error) {
	name, _, err := s.parseFunctionRef(ref)
	if err != nil {
		return listVersionsOutput{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.functionLocked(name)
	if err != nil {
		return listVersionsOutput{}, err
	}
	all := []functionConfiguration{s.configurationLocked(f, f.latest, "")}
	for _, v := range f.versions {
		all = append(all, s.configurationLocked(f, v, ""))
	}
	items, next, err := pageOf(all, marker, maxItems, 50)
	if err != nil {
		return listVersionsOutput{}, err
	}
	return listVersionsOutput{Versions: items, NextMarker: next}, nil
}

type aliasInput struct {
	Name            string
	FunctionVersion *string
	Description     *string
	RoutingConfig   *routingConfig
	RevisionId      string //nolint:revive // the wire name
}

type routingConfig struct {
	AdditionalVersionWeights map[string]float64
}

type aliasConfiguration struct {
	AliasArn        string //nolint:revive // the wire name
	Name            string
	FunctionVersion string
	Description     string
	RoutingConfig   *routingConfig `json:",omitempty"`
	RevisionId      string         //nolint:revive // the wire name
}

func (f *function) aliasOut(a *alias) aliasConfiguration {
	out := aliasConfiguration{
		AliasArn: f.arn + ":" + a.Name, Name: a.Name, FunctionVersion: a.Version,
		Description: a.Description, RevisionId: a.RevisionID,
	}
	if len(a.Weights) > 0 {
		out.RoutingConfig = &routingConfig{AdditionalVersionWeights: maps.Clone(a.Weights)}
	}
	return out
}

func (f *function) checkAliasTarget(versionNumber string, weights map[string]float64) error {
	exists := func(n string) bool {
		if n == latest {
			return true
		}
		return slices.ContainsFunc(f.versions, func(v *version) bool { return v.Number == n })
	}
	if !exists(versionNumber) {
		return errFunctionNotFound(f.arn + ":" + versionNumber)
	}
	if len(weights) > 1 {
		return errInvalidParameter("Number of items in AdditionalVersionWeights cannot be greater than 1")
	}
	for n, w := range weights {
		if !exists(n) || n == latest {
			return errInvalidParameter("Invalid function version " + n + " in AdditionalVersionWeights")
		}
		if w < 0 || w > 1 {
			return errInvalidParameter("Invalid weight " + strconv.FormatFloat(w, 'f', -1, 64) + " in AdditionalVersionWeights: it must be between 0.0 and 1.0")
		}
		if n == versionNumber {
			return errInvalidParameter("The primary version and the additional version of an alias must differ")
		}
	}
	return nil
}

func (s *Service) createAlias(ref string, in aliasInput) (aliasConfiguration, error) {
	name, _, err := s.parseFunctionRef(ref)
	if err != nil {
		return aliasConfiguration{}, err
	}
	if !validAliasName.MatchString(in.Name) || validVersion.MatchString(in.Name) {
		return aliasConfiguration{}, errInvalidParameter("1 validation error detected: Value '" + in.Name + "' at 'name' failed to satisfy constraint: Member must satisfy regular expression pattern: (?!^[0-9]+$)([a-zA-Z0-9-_]+)")
	}
	if in.FunctionVersion == nil || *in.FunctionVersion == "" {
		return aliasConfiguration{}, errInvalidParameter("FunctionVersion is required")
	}
	s.mu.Lock()
	f, err := s.functionLocked(name)
	if err != nil {
		s.mu.Unlock()
		return aliasConfiguration{}, err
	}
	if _, exists := f.aliases[in.Name]; exists {
		s.mu.Unlock()
		return aliasConfiguration{}, errConflict("Alias already exists: " + f.arn + ":" + in.Name)
	}
	var weights map[string]float64
	if in.RoutingConfig != nil {
		weights = in.RoutingConfig.AdditionalVersionWeights
	}
	if err := f.checkAliasTarget(*in.FunctionVersion, weights); err != nil {
		s.mu.Unlock()
		return aliasConfiguration{}, err
	}
	a := &alias{Name: in.Name, Version: *in.FunctionVersion, Weights: maps.Clone(weights), RevisionID: awsapi.NewID()}
	if in.Description != nil {
		a.Description = *in.Description
	}
	f.aliases[a.Name] = a
	out := f.aliasOut(a)
	s.mu.Unlock()
	s.announce(out.AliasArn)
	return out, nil
}

func (s *Service) aliasLocked(ref, aliasName string) (*function, *alias, error) {
	name, _, err := s.parseFunctionRef(ref)
	if err != nil {
		return nil, nil, err
	}
	f, err := s.functionLocked(name)
	if err != nil {
		return nil, nil, err
	}
	a, ok := f.aliases[aliasName]
	if !ok {
		return nil, nil, errNotFound("Alias not found: " + f.arn + ":" + aliasName)
	}
	return f, a, nil
}

func (s *Service) getAlias(ref, aliasName string) (aliasConfiguration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, a, err := s.aliasLocked(ref, aliasName)
	if err != nil {
		return aliasConfiguration{}, err
	}
	return f.aliasOut(a), nil
}

func (s *Service) updateAlias(ref, aliasName string, in aliasInput) (aliasConfiguration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, a, err := s.aliasLocked(ref, aliasName)
	if err != nil {
		return aliasConfiguration{}, err
	}
	if in.RevisionId != "" && in.RevisionId != a.RevisionID {
		return aliasConfiguration{}, errPreconditionFailed()
	}
	next := *a
	if in.FunctionVersion != nil {
		next.Version = *in.FunctionVersion
	}
	if in.Description != nil {
		next.Description = *in.Description
	}
	if in.RoutingConfig != nil {
		next.Weights = maps.Clone(in.RoutingConfig.AdditionalVersionWeights)
	}
	if err := f.checkAliasTarget(next.Version, next.Weights); err != nil {
		return aliasConfiguration{}, err
	}
	next.RevisionID = awsapi.NewID()
	f.aliases[aliasName] = &next
	return f.aliasOut(&next), nil
}

func (s *Service) deleteAlias(ref, aliasName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, _, err := s.aliasLocked(ref, aliasName)
	if err != nil {
		return err
	}
	delete(f.aliases, aliasName)
	delete(f.invokeConfigs, aliasName)
	delete(f.urls, aliasName)
	return nil
}

type listAliasesOutput struct {
	Aliases    []aliasConfiguration
	NextMarker string `json:",omitempty"`
}

func (s *Service) listAliases(ref, functionVersion, marker string, maxItems int) (listAliasesOutput, error) {
	name, _, err := s.parseFunctionRef(ref)
	if err != nil {
		return listAliasesOutput{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.functionLocked(name)
	if err != nil {
		return listAliasesOutput{}, err
	}
	var all []aliasConfiguration
	for _, n := range slices.Sorted(maps.Keys(f.aliases)) {
		a := f.aliases[n]
		if functionVersion == "" || a.Version == functionVersion {
			all = append(all, f.aliasOut(a))
		}
	}
	items, next, err := pageOf(all, marker, maxItems, 50)
	if err != nil {
		return listAliasesOutput{}, err
	}
	return listAliasesOutput{Aliases: nonNil(items), NextMarker: next}, nil
}
