package lambda

import (
	"cmp"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

type environmentInput struct {
	Variables map[string]string
}

type createFunctionInput struct {
	FunctionName      string
	Runtime           string
	Role              string
	Handler           string
	Code              codeInput
	Description       string
	Timeout           *int
	MemorySize        *int
	Publish           bool
	Environment       *environmentInput
	Tags              map[string]string
	Layers            []string
	Architectures     []string
	PackageType       string
	DeadLetterConfig  *struct{ TargetArn string } //nolint:revive // the wire name
	KMSKeyArn         string
	TracingConfig     *struct{ Mode string }
	EphemeralStorage  *struct{ Size int }
	LoggingConfig     *loggingInput
	VpcConfig         json.RawMessage
	ImageConfig       json.RawMessage
	FileSystemConfigs json.RawMessage
}

type loggingInput struct {
	LogFormat string
	LogGroup  string
}

// reservedVariables are environment variable names Lambda sets itself and
// refuses in a function's configuration.
var reservedVariables = map[string]bool{
	"_HANDLER": true, "_X_AMZN_TRACE_ID": true, "AWS_DEFAULT_REGION": true, "AWS_REGION": true,
	"AWS_EXECUTION_ENV": true, "AWS_LAMBDA_FUNCTION_NAME": true, "AWS_LAMBDA_FUNCTION_MEMORY_SIZE": true,
	"AWS_LAMBDA_FUNCTION_VERSION": true, "AWS_LAMBDA_INITIALIZATION_TYPE": true, "AWS_LAMBDA_LOG_GROUP_NAME": true,
	"AWS_LAMBDA_LOG_STREAM_NAME": true, "AWS_ACCESS_KEY": true, "AWS_ACCESS_KEY_ID": true,
	"AWS_SECRET_ACCESS_KEY": true, "AWS_SESSION_TOKEN": true, "AWS_LAMBDA_RUNTIME_API": true,
	"LAMBDA_TASK_ROOT": true, "LAMBDA_RUNTIME_DIR": true,
}

func checkEnvironment(vars map[string]string) error {
	size := 0
	for k, v := range vars {
		if reservedVariables[k] {
			return errInvalidParameter("Lambda was unable to configure your environment variables because the environment variables you have provided contains reserved keys that are currently not supported for modification. Reserved keys used in this request: " + k)
		}
		if k == "" || !isVariableName(k) {
			return errInvalidParameter("Lambda was unable to configure your environment variables because the environment variables you have provided contains a key that is not valid: " + k)
		}
		size += len(k) + len(v)
	}
	if size > 4096 {
		return errInvalidParameter("Lambda was unable to configure your environment variables because the environment variables you have provided exceeded the 4KB limit.")
	}
	return nil
}

func isVariableName(k string) bool {
	for i, c := range k {
		letter := c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		if !letter && (i == 0 || c < '0' || c > '9') {
			return false
		}
	}
	return true
}

func checkTimeoutMemory(timeout, memory *int) error {
	if timeout != nil && (*timeout < 1 || *timeout > maxTimeout) {
		return errInvalidParameter("1 validation error detected: Value '" + strconv.Itoa(*timeout) +
			"' at 'timeout' failed to satisfy constraint: Member must have value less than or equal to 1800")
	}
	if memory != nil && (*memory < minMemory || *memory > maxMemory) {
		return errInvalidParameter("'MemorySize' value failed to satisfy constraint: Member must have value between 128 and 10240")
	}
	return nil
}

func checkArchitectures(archs []string) error {
	if len(archs) > 1 {
		return errInvalidParameter("1 validation error detected: Value at 'architectures' failed to satisfy constraint: Member must have length less than or equal to 1")
	}
	for _, a := range archs {
		if a != "x86_64" && a != "arm64" {
			return errInvalidParameter("1 validation error detected: Value '[" + a + "]' at 'architectures' failed to satisfy constraint: Member must satisfy constraint: [Member must satisfy enum value set: [x86_64, arm64]]")
		}
	}
	return nil
}

func checkRuntime(runtime string) error {
	if runtime != "" && !knownRuntimes[runtime] {
		return errInvalidParameter("Value " + runtime + " at 'runtime' failed to satisfy constraint: Member must satisfy enum value set")
	}
	return nil
}

var knownRuntimes = map[string]bool{
	"nodejs": true, "nodejs4.3": true, "nodejs6.10": true, "nodejs8.10": true, "nodejs10.x": true,
	"nodejs12.x": true, "nodejs14.x": true, "nodejs16.x": true, "nodejs18.x": true, "nodejs20.x": true,
	"nodejs22.x": true, "nodejs24.x": true, "java8": true, "java8.al2": true, "java11": true, "java17": true,
	"java21": true, "java25": true, "python2.7": true, "python3.6": true, "python3.7": true, "python3.8": true,
	"python3.9": true, "python3.10": true, "python3.11": true, "python3.12": true, "python3.13": true,
	"python3.14": true, "dotnetcore1.0": true, "dotnetcore2.0": true, "dotnetcore2.1": true,
	"dotnetcore3.1": true, "dotnet6": true, "dotnet8": true, "dotnet10": true, "go1.x": true,
	"ruby2.5": true, "ruby2.7": true, "ruby3.2": true, "ruby3.3": true, "ruby3.4": true,
	"provided": true, "provided.al2": true, "provided.al2023": true, "nodejs4.3-edge": true,
}

// CreateFunction creates a function; its $LATEST is active at once.
func (s *Service) createFunction(in createFunctionInput) (functionConfiguration, error) {
	if !validFunctionName.MatchString(in.FunctionName) {
		return functionConfiguration{}, errInvalidParameter("1 validation error detected: Value '" + in.FunctionName +
			"' at 'functionName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9-_]+")
	}
	if !validRole.MatchString(in.Role) {
		return functionConfiguration{}, errInvalidParameter("1 validation error detected: Value '" + in.Role +
			"' at 'role' failed to satisfy constraint: Member must satisfy regular expression pattern: arn:(aws[a-zA-Z-]*)?:iam::\\d{12}:role/?[a-zA-Z_0-9+=,.@\\-_/]+")
	}
	packageType := cmp.Or(in.PackageType, "Zip")
	if packageType != "Zip" && packageType != "Image" {
		return functionConfiguration{}, errInvalidParameter("1 validation error detected: Value '" + packageType + "' at 'packageType' failed to satisfy constraint: Member must satisfy enum value set: [Zip, Image]")
	}
	if packageType == "Zip" && in.Runtime == "" {
		return functionConfiguration{}, errInvalidParameter("Runtime and Handler are mandatory parameters for functions created with deployment packages.")
	}
	if packageType == "Zip" && in.Handler == "" && !strings.HasPrefix(in.Runtime, "provided") {
		return functionConfiguration{}, errInvalidParameter("Runtime and Handler are mandatory parameters for functions created with deployment packages.")
	}
	if err := checkRuntime(in.Runtime); err != nil {
		return functionConfiguration{}, err
	}
	if err := checkTimeoutMemory(in.Timeout, in.MemorySize); err != nil {
		return functionConfiguration{}, err
	}
	if err := checkArchitectures(in.Architectures); err != nil {
		return functionConfiguration{}, err
	}
	var vars map[string]string
	if in.Environment != nil {
		vars = in.Environment.Variables
		if err := checkEnvironment(vars); err != nil {
			return functionConfiguration{}, err
		}
	}
	if err := checkTags(in.Tags); err != nil {
		return functionConfiguration{}, err
	}
	c, err := s.loadCode(in.Code, packageType)
	if err != nil {
		return functionConfiguration{}, err
	}
	set := settings{
		Runtime: in.Runtime, Role: in.Role, Handler: in.Handler, Description: in.Description,
		Timeout: deref(in.Timeout, defaultTimeout), MemorySize: deref(in.MemorySize, defaultMemory),
		Environment: maps.Clone(vars), Architectures: slices.Clone(in.Architectures), Layers: slices.Clone(in.Layers),
		PackageType: packageType, KMSKeyArn: in.KMSKeyArn,
		VpcConfig: in.VpcConfig, ImageConfig: in.ImageConfig, FileSystems: in.FileSystemConfigs,
	}
	if in.DeadLetterConfig != nil {
		set.DeadLetterTarget = in.DeadLetterConfig.TargetArn
	}
	if in.TracingConfig != nil {
		set.TracingMode = in.TracingConfig.Mode
	}
	if in.EphemeralStorage != nil {
		set.EphemeralStorage = in.EphemeralStorage.Size
	}
	if in.LoggingConfig != nil {
		set.LogFormat, set.LogGroup = in.LoggingConfig.LogFormat, in.LoggingConfig.LogGroup
	}
	now := s.now()
	s.mu.Lock()
	if _, exists := s.functions[in.FunctionName]; exists {
		s.mu.Unlock()
		return functionConfiguration{}, errConflict("Function already exist: " + in.FunctionName)
	}
	f := &function{
		name: in.FunctionName, arn: s.functionARN(in.FunctionName), created: now,
		latest:        &version{Number: latest, Settings: set, Code: c, LastModified: now, RevisionID: awsapi.NewID()},
		nextVersion:   1,
		aliases:       map[string]*alias{},
		invokeConfigs: map[string]*eventInvokeConfig{},
		urls:          map[string]*urlConfig{},
		tags:          maps.Clone(in.Tags),
	}
	if f.tags == nil {
		f.tags = map[string]string{}
	}
	s.functions[f.name] = f
	out := s.configurationLocked(f, f.latest, "")
	if in.Publish {
		v := f.publishLocked("", now)
		out = s.configurationLocked(f, v, "")
	}
	arns := f.invokableARNs()
	s.mu.Unlock()
	s.announce(arns...)
	return out, nil
}

func deref(p *int, def int) int {
	if p == nil {
		return def
	}
	return *p
}

type functionConfiguration struct {
	FunctionName        string
	FunctionArn         string //nolint:revive // the wire name
	Runtime             string `json:",omitempty"`
	Role                string
	Handler             string `json:",omitempty"`
	CodeSize            int64
	Description         string
	Timeout             int
	MemorySize          int
	LastModified        string
	CodeSha256          string
	Version             string
	Environment         *environmentResponse `json:",omitempty"`
	TracingConfig       struct{ Mode string }
	RevisionId          string          //nolint:revive // the wire name
	Layers              []layerResponse `json:",omitempty"`
	State               string
	LastUpdateStatus    string
	PackageType         string
	Architectures       []string
	EphemeralStorage    struct{ Size int }
	DeadLetterConfig    *struct{ TargetArn string } `json:",omitempty"` //nolint:revive // the wire name
	KMSKeyArn           string                      `json:",omitempty"`
	LoggingConfig       struct{ LogFormat, LogGroup string }
	SnapStart           struct{ ApplyOn, OptimizationStatus string }
	VpcConfig           json.RawMessage `json:",omitempty"`
	FileSystemConfigs   json.RawMessage `json:",omitempty"`
	ImageConfigResponse *struct {
		ImageConfig json.RawMessage
	} `json:",omitempty"`
}

type environmentResponse struct {
	Variables map[string]string
}

type layerResponse struct {
	Arn      string
	CodeSize int64
}

// configurationLocked is the FunctionConfiguration of a version; qualifier
// is the alias it was reached through, which its ARN then ends in.
func (s *Service) configurationLocked(f *function, v *version, aliasName string) functionConfiguration {
	set := v.Settings
	arn := f.arn
	switch {
	case aliasName != "":
		arn += ":" + aliasName
	case v.Number != latest:
		arn += ":" + v.Number
	}
	description := set.Description
	if v.Number != latest && v.Description != "" {
		description = v.Description
	}
	out := functionConfiguration{
		FunctionName: f.name, FunctionArn: arn, Runtime: set.Runtime, Role: set.Role, Handler: set.Handler,
		CodeSize: v.Code.Size, Description: description, Timeout: set.Timeout, MemorySize: set.MemorySize,
		LastModified: timestamp(v.LastModified), CodeSha256: v.Code.Sha256, Version: v.Number,
		RevisionId: v.RevisionID, State: "Active", LastUpdateStatus: "Successful", PackageType: set.PackageType,
		Architectures: set.Architectures, KMSKeyArn: set.KMSKeyArn, VpcConfig: set.VpcConfig,
		FileSystemConfigs: set.FileSystems,
	}
	if len(out.Architectures) == 0 {
		out.Architectures = []string{"x86_64"}
	}
	if set.Environment != nil {
		out.Environment = &environmentResponse{Variables: maps.Clone(set.Environment)}
	}
	out.TracingConfig.Mode = cmp.Or(set.TracingMode, "PassThrough")
	for _, l := range set.Layers {
		out.Layers = append(out.Layers, layerResponse{Arn: l})
	}
	out.EphemeralStorage.Size = cmp.Or(set.EphemeralStorage, 512)
	if set.DeadLetterTarget != "" {
		out.DeadLetterConfig = &struct{ TargetArn string }{set.DeadLetterTarget}
	}
	out.LoggingConfig.LogFormat = cmp.Or(set.LogFormat, "Text")
	out.LoggingConfig.LogGroup = cmp.Or(set.LogGroup, "/aws/lambda/"+f.name)
	out.SnapStart.ApplyOn, out.SnapStart.OptimizationStatus = "None", "Off"
	if set.ImageConfig != nil {
		out.ImageConfigResponse = &struct{ ImageConfig json.RawMessage }{set.ImageConfig}
	}
	return out
}

type getFunctionOutput struct {
	Configuration functionConfiguration
	Code          codeLocation
	Tags          map[string]string  `json:",omitempty"`
	Concurrency   *concurrencyOutput `json:",omitempty"`
}

type codeLocation struct {
	RepositoryType   string
	Location         string `json:",omitempty"`
	ImageUri         string `json:",omitempty"` //nolint:revive // the wire name
	ResolvedImageUri string `json:",omitempty"` //nolint:revive // the wire name
}

type concurrencyOutput struct {
	ReservedConcurrentExecutions int
}

// getFunction describes a function version with where its code is; baseURL
// is the emulator's address as the client used it.
func (s *Service) getFunction(ref, qualifierParam, baseURL string) (getFunctionOutput, error) {
	name, qualifier, err := s.resolveRef(ref, qualifierParam)
	if err != nil {
		return getFunctionOutput{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.functionLocked(name)
	if err != nil {
		return getFunctionOutput{}, err
	}
	v, a, err := f.versionLocked(qualifier)
	if err != nil {
		return getFunctionOutput{}, err
	}
	aliasName := ""
	if a != nil {
		aliasName = a.Name
	}
	out := getFunctionOutput{Configuration: s.configurationLocked(f, v, aliasName)}
	if v.Code.ImageURI != "" {
		out.Code = codeLocation{RepositoryType: "ECR", ImageUri: v.Code.ImageURI, ResolvedImageUri: v.Code.ImageURI}
	} else {
		out.Code = codeLocation{RepositoryType: "S3", Location: baseURL + s.controlPath() + "code/" + f.name + "/" + v.Code.File + ".zip"}
	}
	if qualifier == "" {
		out.Tags = maps.Clone(f.tags)
	}
	if f.reserved != nil {
		out.Concurrency = &concurrencyOutput{*f.reserved}
	}
	return out, nil
}

func (s *Service) getFunctionConfiguration(ref, qualifierParam string) (functionConfiguration, error) {
	name, qualifier, err := s.resolveRef(ref, qualifierParam)
	if err != nil {
		return functionConfiguration{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.functionLocked(name)
	if err != nil {
		return functionConfiguration{}, err
	}
	v, a, err := f.versionLocked(qualifier)
	if err != nil {
		return functionConfiguration{}, err
	}
	aliasName := ""
	if a != nil {
		aliasName = a.Name
	}
	return s.configurationLocked(f, v, aliasName), nil
}

type updateCodeInput struct {
	codeInput
	Publish       bool
	DryRun        bool
	RevisionId    string //nolint:revive // the wire name
	Architectures []string
}

func (s *Service) updateFunctionCode(ref string, in updateCodeInput) (functionConfiguration, error) {
	name, qualifier, err := s.parseFunctionRef(ref)
	if err != nil {
		return functionConfiguration{}, err
	}
	if qualifier != "" {
		return functionConfiguration{}, errInvalidParameter("Unsupported qualifier on UpdateFunctionCode: the function name must not have a qualifier.")
	}
	if err := checkArchitectures(in.Architectures); err != nil {
		return functionConfiguration{}, err
	}
	s.mu.Lock()
	f, err := s.functionLocked(name)
	var packageType string
	if err == nil {
		packageType = f.latest.Settings.PackageType
	}
	s.mu.Unlock()
	if err != nil {
		return functionConfiguration{}, err
	}
	c, err := s.loadCode(in.codeInput, packageType)
	if err != nil {
		return functionConfiguration{}, err
	}
	s.mu.Lock()
	f, err = s.functionLocked(name)
	if err != nil {
		s.mu.Unlock()
		return functionConfiguration{}, err
	}
	if in.RevisionId != "" && in.RevisionId != f.latest.RevisionID {
		s.mu.Unlock()
		return functionConfiguration{}, errPreconditionFailed()
	}
	if in.DryRun {
		out := s.configurationLocked(f, f.latest, "")
		out.CodeSha256, out.CodeSize = c.Sha256, c.Size
		s.mu.Unlock()
		return out, nil
	}
	now := s.now()
	next := *f.latest
	next.Code, next.LastModified, next.RevisionID = c, now, awsapi.NewID()
	if in.Architectures != nil {
		next.Settings.Architectures = slices.Clone(in.Architectures)
	}
	f.latest = &next
	v := f.latest
	if in.Publish {
		v = f.publishLocked("", now)
	}
	out := s.configurationLocked(f, v, "")
	pools := s.takePoolsLocked(f.name, latest)
	arns := f.invokableARNs()
	s.mu.Unlock()
	closePools(pools)
	s.announce(arns...)
	return out, nil
}

type updateConfigurationInput struct {
	Role              *string
	Handler           *string
	Description       *string
	Timeout           *int
	MemorySize        *int
	Environment       *environmentInput
	Runtime           *string
	DeadLetterConfig  *struct{ TargetArn string } //nolint:revive // the wire name
	KMSKeyArn         *string
	TracingConfig     *struct{ Mode string }
	RevisionId        string //nolint:revive // the wire name
	Layers            []string
	EphemeralStorage  *struct{ Size int }
	LoggingConfig     *loggingInput
	VpcConfig         json.RawMessage
	ImageConfig       json.RawMessage
	FileSystemConfigs json.RawMessage
}

func (s *Service) updateFunctionConfiguration(ref string, in updateConfigurationInput) (functionConfiguration, error) {
	name, qualifier, err := s.parseFunctionRef(ref)
	if err != nil {
		return functionConfiguration{}, err
	}
	if qualifier != "" {
		return functionConfiguration{}, errInvalidParameter("Unsupported qualifier on UpdateFunctionConfiguration: the function name must not have a qualifier.")
	}
	if in.Role != nil && !validRole.MatchString(*in.Role) {
		return functionConfiguration{}, errInvalidParameter("1 validation error detected: Value '" + *in.Role + "' at 'role' failed to satisfy constraint")
	}
	if err := checkTimeoutMemory(in.Timeout, in.MemorySize); err != nil {
		return functionConfiguration{}, err
	}
	if in.Runtime != nil {
		if err := checkRuntime(*in.Runtime); err != nil {
			return functionConfiguration{}, err
		}
	}
	if in.Environment != nil {
		if err := checkEnvironment(in.Environment.Variables); err != nil {
			return functionConfiguration{}, err
		}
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
	next := *f.latest
	set := &next.Settings
	setString := func(dst *string, src *string) {
		if src != nil {
			*dst = *src
		}
	}
	setString(&set.Role, in.Role)
	setString(&set.Handler, in.Handler)
	setString(&set.Description, in.Description)
	setString(&set.Runtime, in.Runtime)
	setString(&set.KMSKeyArn, in.KMSKeyArn)
	if in.Timeout != nil {
		set.Timeout = *in.Timeout
	}
	if in.MemorySize != nil {
		set.MemorySize = *in.MemorySize
	}
	if in.Environment != nil {
		set.Environment = maps.Clone(in.Environment.Variables)
		if set.Environment == nil {
			set.Environment = map[string]string{}
		}
	}
	if in.DeadLetterConfig != nil {
		set.DeadLetterTarget = in.DeadLetterConfig.TargetArn
	}
	if in.TracingConfig != nil {
		set.TracingMode = in.TracingConfig.Mode
	}
	if in.Layers != nil {
		set.Layers = slices.Clone(in.Layers)
	}
	if in.EphemeralStorage != nil {
		set.EphemeralStorage = in.EphemeralStorage.Size
	}
	if in.LoggingConfig != nil {
		set.LogFormat, set.LogGroup = in.LoggingConfig.LogFormat, in.LoggingConfig.LogGroup
	}
	if in.VpcConfig != nil {
		set.VpcConfig = in.VpcConfig
	}
	if in.ImageConfig != nil {
		set.ImageConfig = in.ImageConfig
	}
	if in.FileSystemConfigs != nil {
		set.FileSystems = in.FileSystemConfigs
	}
	next.LastModified, next.RevisionID = s.now(), awsapi.NewID()
	f.latest = &next
	out := s.configurationLocked(f, f.latest, "")
	pools := s.takePoolsLocked(f.name, latest)
	s.mu.Unlock()
	closePools(pools)
	return out, nil
}

// deleteFunction deletes a function, or one published version of it.
func (s *Service) deleteFunction(ref, qualifierParam string) error {
	name, qualifier, err := s.resolveRef(ref, qualifierParam)
	if err != nil {
		return err
	}
	s.mu.Lock()
	f, err := s.functionLocked(name)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	var pools []*pool
	switch {
	case qualifier == "":
		delete(s.functions, name)
		for key, p := range s.pools {
			if strings.HasPrefix(key, name+":") {
				pools = append(pools, p)
				delete(s.pools, key)
			}
		}
		var stopped []*mapping
		for id, m := range s.mappings {
			if m.FunctionName == name {
				stopped = append(stopped, m)
				delete(s.mappings, id)
			}
		}
		for _, m := range stopped {
			m.stopLocked()
		}
	case qualifier == latest:
		s.mu.Unlock()
		return errInvalidParameter("$LATEST version cannot be deleted without deleting the function.")
	case validVersion.MatchString(qualifier):
		i := slices.IndexFunc(f.versions, func(v *version) bool { return v.Number == qualifier })
		if i < 0 {
			s.mu.Unlock()
			return errFunctionNotFound(f.arn + ":" + qualifier)
		}
		for _, a := range f.aliases {
			if a.Version == qualifier || a.Weights[qualifier] > 0 {
				s.mu.Unlock()
				return errConflict("Unable to delete version because the following aliases reference it: [" + a.Name + "]")
			}
		}
		f.versions = slices.Delete(f.versions, i, i+1)
		pools = append(pools, s.takePoolsLocked(name, qualifier)...)
	default:
		s.mu.Unlock()
		return errInvalidParameter("Deletion of aliases is not supported by DeleteFunction; use DeleteAlias.")
	}
	s.mu.Unlock()
	for _, p := range pools {
		p.close(false)
	}
	s.removeUnusedCode()
	return nil
}

type listFunctionsOutput struct {
	Functions  []functionConfiguration
	NextMarker string `json:",omitempty"`
}

func (s *Service) listFunctions(marker string, maxItems int, allVersions bool) (listFunctionsOutput, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := slices.Sorted(maps.Keys(s.functions))
	var all []functionConfiguration
	for _, name := range names {
		f := s.functions[name]
		all = append(all, s.configurationLocked(f, f.latest, ""))
		if allVersions {
			for _, v := range f.versions {
				all = append(all, s.configurationLocked(f, v, ""))
			}
		}
	}
	items, next, err := pageOf(all, marker, maxItems, 50)
	if err != nil {
		return listFunctionsOutput{}, err
	}
	return listFunctionsOutput{Functions: nonNil(items), NextMarker: next}, nil
}

// pageOf returns the items from the position in marker on, at most max of
// them (def when max is 0), and the marker of the next page.
func pageOf[T any](items []T, marker string, maxItems, def int) ([]T, string, error) {
	start := 0
	if marker != "" {
		n, err := strconv.Atoi(marker)
		if err != nil || n < 0 || n > len(items) {
			return nil, "", errInvalidParameter("Invalid Marker: " + marker)
		}
		start = n
	}
	if maxItems <= 0 {
		maxItems = def
	}
	if maxItems > 10000 {
		return nil, "", errInvalidParameter("1 validation error detected: Value at 'maxItems' failed to satisfy constraint: Member must have value less than or equal to 10000")
	}
	end := min(start+maxItems, len(items))
	next := ""
	if end < len(items) {
		next = strconv.Itoa(end)
	}
	return items[start:end], next, nil
}

func nonNil[T any](items []T) []T {
	if items == nil {
		return []T{}
	}
	return items
}
