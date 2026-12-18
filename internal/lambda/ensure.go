package lambda

import (
	"cmp"
	"maps"
	"slices"
)

// FunctionSpec is a function as a manifest declares it.
type FunctionSpec struct {
	Name string
	// Endpoint backs the function with an HTTP endpoint speaking the
	// Runtime Interface Emulator protocol; it is kept as the EndpointTag tag.
	Endpoint string
	Runtime  string
	Handler  string
	// Zip is the function's code; nil for a function with an endpoint and
	// no code.
	Zip         []byte
	ImageURI    string
	Role        string
	Description string
	Environment map[string]string
	Timeout     int // seconds; 0: Lambda's default of 3
	MemorySize  int // MB; 0: Lambda's default of 128
	Tags        map[string]string
}

// defaultImage is the image URI of a function declared with an endpoint
// and neither code nor a runtime.
const defaultImage = "stratus/endpoint:latest"

// EnsureFunction creates the function, or gives the function of that name,
// as after a restore, the spec's code and configuration.
func (s *Service) EnsureFunction(spec FunctionSpec) error {
	role := cmp.Or(spec.Role, "arn:aws:iam::"+s.identity.Account+":role/stratus-lambda")
	tags := maps.Clone(spec.Tags)
	if tags == nil {
		tags = map[string]string{}
	}
	if spec.Endpoint != "" {
		tags[EndpointTag] = spec.Endpoint
	}
	packageType := "Zip"
	in := codeInput{ZipFile: spec.Zip}
	if spec.Zip == nil {
		if spec.Runtime == "" || spec.ImageURI != "" {
			packageType = "Image"
			in = codeInput{ImageUri: cmp.Or(spec.ImageURI, defaultImage)}
		}
	}
	var env *environmentInput
	if spec.Environment != nil {
		env = &environmentInput{Variables: spec.Environment}
	}
	timeout, memory := cmp.Or(spec.Timeout, defaultTimeout), cmp.Or(spec.MemorySize, defaultMemory)
	if !s.FunctionExists(spec.Name) {
		_, err := s.createFunction(createFunctionInput{
			FunctionName: spec.Name, Runtime: spec.Runtime, Role: role, Handler: spec.Handler, Code: in,
			Description: spec.Description, Timeout: &timeout, MemorySize: &memory, Environment: env, Tags: tags,
			PackageType: packageType,
		})
		return err
	}
	s.mu.Lock()
	f := s.functions[spec.Name]
	same := f != nil && f.latest.Settings.PackageType == packageType
	var current code
	if f != nil {
		current = f.latest.Code
	}
	s.mu.Unlock()
	if !same {
		if err := s.deleteFunction(spec.Name, ""); err != nil {
			return err
		}
		return s.EnsureFunction(spec)
	}
	if want := s.codeDigest(in); want != current.Sha256 {
		if _, err := s.updateFunctionCode(spec.Name, updateCodeInput{codeInput: in}); err != nil {
			return err
		}
	}
	description, handler, runtime := spec.Description, spec.Handler, spec.Runtime
	vars := spec.Environment
	if vars == nil {
		vars = map[string]string{}
	}
	if _, err := s.updateFunctionConfiguration(spec.Name, updateConfigurationInput{
		Role: &role, Handler: &handler, Description: &description, Timeout: &timeout, MemorySize: &memory,
		Runtime: &runtime, Environment: &environmentInput{Variables: vars},
	}); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if f, ok := s.functions[spec.Name]; ok {
		if spec.Endpoint == "" {
			delete(f.tags, EndpointTag)
		}
		maps.Copy(f.tags, tags)
	}
	return nil
}

func (s *Service) codeDigest(in codeInput) string {
	if in.ImageUri != "" {
		return digestBase64([]byte(in.ImageUri))
	}
	return digestBase64(in.ZipFile)
}

// SourceSpec is an event source mapping as a manifest declares it.
type SourceSpec struct {
	// ARN is the queue's, the stream's or the DynamoDB stream's ARN.
	ARN              string
	BatchSize        int // 0: the default of the source
	WindowSeconds    int
	StartingPosition string // streams; empty: TRIM_HORIZON
	Enabled          *bool
	// ReportBatchItemFailures enables partial batch responses.
	ReportBatchItemFailures bool
	MaximumRetryAttempts    *int
	BisectOnFunctionError   bool
}

// EnsureEventSource creates the mapping of the source to the function, or
// gives the mapping between them, as after a restore, the spec's settings.
func (s *Service) EnsureEventSource(function string, spec SourceSpec) error {
	in := mappingInput{EventSourceArn: spec.ARN, FunctionName: function, Enabled: spec.Enabled,
		MaximumRetryAttempts: spec.MaximumRetryAttempts}
	if spec.BatchSize > 0 {
		in.BatchSize = &spec.BatchSize
	}
	window := spec.WindowSeconds
	in.MaximumBatchingWindowInSeconds = &window
	in.FunctionResponseTypes = []string{}
	if spec.ReportBatchItemFailures {
		in.FunctionResponseTypes = []string{"ReportBatchItemFailures"}
	}
	bisect := spec.BisectOnFunctionError
	s.mu.Lock()
	var existing *mapping
	for _, m := range s.mappings {
		if m.EventSourceArn == spec.ARN && m.FunctionName == function && m.Qualifier == "" {
			existing = m
		}
	}
	kind := ""
	if existing != nil {
		kind = existing.Kind
	}
	s.mu.Unlock()
	if existing == nil {
		var err error
		if kind, err = s.sourceOf(spec.ARN); err != nil {
			return err
		}
	}
	if kind != sourceSQS {
		in.StartingPosition = cmp.Or(spec.StartingPosition, "TRIM_HORIZON")
		in.BisectBatchOnFunctionError = &bisect
		if in.MaximumRetryAttempts == nil {
			unlimited := -1
			in.MaximumRetryAttempts = &unlimited
		}
	}
	if existing == nil {
		_, err := s.createMapping(in)
		return err
	}
	enabled := spec.Enabled == nil || *spec.Enabled
	in.Enabled = &enabled
	in.FunctionName = ""
	s.mu.Lock()
	unchanged := existing.Enabled == enabled && existing.BatchSize == cmp.Or(spec.BatchSize, existing.BatchSize) &&
		existing.Window == window && slices.Equal(existing.FunctionResponseTypes, in.FunctionResponseTypes) &&
		(kind == sourceSQS || (existing.Bisect == bisect && existing.MaxRetries == *in.MaximumRetryAttempts))
	uuid := existing.UUID
	s.mu.Unlock()
	if unchanged {
		return nil
	}
	_, err := s.updateMapping(uuid, in)
	return err
}
