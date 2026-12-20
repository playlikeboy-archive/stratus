// Package lambda emulates AWS Lambda over its REST-JSON API: functions,
// versions, aliases, invocations, event source mappings and the stored
// configuration around them.
//
// stratus ships no language runtimes. A function runs in one of two ways:
// it is backed by an HTTP endpoint that speaks the protocol of the Lambda
// Runtime Interface Emulator (every AWS base image does, on port 8080), named
// by the manifest or by the function's "stratus:endpoint" tag; or it is a
// provided.al2/provided.al2023 function whose zip holds an executable
// bootstrap, which stratus starts as a child process and serves the Lambda
// Runtime API to. Any other function can be created, but not invoked.
package lambda

import (
	"cmp"
	"context"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/dynamodb"
	"github.com/stratus-emulator/stratus/internal/kinesis"
	"github.com/stratus-emulator/stratus/internal/s3"
	"github.com/stratus-emulator/stratus/internal/sns"
	"github.com/stratus-emulator/stratus/internal/sqs"
)

const (
	// EndpointTag is the tag that backs a function with an HTTP endpoint
	// speaking the Runtime Interface Emulator protocol, for example
	// "http://orders-fn:8080". It takes precedence over the function's code.
	EndpointTag = "stratus:endpoint"

	// ControlPath is the path, on the emulator's port, under which stratus
	// serves function URLs and the code of functions.
	ControlPath = "/_stratus/lambda/"

	latest = "$LATEST"

	defaultTimeout = 3
	defaultMemory  = 128
	maxTimeout     = 1800
	minMemory      = 128
	maxMemory      = 10240

	// maxPayload is the largest synchronous request or response payload.
	maxPayload = 6 * 1024 * 1024
	// maxAsyncPayload is the largest asynchronous request payload.
	maxAsyncPayload = 1024 * 1024
	// maxZipped is the largest zip accepted in a request.
	maxZipped = 50 * 1024 * 1024
	// maxUnzipped is the largest the files of a zip may add up to.
	maxUnzipped = 250 * 1024 * 1024

	// defaultInstances is how many processes of one native function version
	// run at most at once when the function has no reserved concurrency.
	defaultInstances = 10
	// accountConcurrency is the account's concurrency limit, as reported.
	accountConcurrency = 1000
)

var (
	validFunctionName = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	validAliasName    = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)
	validRole         = regexp.MustCompile(`^arn:(aws[a-zA-Z-]*)?:iam::\d{12}:role/?[a-zA-Z_0-9+=,.@\-_/]+$`)
	validVersion      = regexp.MustCompile(`^[0-9]+$`)
)

// Config is what a Lambda service is built from. The services it reads
// event sources from, reads code from and sends to may be nil: what needs
// them then fails with an error that says so.
type Config struct {
	Identity awsapi.Identity
	Clock    clock.Clock
	// Dir is an existing directory the service owns: function code is kept
	// in it, and native functions are unpacked under it.
	Dir string
	// AccessKeyID is the access key a function's process gets as
	// AWS_ACCESS_KEY_ID, so that its calls back to the emulator act in the
	// function's account. Empty: "stratus", which is the default account.
	AccessKeyID string
	// ControlPath is the path the service's ControlHandler is served at,
	// which the function URLs and code locations it hands out start with.
	// Empty: ControlPath, the default account's.
	ControlPath string

	SQS      *sqs.Service
	Kinesis  *kinesis.Service
	DynamoDB *dynamodb.Service
	SNS      *sns.Service
	S3       *s3.Service
}

// Service holds every function and event source mapping of one emulator.
type Service struct {
	identity awsapi.Identity
	clock    clock.Clock
	// authz is set when IAM enforcement is on; nil checks nothing.
	authz awsapi.Authorizer
	// faults is set when faults can be injected; nil injects none.
	faults awsapi.FaultInjector
	dir    string
	cfg    Config
	client *http.Client

	mu        sync.Mutex
	functions map[string]*function // by name
	mappings  map[string]*mapping  // by UUID
	inflight  map[string]int       // running invocations by function name
	pools     map[string]*pool     // native processes by function name and version
	observers []func(arn string)
	// work is the background work of the current state: asynchronous
	// invocations and pollers. Reset and Close cancel it.
	work *workGroup

	// retryDelays are the waits before the retries of an asynchronous
	// invocation; Lambda waits about one and then two minutes.
	retryDelays []time.Duration
	// streamRetryDelay is the first wait before a stream batch is retried;
	// it doubles up to maxStreamRetryDelay.
	streamRetryDelay    time.Duration
	maxStreamRetryDelay time.Duration
	// idlePoll is how long a stream poller waits when it found nothing.
	idlePoll time.Duration
	// batchPayload is the largest event an event source mapping sends:
	// the payload limit of a synchronous invocation.
	batchPayload int
}

// workGroup is background work that ends together.
type workGroup struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newWorkGroup() *workGroup {
	ctx, cancel := context.WithCancel(context.Background())
	return &workGroup{ctx: ctx, cancel: cancel}
}

// goLocked starts fn as part of the current work; the caller holds s.mu.
func (s *Service) goLocked(fn func(ctx context.Context)) {
	w := s.work
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		fn(w.ctx)
	}()
}

func (s *Service) goWork(fn func(ctx context.Context)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.goLocked(fn)
}

type function struct {
	name    string
	arn     string
	created time.Time

	latest      *version
	versions    []*version // published, oldest first
	nextVersion int
	aliases     map[string]*alias

	policy        []statement
	policyRev     string
	reserved      *int
	invokeConfigs map[string]*eventInvokeConfig // by qualifier, "$LATEST" for the unqualified
	urls          map[string]*urlConfig         // by qualifier, "" for the unqualified
	tags          map[string]string
}

// version is $LATEST or a published version: its settings and code.
type version struct {
	Number       string    `json:"number"`
	Settings     settings  `json:"settings"`
	Code         code      `json:"code"`
	LastModified time.Time `json:"lastModified"`
	RevisionID   string    `json:"revisionId"`
	Description  string    `json:"description,omitempty"` // of a published version
}

// settings are a function's configuration as set.
type settings struct {
	Runtime          string            `json:"runtime,omitempty"`
	Role             string            `json:"role"`
	Handler          string            `json:"handler,omitempty"`
	Description      string            `json:"description,omitempty"`
	Timeout          int               `json:"timeout"`
	MemorySize       int               `json:"memorySize"`
	Environment      map[string]string `json:"environment,omitempty"`
	Architectures    []string          `json:"architectures,omitempty"`
	Layers           []string          `json:"layers,omitempty"`
	PackageType      string            `json:"packageType"`
	DeadLetterTarget string            `json:"deadLetterTarget,omitempty"`
	KMSKeyArn        string            `json:"kmsKeyArn,omitempty"`
	TracingMode      string            `json:"tracingMode,omitempty"`
	EphemeralStorage int               `json:"ephemeralStorage,omitempty"`
	LogFormat        string            `json:"logFormat,omitempty"`
	LogGroup         string            `json:"logGroup,omitempty"`
	VpcConfig        []byte            `json:"vpcConfig,omitempty"`
	ImageConfig      []byte            `json:"imageConfig,omitempty"`
	FileSystems      []byte            `json:"fileSystems,omitempty"`
}

// code is a function's code: a zip kept in a file named by its digest, or
// a container image that only an endpoint can run.
type code struct {
	Sha256   string `json:"sha256"` // base64, as CodeSha256
	Size     int64  `json:"size"`
	File     string `json:"file,omitempty"` // hex digest; the zip is code/<file>.zip
	ImageURI string `json:"imageUri,omitempty"`
}

type alias struct {
	Name        string             `json:"name"`
	Version     string             `json:"version"`
	Description string             `json:"description,omitempty"`
	Weights     map[string]float64 `json:"weights,omitempty"`
	RevisionID  string             `json:"revisionId"`
}

type statement struct {
	Sid       string         `json:"Sid"`
	Effect    string         `json:"Effect"`
	Principal any            `json:"Principal"`
	Action    string         `json:"Action"`
	Resource  string         `json:"Resource"`
	Condition map[string]any `json:"Condition,omitempty"`
}

type eventInvokeConfig struct {
	MaxRetries   *int      `json:"maxRetries,omitempty"`
	MaxAge       *int      `json:"maxAge,omitempty"`
	OnSuccess    string    `json:"onSuccess,omitempty"`
	OnFailure    string    `json:"onFailure,omitempty"`
	LastModified time.Time `json:"lastModified"`
}

type urlConfig struct {
	AuthType     string    `json:"authType"`
	InvokeMode   string    `json:"invokeMode,omitempty"`
	Cors         []byte    `json:"cors,omitempty"`
	URL          string    `json:"url"`
	Created      time.Time `json:"created"`
	LastModified time.Time `json:"lastModified"`
}

// New returns a Lambda service. Close stops what it runs.
func New(cfg Config) *Service {
	if cfg.Clock == nil {
		cfg.Clock = clock.System{}
	}
	s := &Service{
		identity: cfg.Identity, clock: cfg.Clock, dir: cfg.Dir, cfg: cfg,
		client:    &http.Client{},
		functions: map[string]*function{}, mappings: map[string]*mapping{},
		inflight: map[string]int{}, pools: map[string]*pool{},
		work:                newWorkGroup(),
		retryDelays:         []time.Duration{time.Second, 2 * time.Second},
		streamRetryDelay:    500 * time.Millisecond,
		maxStreamRetryDelay: 5 * time.Second,
		idlePoll:            250 * time.Millisecond,
		batchPayload:        maxPayload,
	}
	// Unpacked code of an earlier run is unpacked again when needed.
	_ = os.RemoveAll(filepath.Join(s.dir, "run"))
	return s
}

// controlPath is the path ControlHandler is served at.
func (s *Service) controlPath() string { return cmp.Or(s.cfg.ControlPath, ControlPath) }

func (s *Service) Name() string         { return "lambda" }
func (s *Service) TargetPrefix() string { return "" }

// OnFunctionARN registers fn to be called with every ARN a function can be
// invoked by, as it becomes one: the function's, its versions' and its
// aliases'. It is called outside the service's lock. The ARNs of functions
// that exist already are passed at once.
func (s *Service) OnFunctionARN(fn func(arn string)) {
	s.mu.Lock()
	s.observers = append(s.observers, fn)
	var arns []string
	for _, f := range s.functions {
		arns = append(arns, f.invokableARNs()...)
	}
	s.mu.Unlock()
	for _, arn := range arns {
		fn(arn)
	}
}

func (s *Service) announce(arns ...string) {
	s.mu.Lock()
	observers := s.observers
	s.mu.Unlock()
	for _, fn := range observers {
		for _, arn := range arns {
			fn(arn)
		}
	}
}

func (f *function) invokableARNs() []string {
	arns := []string{f.arn, f.arn + ":" + latest}
	for _, v := range f.versions {
		arns = append(arns, f.arn+":"+v.Number)
	}
	for name := range f.aliases {
		arns = append(arns, f.arn+":"+name)
	}
	return arns
}

// Reset drops every function and mapping, stops the pollers and the
// asynchronous invocations, and kills the native processes. Registered
// observers stay: they are wiring, not state.
func (s *Service) Reset() {
	s.mu.Lock()
	old, pools := s.work, s.pools
	s.functions = map[string]*function{}
	s.mappings = map[string]*mapping{}
	s.inflight = map[string]int{}
	s.pools = map[string]*pool{}
	s.work = newWorkGroup()
	s.mu.Unlock()
	stopWork(old, pools)
	s.removeUnusedCode()
}

// Close stops everything the service runs: pollers, asynchronous
// invocations and native processes. The service must not be used after it.
func (s *Service) Close() {
	s.mu.Lock()
	old, pools := s.work, s.pools
	s.pools = map[string]*pool{}
	s.work = newWorkGroup()
	s.work.cancel()
	s.mu.Unlock()
	stopWork(old, pools)
}

func stopWork(w *workGroup, pools map[string]*pool) {
	w.cancel()
	for _, p := range pools {
		p.close(true)
	}
	w.wg.Wait()
}

func (s *Service) functionARN(name string) string {
	return s.identity.ARN("lambda", "function:"+name)
}

func (s *Service) now() time.Time { return s.clock.Now() }

// timestamp is how Lambda writes LastModified.
func timestamp(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000+0000")
}

// parseFunctionRef splits a function name as the API takes it: a name, a
// name with a qualifier, a partial ARN ("123456789012:function:name") or a
// full ARN, each with an optional ":qualifier".
func (s *Service) parseFunctionRef(ref string) (name, qualifier string, err error) {
	parts := strings.Split(ref, ":")
	switch {
	case len(parts) >= 7 && parts[0] == "arn":
		if parts[2] != "lambda" || parts[5] != "function" || len(parts) > 8 {
			return "", "", errInvalidParameter("1 validation error detected: Value '" + ref + "' at 'functionName' failed to satisfy constraint")
		}
		if parts[3] != s.identity.Region || parts[4] != s.identity.Account {
			return "", "", errFunctionNotFound(ref)
		}
		name = parts[6]
		if len(parts) == 8 {
			qualifier = parts[7]
		}
	case len(parts) >= 3 && parts[1] == "function":
		if parts[0] != s.identity.Account || len(parts) > 4 {
			return "", "", errFunctionNotFound(ref)
		}
		name = parts[2]
		if len(parts) == 4 {
			qualifier = parts[3]
		}
	case len(parts) <= 2:
		name = parts[0]
		if len(parts) == 2 {
			qualifier = parts[1]
		}
	default:
		return "", "", errInvalidParameter("1 validation error detected: Value '" + ref + "' at 'functionName' failed to satisfy constraint")
	}
	if !validFunctionName.MatchString(name) {
		return "", "", errInvalidParameter("1 validation error detected: Value '" + ref +
			"' at 'functionName' failed to satisfy constraint: Member must satisfy regular expression pattern: (arn:(aws[a-zA-Z-]*)?:lambda:)?([a-z]{2}(-gov)?-[a-z]+-\\d{1}:)?(\\d{12}:)?(function:)?([a-zA-Z0-9-_]+)(:(\\$LATEST|[a-zA-Z0-9-_]+))?")
	}
	if qualifier == "" && len(parts) > 1 && (len(parts) == 2 || len(parts) == 4 || len(parts) == 8) {
		return "", "", errInvalidParameter("The qualifier of " + ref + " is empty")
	}
	return name, qualifier, nil
}

// resolveRef parses a function reference and a Qualifier parameter, which
// must agree when both name one.
func (s *Service) resolveRef(ref, qualifierParam string) (name, qualifier string, err error) {
	name, qualifier, err = s.parseFunctionRef(ref)
	if err != nil {
		return "", "", err
	}
	if qualifierParam != "" {
		if qualifier != "" && qualifier != qualifierParam {
			return "", "", errInvalidParameter("The derived qualifier from the function name does not match the specified qualifier.")
		}
		qualifier = qualifierParam
	}
	return name, qualifier, nil
}

// functionLocked finds a function by name.
func (s *Service) functionLocked(name string) (*function, error) {
	f, ok := s.functions[name]
	if !ok {
		return nil, errFunctionNotFound(s.functionARN(name))
	}
	return f, nil
}

// versionLocked finds the version a qualifier names: "" and $LATEST are
// $LATEST, a number a published version, anything else an alias, which
// resolves to its version. It also returns the alias, if one was named.
func (f *function) versionLocked(qualifier string) (*version, *alias, error) {
	switch {
	case qualifier == "" || qualifier == latest:
		return f.latest, nil, nil
	case validVersion.MatchString(qualifier):
		for _, v := range f.versions {
			if v.Number == qualifier {
				return v, nil, nil
			}
		}
		return nil, nil, errFunctionNotFound(f.arn + ":" + qualifier)
	default:
		a, ok := f.aliases[qualifier]
		if !ok {
			return nil, nil, errFunctionNotFound(f.arn + ":" + qualifier)
		}
		v, _, err := f.versionLocked(a.Version)
		return v, a, err
	}
}

// endpoint is the RIE endpoint a function's tag names; empty: none.
func (f *function) endpoint() string {
	return strings.TrimRight(f.tags[EndpointTag], "/")
}
