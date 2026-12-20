// Package stratustest runs a stratus emulator inside a Go test, on a loopback
// port, with no container and no external process.
package stratustest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/fault"
	"github.com/stratus-emulator/stratus/internal/manifest"
	"github.com/stratus-emulator/stratus/internal/server"
)

// The default account and the region of every emulator. Clients may use any
// credentials: they act in Account, unless their access key names another
// account (see Credentials).
const (
	Account = awsapi.DefaultAccount
	Region  = awsapi.DefaultRegion
)

// Credentials returns credentials that act in the account with the id, 12
// digits: the access key id is the account id. An emulator holds any number
// of accounts side by side; an account exists from its first use.
//
//	a := sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.Credentials = stratustest.Credentials("111111111111") })
//	b := sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.Credentials = stratustest.Credentials("222222222222") })
func Credentials(account string) aws.CredentialsProvider {
	return aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: account, SecretAccessKey: "stratus", Source: "stratustest"}, nil
	})
}

// Accounts lists the accounts the emulator holds, the default one first: it
// and those the manifest declares, and every account used since.
func (s *Server) Accounts() []string { return s.inner.Accounts() }

// Server is a running emulator.
type Server struct {
	// URL is the endpoint to point AWS clients at.
	URL string

	tb     testing.TB
	inner  *server.Server
	client *http.Client
}

// Client is an HTTP client that trusts the emulator's certificate when it
// was started WithTLS.
func (s *Server) Client() *http.Client { return s.client }

type options struct {
	manifest    manifest.Manifest
	tls         bool
	ttlInterval time.Duration

	scheduleInterval time.Duration
	iam              server.IAMMode
	capacity         bool
}

// Option configures Start.
type Option func(testing.TB, *options)

// WithManifest starts the emulator with the resources of the YAML manifest.
func WithManifest(yaml string) Option {
	return func(tb testing.TB, o *options) {
		tb.Helper()
		m, err := manifest.Parse([]byte(yaml))
		if err != nil {
			tb.Fatalf("stratustest: manifest: %v", err)
		}
		o.manifest = m
	}
}

// WithManifestFile starts the emulator with the resources of the manifest file.
func WithManifestFile(path string) Option {
	return func(tb testing.TB, o *options) {
		tb.Helper()
		m, err := manifest.Load(path)
		if err != nil {
			tb.Fatalf("stratustest: %v", err)
		}
		o.manifest = m
	}
}

// WithTTLInterval deletes expired DynamoDB items in the background every d,
// as DynamoDB does. Without it they are deleted only by Server.ExpireTTL.
func WithTTLInterval(d time.Duration) Option {
	return func(_ testing.TB, o *options) { o.ttlInterval = d }
}

// WithTLS serves the emulator over HTTPS; AWS clients must then use
// Server.Client, which trusts its certificate. The AWS SDK streams a request
// body it cannot rewind only over HTTPS.
func WithTLS() Option {
	return func(_ testing.TB, o *options) { o.tls = true }
}

// Start runs an emulator until the test ends.
func Start(tb testing.TB, opts ...Option) *Server {
	tb.Helper()
	var o options
	for _, opt := range opts {
		opt(tb, &o)
	}
	inner, err := server.New(server.Config{Manifest: o.manifest, DataDir: tb.TempDir(), TTLInterval: o.ttlInterval, ScheduleInterval: o.scheduleInterval, IAM: o.iam, EnforceCapacity: o.capacity})
	if err != nil {
		tb.Fatalf("stratustest: %v", err)
	}
	// Registered first, so it runs after the HTTP server has stopped.
	tb.Cleanup(func() { _ = inner.Close() })
	ts := httptest.NewUnstartedServer(inner)
	// HTTP/2 as the stratus binary serves it: negotiated over TLS, and with
	// prior knowledge (h2c) over plain HTTP.
	ts.EnableHTTP2 = true
	ts.Config.Protocols = new(http.Protocols)
	ts.Config.Protocols.SetHTTP1(true)
	ts.Config.Protocols.SetUnencryptedHTTP2(true)
	if o.tls {
		ts.StartTLS()
	} else {
		ts.Start()
	}
	tb.Cleanup(func() {
		// Wake long-polling receivers first: Close waits for open requests.
		ts.CloseClientConnections()
		ts.Close()
	})
	return &Server{URL: ts.URL, tb: tb, inner: inner, client: ts.Client()}
}

// Reset returns the emulator to the state it started in: all data is dropped
// and the manifest's resources are created again.
func (s *Server) Reset() {
	s.tb.Helper()
	if err := s.inner.Reset(); err != nil {
		s.tb.Fatalf("stratustest: reset: %v", err)
	}
}

// ExpireTTL deletes the DynamoDB items whose TTL attribute is in the past, as
// DynamoDB does in the background, and returns how many it deleted.
func (s *Server) ExpireTTL() int { return s.inner.ExpireTTL() }

// WithScheduleInterval fires the EventBridge scheduled rules and EventBridge
// Scheduler schedules whose time has come every d, in the background.
// Without it they fire only through Server.FireSchedules.
func WithScheduleInterval(d time.Duration) Option {
	return func(_ testing.TB, o *options) { o.scheduleInterval = d }
}

// FireSchedules fires every enabled EventBridge scheduled rule and
// EventBridge Scheduler schedule now, whether its time has come or not, and
// returns how many fired. Their targets have the event when it returns.
func (s *Server) FireSchedules() int { return s.inner.FireSchedules() }

// WithIAMEnforcement evaluates IAM policies on every request, as stratus
// -enforce-iam does: a request its caller's policies do not allow is denied
// with the service's AccessDenied error. The requests of an access key the
// emulator did not issue, such as those of Credentials, are the account's
// root user and are always allowed; create an IAM user and an access key,
// or assume a role, to act as a principal that policies restrict.
func WithIAMEnforcement() Option {
	return func(_ testing.TB, o *options) { o.iam = server.IAMEnforce }
}

// WithIAMLog evaluates IAM policies on every request but denies nothing, as
// stratus -enforce-iam=log does: Server.IAMDenials lists what enforcement
// would have denied.
func WithIAMLog() Option {
	return func(_ testing.TB, o *options) { o.iam = server.IAMLog }
}

// IAMDenial is a request that IAM enforcement denied or, in the log mode,
// would have denied.
type IAMDenial struct {
	// Account is the account of the caller.
	Account string
	// Principal is the ARN of the caller; "anonymous" for an unsigned
	// request.
	Principal string
	// Action and Resource are the missing permission: the IAM action and
	// the ARN it was needed on.
	Action, Resource string
	// Reason says which policy decided: for example "ImplicitDeny: no
	// identity-based policy allows the action".
	Reason string
	// Message is the message of the AccessDenied error.
	Message string
	// Count is how many times the same permission was missing.
	Count int
	// Enforced is false in the log mode: the request was allowed.
	Enforced bool
}

// IAMDenials lists the requests IAM enforcement denied or, in the log
// mode, would have denied, oldest first; one entry for each principal,
// action and resource. It is empty without WithIAMEnforcement or WithIAMLog.
func (s *Server) IAMDenials() []IAMDenial {
	denials := s.inner.IAMDenials()
	out := make([]IAMDenial, len(denials))
	for i, d := range denials {
		out[i] = IAMDenial{Account: d.Account, Principal: d.Principal, Action: d.Action, Resource: d.Resource,
			Reason: d.Reason, Message: d.Message, Count: d.Count, Enforced: d.Enforced}
	}
	return out
}

// WithCapacityEnforcement throttles what exceeds the capacity of a resource,
// as stratus -enforce-capacity does and as AWS does: DynamoDB refuses the
// reads and writes beyond the provisioned throughput of a table or a global
// secondary index with a ProvisionedThroughputExceededException, and
// returns the rest of a batch as unprocessed; Kinesis refuses what exceeds
// the limits of a shard of a stream in the provisioned mode. Without it
// nothing is ever throttled. Tables in the PAY_PER_REQUEST mode and streams
// in the ON_DEMAND mode are never throttled.
//
// The AWS SDKs retry a throttled request: a client that should see the
// error needs its retries turned off (RetryMaxAttempts: 1).
func WithCapacityEnforcement() Option {
	return func(_ testing.TB, o *options) { o.capacity = true }
}

// The kinds of a Fault.
const (
	// FaultThrottling is the service refusing a call because too many were
	// made: DynamoDB's ProvisionedThroughputExceededException, S3's
	// SlowDown, Lambda's TooManyRequestsException...
	FaultThrottling = fault.Throttling
	// FaultInternalError is a failure inside the service, an HTTP 500:
	// DynamoDB's InternalServerError, S3's InternalError...
	FaultInternalError = fault.InternalError
	// FaultUnavailable is the service being unavailable, an HTTP 503.
	FaultUnavailable = fault.Unavailable
	// FaultError is the error the Fault spells out in Code, Status and
	// Message.
	FaultError = fault.Error
)

// Fault makes the API calls it matches fail, answer late, or both. It is
// for the failures a test cannot provoke: throttling, internal errors, a
// service that is unavailable. The error is the service's own, in its own
// wire format, so an SDK reports and retries it as it does the real one.
type Fault struct {
	// ID names the fault once it is injected.
	ID string

	// Service is the service whose calls fail, by its name in a credential
	// scope: "dynamodb", "sqs", "s3", "lambda", "states"... "*" is every
	// service.
	Service string
	// Operation is the API operation, such as "PutItem"; empty is every
	// operation of the service.
	Operation string
	// Resource is a resource the call names: its ARN, a pattern of it with
	// "*", or its name, such as a table's or a queue's. Empty is every
	// call.
	Resource string
	// Account is the account the call acts in; empty is every account.
	Account string

	// Kind is the failure: FaultThrottling, FaultInternalError or
	// FaultUnavailable, each answered with the service's own error for it,
	// or FaultError. Empty with a Code is FaultError; empty without one
	// fails nothing, and the fault only delays.
	Kind string
	// Code, Status and Message are the error's code, HTTP status and
	// message, in place of those of the kind.
	Code    string
	Status  int
	Message string

	// Count is how many calls fail, after which the fault is gone; 0 is
	// every call until the fault is removed.
	Count int
	// Probability is the chance, above 0 and up to 1, that a matching call
	// fails; 0 is always.
	Probability float64
	// Delay is how long a call the fault applies to waits for its answer.
	Delay time.Duration

	// Hits is how many calls the fault has applied to.
	Hits int
}

// InjectFault adds a fault and returns its id. The calls it matches fail
// from then on; of several faults that match a call, the oldest applies.
// The calls the emulator makes itself, as when EventBridge delivers to a
// queue or a Lambda event source mapping polls one, never fail.
//
// The AWS SDKs retry throttling and server errors: give the fault a Count
// below the client's attempts to test that a retry succeeds, or turn the
// client's retries off (RetryMaxAttempts: 1) to see the error.
func (s *Server) InjectFault(f Fault) string {
	s.tb.Helper()
	rule, err := s.inner.AddFault(server.FaultRule{
		Service: f.Service, Operation: f.Operation, Resource: f.Resource, Account: f.Account,
		Kind: f.Kind, Code: f.Code, Status: f.Status, Message: f.Message,
		Count: f.Count, Probability: f.Probability, Delay: fault.Duration(f.Delay),
	})
	if err != nil {
		s.tb.Fatalf("stratustest: fault: %v", err)
	}
	return rule.ID
}

// Faults lists the faults, oldest first. A fault whose Count is used up is
// gone.
func (s *Server) Faults() []Fault {
	rules := s.inner.Faults()
	out := make([]Fault, len(rules))
	for i, r := range rules {
		out[i] = Fault{
			ID: r.ID, Service: r.Service, Operation: r.Operation, Resource: r.Resource, Account: r.Account,
			Kind: r.Kind, Code: r.Code, Status: r.Status, Message: r.Message,
			Count: r.Count, Probability: r.Probability, Delay: time.Duration(r.Delay), Hits: r.Hits,
		}
	}
	return out
}

// RemoveFault removes the fault with the id InjectFault returned, and
// reports whether it was still there.
func (s *Server) RemoveFault(id string) bool { return s.inner.RemoveFault(id) }

// ClearFaults removes every fault, the manifest's included.
func (s *Server) ClearFaults() { s.inner.ClearFaults() }
