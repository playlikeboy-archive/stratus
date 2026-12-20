// Package stratus runs the stratus AWS emulator in a container for tests,
// with Testcontainers for Go.
//
//	ctr, err := stratus.Run(ctx, stratus.DefaultImage, stratus.WithManifestYAML(`
//	sqs:
//	  queues:
//	    - name: jobs
//	`))
//	defer testcontainers.TerminateContainer(ctr)
//	endpoint, err := ctr.BaseEndpoint(ctx) // http://127.0.0.1:<port>, for any AWS SDK
//
// The container is ready once every resource of the manifest exists.
package stratus

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	port         = "4566/tcp"
	manifestPath = "/manifest.yaml"
)

// Container is a running stratus.
type Container struct {
	testcontainers.Container
}

// Run starts stratus from img and waits until the resources of its manifest,
// if it has one, exist.
func Run(ctx context.Context, img string, opts ...testcontainers.ContainerCustomizer) (*Container, error) {
	moduleOpts := []testcontainers.ContainerCustomizer{
		testcontainers.WithExposedPorts(port),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/_stratus/ready").WithPort(port).WithStartupTimeout(time.Minute)),
	}
	moduleOpts = append(moduleOpts, opts...)

	ctr, err := testcontainers.Run(ctx, img, moduleOpts...)
	var c *Container
	if ctr != nil {
		c = &Container{Container: ctr}
	}
	if err != nil {
		return c, fmt.Errorf("run stratus: %w", err)
	}
	return c, nil
}

// WithManifest starts stratus with the resources of the manifest file at
// path, on the host.
func WithManifest(path string) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		req.Files = append(req.Files, testcontainers.ContainerFile{
			HostFilePath: path, ContainerFilePath: manifestPath, FileMode: 0o644,
		})
		req.Cmd = append(req.Cmd, "-manifest", manifestPath)
		return nil
	}
}

// WithManifestYAML starts stratus with the resources of a manifest given as
// YAML, for a manifest written in the test itself.
func WithManifestYAML(yaml string) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		req.Files = append(req.Files, testcontainers.ContainerFile{
			Reader: strings.NewReader(yaml), ContainerFilePath: manifestPath, FileMode: 0o644,
		})
		req.Cmd = append(req.Cmd, "-manifest", manifestPath)
		return nil
	}
}

// WithTTLInterval makes stratus delete expired DynamoDB items every interval,
// as DynamoDB does in the background.
func WithTTLInterval(interval time.Duration) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		req.Cmd = append(req.Cmd, "-ttl-interval", interval.String())
		return nil
	}
}

// WithAccount sets the id of the default account, 12 digits: the account of
// every request whose access key names no other account. Without it the
// default account is 000000000000.
//
// stratus holds any number of accounts side by side. A request acts in the
// account its access key names: an access key id of 12 digits is the
// account id, so two clients with the access keys "111111111111" and
// "222222222222" work in two accounts. The manifest declares the resources
// of further accounts under "accounts:".
func WithAccount(id string) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		req.Cmd = append(req.Cmd, "-account", id)
		return nil
	}
}

// WithIAMEnforcement makes stratus evaluate IAM policies on every request
// (-enforce-iam): a request its caller's policies do not allow is denied
// with the service's AccessDenied error. The requests of an access key
// stratus did not issue are the account's root user and are always
// allowed; create an IAM user and an access key, or assume a role, to act
// as a principal that policies restrict.
func WithIAMEnforcement() testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		req.Cmd = append(req.Cmd, "-enforce-iam")
		return nil
	}
}

// WithIAMLog makes stratus evaluate IAM policies on every request but deny
// nothing (-enforce-iam=log): IAMDenials lists what enforcement would have
// denied.
func WithIAMLog() testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		req.Cmd = append(req.Cmd, "-enforce-iam=log")
		return nil
	}
}

// IAMDenial is a request that IAM enforcement denied or, in the log mode,
// would have denied.
type IAMDenial struct {
	// Account is the account of the caller.
	Account string `json:"account"`
	// Principal is the ARN of the caller; "anonymous" for an unsigned
	// request.
	Principal string `json:"principal"`
	// Action and Resource are the missing permission: the IAM action and
	// the ARN it was needed on.
	Action   string `json:"action"`
	Resource string `json:"resource"`
	// Reason says which policy decided.
	Reason string `json:"reason"`
	// Message is the message of the AccessDenied error.
	Message string `json:"message"`
	// Count is how many times the same permission was missing.
	Count int `json:"count"`
	// Enforced is false in the log mode: the request was allowed.
	Enforced bool `json:"enforced"`
}

// IAMDenials lists the requests IAM enforcement denied or, in the log
// mode, would have denied, oldest first; one entry for each principal,
// action and resource. It is empty without WithIAMEnforcement or WithIAMLog.
func (c *Container) IAMDenials(ctx context.Context) ([]IAMDenial, error) {
	endpoint, err := c.BaseEndpoint(ctx)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/_stratus/iam/denials", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("GET /_stratus/iam/denials: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET /_stratus/iam/denials: %s", resp.Status)
	}
	var body struct{ Denials []IAMDenial }
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("IAM denials: %w", err)
	}
	return body.Denials, nil
}

// WithCapacityEnforcement makes stratus throttle what exceeds the capacity
// of a resource (-enforce-capacity), as AWS does: DynamoDB refuses the reads
// and writes beyond the provisioned throughput of a table or a global
// secondary index with a ProvisionedThroughputExceededException, and
// returns the rest of a batch as unprocessed; Kinesis refuses what exceeds
// the limits of a shard of a stream in the provisioned mode. Without it
// nothing is ever throttled. It needs a stratus newer than 0.4.0.
func WithCapacityEnforcement() testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		req.Cmd = append(req.Cmd, "-enforce-capacity")
		return nil
	}
}

// The kinds of a Fault.
const (
	// FaultThrottling is the service refusing a call because too many were
	// made: DynamoDB's ProvisionedThroughputExceededException, S3's
	// SlowDown, Lambda's TooManyRequestsException...
	FaultThrottling = "throttling"
	// FaultInternalError is a failure inside the service, an HTTP 500.
	FaultInternalError = "internal-error"
	// FaultUnavailable is the service being unavailable, an HTTP 503.
	FaultUnavailable = "service-unavailable"
	// FaultError is the error the Fault spells out in Code, Status and
	// Message.
	FaultError = "error"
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

// faultWire is a Fault as /_stratus/faults reads and writes it.
type faultWire struct {
	ID          string  `json:"id,omitempty"`
	Service     string  `json:"service"`
	Operation   string  `json:"operation,omitempty"`
	Resource    string  `json:"resource,omitempty"`
	Account     string  `json:"account,omitempty"`
	Kind        string  `json:"kind,omitempty"`
	Code        string  `json:"code,omitempty"`
	Status      int     `json:"status,omitempty"`
	Message     string  `json:"message,omitempty"`
	Count       int     `json:"count,omitempty"`
	Probability float64 `json:"probability,omitempty"`
	Delay       string  `json:"delay,omitempty"`
	Hits        int     `json:"hits,omitempty"`
}

func (w faultWire) fault() Fault {
	delay, _ := time.ParseDuration(w.Delay) // stratus writes a duration, or nothing
	return Fault{
		ID: w.ID, Service: w.Service, Operation: w.Operation, Resource: w.Resource, Account: w.Account,
		Kind: w.Kind, Code: w.Code, Status: w.Status, Message: w.Message,
		Count: w.Count, Probability: w.Probability, Delay: delay, Hits: w.Hits,
	}
}

// InjectFault adds a fault and returns it as stratus keeps it, with its ID.
// The calls it matches fail from then on; of several faults that match a
// call, the oldest applies. The calls stratus makes itself, as when
// EventBridge delivers to a queue, never fail. It needs a stratus newer
// than 0.4.0.
//
// The AWS SDKs retry throttling and server errors: give the fault a Count
// below the client's attempts to test that a retry succeeds, or turn the
// client's retries off to see the error.
func (c *Container) InjectFault(ctx context.Context, f Fault) (Fault, error) {
	wire := faultWire{
		Service: f.Service, Operation: f.Operation, Resource: f.Resource, Account: f.Account,
		Kind: f.Kind, Code: f.Code, Status: f.Status, Message: f.Message,
		Count: f.Count, Probability: f.Probability,
	}
	if f.Delay != 0 {
		wire.Delay = f.Delay.String()
	}
	body, err := json.Marshal(wire)
	if err != nil {
		return Fault{}, err
	}
	resp, err := c.control(ctx, http.MethodPost, "/_stratus/faults", bytes.NewReader(body))
	if err != nil {
		return Fault{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		var problem struct{ Error string }
		_ = json.NewDecoder(resp.Body).Decode(&problem)
		return Fault{}, fmt.Errorf("POST /_stratus/faults: %s: %s", resp.Status, problem.Error)
	}
	var added faultWire
	if err := json.NewDecoder(resp.Body).Decode(&added); err != nil {
		return Fault{}, fmt.Errorf("fault: %w", err)
	}
	return added.fault(), nil
}

// Faults lists the faults, oldest first. A fault whose Count is used up is
// gone.
func (c *Container) Faults(ctx context.Context) ([]Fault, error) {
	resp, err := c.control(ctx, http.MethodGet, "/_stratus/faults", nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET /_stratus/faults: %s", resp.Status)
	}
	var body struct{ Faults []faultWire }
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("faults: %w", err)
	}
	faults := make([]Fault, len(body.Faults))
	for i, w := range body.Faults {
		faults[i] = w.fault()
	}
	return faults, nil
}

// RemoveFault removes the fault with the ID InjectFault gave it. Removing a
// fault that is gone, because its Count is used up, is no error.
func (c *Container) RemoveFault(ctx context.Context, id string) error {
	resp, err := c.control(ctx, http.MethodDelete, "/_stratus/faults/"+url.PathEscape(id), nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("DELETE /_stratus/faults/%s: %s", id, resp.Status)
	}
	return nil
}

// ClearFaults removes every fault, the manifest's included: those come
// back with Reset.
func (c *Container) ClearFaults(ctx context.Context) error {
	resp, err := c.control(ctx, http.MethodDelete, "/_stratus/faults", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("DELETE /_stratus/faults: %s", resp.Status)
	}
	return nil
}

// control sends a request to a control endpoint of stratus.
func (c *Container) control(ctx context.Context, method, path string, body io.Reader) (*http.Response, error) {
	endpoint, err := c.BaseEndpoint(ctx)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint+path, body)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", method, path, err)
	}
	return resp, nil
}

// Accounts lists the accounts the emulator holds, the default one first: it
// and those the manifest declares, and every account used since. A stratus
// from before there were accounts answers with none.
func (c *Container) Accounts(ctx context.Context) ([]string, error) {
	endpoint, err := c.BaseEndpoint(ctx)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/_stratus/ready", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("GET /_stratus/ready: %w", err)
	}
	defer resp.Body.Close()
	var body struct{ Accounts []string }
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("accounts: %w", err)
	}
	return body.Accounts, nil
}

// BaseEndpoint is the URL to give an AWS SDK as its endpoint (BaseEndpoint in
// the AWS SDK for Go v2), or the AWS CLI as --endpoint-url.
func (c *Container) BaseEndpoint(ctx context.Context) (string, error) {
	return c.PortEndpoint(ctx, port, "http")
}

// Reset drops every resource and all data, and creates the manifest's
// resources again: a clean emulator for the next test, without a restart.
func (c *Container) Reset(ctx context.Context) error {
	_, err := c.post(ctx, "/_stratus/reset")
	return err
}

// ExpireTTL deletes the DynamoDB items whose TTL has passed and returns how
// many it deleted.
func (c *Container) ExpireTTL(ctx context.Context) (int, error) {
	resp, err := c.post(ctx, "/_stratus/expire-ttl")
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var body struct{ Deleted int }
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return 0, fmt.Errorf("expire TTL: %w", err)
	}
	return body.Deleted, nil
}

func (c *Container) post(ctx context.Context, path string) (*http.Response, error) {
	endpoint, err := c.BaseEndpoint(ctx)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("POST %s: %w", path, err)
	}
	if resp.StatusCode >= 300 {
		resp.Body.Close()
		return nil, fmt.Errorf("POST %s: %s", path, resp.Status)
	}
	return resp, nil
}
