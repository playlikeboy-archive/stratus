# Go packages

## `stratustest`

```go
import "github.com/stratus-emulator/stratus/stratustest"
```

Runs stratus inside a Go test, on a loopback port, with no container and no external process.
[pkg.go.dev](https://pkg.go.dev/github.com/stratus-emulator/stratus/stratustest) has the full API.

| | |
|---|---|
| `Start(tb, opts...) *Server` | runs an emulator until the test ends; fails the test if the manifest is invalid |
| `WithManifest(yaml)` | the resources of a manifest given as YAML |
| `WithManifestFile(path)` | the resources of a manifest file |
| `WithTTLInterval(d)` | deletes expired DynamoDB items every `d` |
| `WithScheduleInterval(d)` | fires the EventBridge scheduled rules and Scheduler schedules whose time has come every `d` |
| `WithTLS()` | serves HTTPS |
| `WithIAMEnforcement()` | [enforces IAM policies](../guides/iam-enforcement.md), as `-enforce-iam` |
| `WithIAMLog()` | evaluates IAM policies and denies nothing, as `-enforce-iam=log` |
| `WithCapacityEnforcement()` | [throttles](../guides/throttling-and-failures.md#capacity-enforcement) what exceeds a DynamoDB table's provisioned throughput or a Kinesis shard's limits, as `-enforce-capacity` |
| `Server.InjectFault(Fault) string` | makes the calls the [fault](../guides/throttling-and-failures.md#fault-injection) matches fail or answer late; returns its id |
| `Server.Faults() []Fault`, `Server.RemoveFault(id) bool`, `Server.ClearFaults()` | the faults there are, with their `Hits`; removes one; removes all |
| `FaultThrottling`, `FaultInternalError`, `FaultUnavailable`, `FaultError` | the kinds of a `Fault` |
| `Server.IAMDenials() []IAMDenial` | what enforcement denied or, in the log mode, would have denied: principal, action, resource, reason |
| `Server.URL` | the endpoint |
| `Server.Client()` | an HTTP client trusting the emulator's certificate |
| `Server.Reset()` | back to the manifest's state |
| `Server.ExpireTTL() int` | deletes expired DynamoDB items now |
| `Server.FireSchedules() int` | fires every enabled EventBridge scheduled rule and Scheduler schedule now; returns how many fired |
| `Account`, `Region` | the default account and the region: `000000000000`, `eu-central-1` |
| `Credentials(account) aws.CredentialsProvider` | credentials that act in the [account](../guides/accounts.md) with that id: the access key is the account id |
| `Server.Accounts() []string` | the accounts the emulator holds, the default one first |

Guide: [Go tests](../guides/go-tests.md).

## `testcontainers`

```go
import stratus "github.com/stratus-emulator/stratus/testcontainers"
```

A [Testcontainers for Go](https://golang.testcontainers.org) module, released separately, with
tags `testcontainers/vX.Y.Z`.
[pkg.go.dev](https://pkg.go.dev/github.com/stratus-emulator/stratus/testcontainers) has the full API.

| | |
|---|---|
| `DefaultImage` | the stratus image of the module's own version: module `v1.2.3` starts `stratusemulator/stratus:1.2.3` |
| `Run(ctx, image, opts...) (*Container, error)` | starts stratus and waits until the manifest's resources exist |
| `WithManifest(path)` | a manifest file on the host |
| `WithManifestYAML(yaml)` | a manifest written in the test |
| `WithTTLInterval(d)` | deletes expired DynamoDB items every `d` |
| `WithAccount(id)` | the id of the default account, instead of `000000000000` |
| `WithIAMEnforcement()`, `WithIAMLog()` | [enforce IAM policies](../guides/iam-enforcement.md) (`-enforce-iam`), or only record what would be denied (`-enforce-iam=log`) |
| `Container.IAMDenials(ctx) ([]IAMDenial, error)` | what enforcement denied or would have denied |
| `WithCapacityEnforcement()` | [throttles](../guides/throttling-and-failures.md#capacity-enforcement) what exceeds a DynamoDB table's provisioned throughput or a Kinesis shard's limits (`-enforce-capacity`) |
| `Container.InjectFault(ctx, Fault) (Fault, error)` | makes the calls the [fault](../guides/throttling-and-failures.md#fault-injection) matches fail or answer late; returns it with its `ID` |
| `Container.Faults(ctx) ([]Fault, error)`, `Container.RemoveFault(ctx, id) error`, `Container.ClearFaults(ctx) error` | the faults there are, with their `Hits`; removes one; removes all |
| `Container.Accounts(ctx) ([]string, error)` | the [accounts](../guides/accounts.md) the emulator holds, the default one first |
| `Container.BaseEndpoint(ctx)` | the endpoint, `http://<host>:<port>` |
| `Container.Reset(ctx)` | back to the manifest's state |
| `Container.ExpireTTL(ctx) (int, error)` | deletes expired DynamoDB items now |

Several accounts, the IAM options, `IAMDenials`, `Accounts`, `WithCapacityEnforcement` and the
fault methods need stratus newer than 0.4.0, as do their counterparts in `stratustest`: see
[Testcontainers](../guides/testcontainers.md#options-and-methods).

Guide: [Testcontainers](../guides/testcontainers.md).
