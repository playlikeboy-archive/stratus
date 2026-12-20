# stratus for Testcontainers

Run [stratus](https://github.com/stratus-emulator/stratus) in your Go tests with
[Testcontainers for Go](https://golang.testcontainers.org): a real AWS-compatible endpoint for SQS, SNS,
S3, DynamoDB, Kinesis, Lambda, Step Functions, EventBridge and more, with the resources your test
declares, ready in well under a second.

```sh
go get github.com/stratus-emulator/stratus/testcontainers
```

The module is released with stratus, under the same version, and `DefaultImage` is the image of
that version: module `v1.2.3` starts `stratusemulator/stratus:1.2.3`. Updating the module is how you
move to a newer stratus.

```go
import (
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/testcontainers/testcontainers-go"

	stratus "github.com/stratus-emulator/stratus/testcontainers"
)

func TestJobs(t *testing.T) {
	ctx := context.Background()
	ctr, err := stratus.Run(ctx, stratus.DefaultImage, stratus.WithManifestYAML(`
sqs:
  queues:
    - name: jobs
`))
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := ctr.BaseEndpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	client := sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.BaseEndpoint = &endpoint })
	// The queue "jobs" exists: Run returns once the manifest's resources do.
}
```

Any credentials work: stratus does not check signatures.

## Options and methods

| | |
|---|---|
| `Run(ctx, image, opts...)` | starts stratus and waits until the manifest's resources exist |
| `WithManifest(path)` | the resources of a manifest file on the host |
| `WithManifestYAML(yaml)` | the resources of a manifest written in the test |
| `WithTTLInterval(d)` | delete expired DynamoDB items in the background every `d` |
| `WithAccount(id)` | the id of the default account, instead of `000000000000` |
| `WithIAMEnforcement()` | enforce IAM policies (`-enforce-iam`): a request its caller's policies do not allow is denied |
| `WithIAMLog()` | evaluate IAM policies and deny nothing (`-enforce-iam=log`) |
| `ctr.IAMDenials(ctx)` | the requests IAM enforcement denied or would have denied |
| `WithCapacityEnforcement()` | throttle what exceeds a DynamoDB table's provisioned throughput or a Kinesis shard's limits (`-enforce-capacity`), with `ProvisionedThroughputExceededException` and unprocessed batch items, as AWS does |
| `ctr.InjectFault(ctx, f)` | make the API calls the fault `f` matches fail, with the service's own throttling, internal or unavailable error or any error code, or answer late; returns it with its `ID` |
| `ctr.Faults(ctx)`, `ctr.RemoveFault(ctx, id)`, `ctr.ClearFaults(ctx)` | the faults there are; remove one; remove all |
| `ctr.Accounts(ctx)` | the accounts the emulator holds, the default one first |
| `ctr.BaseEndpoint(ctx)` | the endpoint for an AWS SDK (`BaseEndpoint`) or the AWS CLI (`--endpoint-url`) |
| `ctr.Reset(ctx)` | drop all data and recreate the manifest's resources, for the next test, without a restart |
| `ctr.ExpireTTL(ctx)` | delete expired DynamoDB items now; returns how many |

stratus holds several AWS accounts side by side: a client whose access key is an account id, 12
digits, works in that account, and the manifest declares resources per account under `accounts:`.
Accounts and IAM enforcement need stratus newer than 0.4.0: that image does not know
`-enforce-iam`, so `WithIAMEnforcement()` and `WithIAMLog()` stop it from starting. A module version
that has these options starts an image that has them too, as long as you pass `DefaultImage`.

Capacity enforcement and fault injection need stratus newer than 0.4.0 as well. A fault tests the
code that handles what a test cannot provoke:

```go
// The next two PutItem calls fail with ProvisionedThroughputExceededException;
// the SDK's third attempt succeeds.
fault, err := ctr.InjectFault(ctx, stratus.Fault{
    Service: "dynamodb", Operation: "PutItem", Resource: "locks",
    Kind: stratus.FaultThrottling, Count: 2,
})
```

See [Simulating throttling and failures](https://stratus-emulator.github.io/stratus/guides/throttling-and-failures/).

Every Testcontainers option works as well, such as `testcontainers.WithEnv` or a network.
The manifest format is in the [stratus README](https://github.com/stratus-emulator/stratus#manifest).

## Coming from the LocalStack module

| LocalStack module | stratus |
|---|---|
| `localstack.Run(ctx, "localstack/localstack:…")` | `stratus.Run(ctx, stratus.DefaultImage)` |
| an auth token for current images | none |
| resources created by init scripts or in the test | declared in a manifest, ready when `Run` returns |
| `ctr.PortEndpoint(ctx, "4566/tcp", "http")` | `ctr.BaseEndpoint(ctx)` |
| restart, or delete what the test made | `ctr.Reset(ctx)` |

The [stratus README](https://github.com/stratus-emulator/stratus#services) lists the services stratus
emulates and what each covers.

## Docker on macOS

With Colima or another Docker that is not at `/var/run/docker.sock`, tell Testcontainers where it is:

```sh
export DOCKER_HOST="unix://$HOME/.colima/default/docker.sock"
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
```
