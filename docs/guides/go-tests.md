# Go tests

The `stratustest` package runs stratus inside the test process on a loopback port. It needs no
container, no Docker and no external process, and it starts in milliseconds.

```sh
go get github.com/stratus-emulator/stratus/stratustest
```

## A test

```go
package orders_test

import (
    "context"
    "testing"

    "github.com/aws/aws-sdk-go-v2/aws"
    "github.com/aws/aws-sdk-go-v2/credentials"
    "github.com/aws/aws-sdk-go-v2/service/sqs"

    "github.com/stratus-emulator/stratus/stratustest"
)

func TestPlaceOrder(t *testing.T) {
    srv := stratustest.Start(t, stratustest.WithManifest(`
sqs:
  queues:
    - name: orders
`))
    client := sqs.New(sqs.Options{
        Region:       stratustest.Region,
        BaseEndpoint: aws.String(srv.URL),
        Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
    })

    // The queue exists: Start returns once the manifest's resources do.
    _, err := client.SendMessage(context.Background(), &sqs.SendMessageInput{
        QueueUrl:    aws.String(srv.URL + "/" + stratustest.Account + "/orders"),
        MessageBody: aws.String("hello"),
    })
    if err != nil {
        t.Fatal(err)
    }
}
```

The emulator stops when the test ends. Its S3 bytes live in the test's temporary directory.

## Sharing one emulator between tests

Starting an emulator is cheap, but in a large package you may start one in `TestMain`, or in the
first test of a group, and call `srv.Reset()` between tests. Reset drops all data and creates the
manifest's resources again, without a restart.

## Options

| Option | Effect |
|---|---|
| `WithManifest(yaml)` | the resources of a manifest written in the test |
| `WithManifestFile(path)` | the resources of a manifest file |
| `WithTTLInterval(d)` | deletes expired DynamoDB items in the background every `d` |
| `WithScheduleInterval(d)` | fires the EventBridge scheduled rules and Scheduler schedules whose time has come every `d` |
| `WithTLS()` | serves HTTPS; give the AWS client `srv.Client()` as its `HTTPClient` |
| `WithIAMEnforcement()` | [enforces IAM policies](iam-enforcement.md): a request its caller's policies do not allow is denied |
| `WithIAMLog()` | evaluates IAM policies and denies nothing; `srv.IAMDenials()` lists what would be denied |
| `WithCapacityEnforcement()` | [throttles](throttling-and-failures.md#capacity-enforcement) what exceeds a DynamoDB table's provisioned throughput or a Kinesis shard's limits. *Newer than 0.4.0* |

| Method | Effect |
|---|---|
| `srv.URL` | the endpoint for the AWS SDK (`BaseEndpoint`) |
| `srv.Reset()` | back to the manifest's state |
| `srv.ExpireTTL()` | deletes expired DynamoDB items now, returning how many |
| `srv.FireSchedules()` | fires every enabled EventBridge scheduled rule and Scheduler schedule now, returning how many |
| `srv.Client()` | an HTTP client that trusts the emulator's certificate (with `WithTLS`) |
| `srv.Accounts()` | the accounts the emulator holds, the default one first |
| `srv.IAMDenials()` | the requests IAM enforcement denied or would have denied |
| `srv.InjectFault(f)` | makes the calls the [fault](throttling-and-failures.md#fault-injection) `f` matches fail, with throttling or any other error, or answer late; returns its id. *Newer than 0.4.0* |
| `srv.Faults()`, `srv.RemoveFault(id)`, `srv.ClearFaults()` | the faults there are; removes one; removes all |

`stratustest.Credentials("111111111111")` returns credentials that act in that account, for tests
of code that spans [several accounts](accounts.md).

## Deterministic time

Nothing time-driven happens on its own unless you ask for it:

- DynamoDB TTL deletes items only on `srv.ExpireTTL()` or with `WithTTLInterval`.
- EventBridge scheduled rules and Scheduler schedules fire only on `srv.FireSchedules()` or with
  `WithScheduleInterval`.
- S3 lifecycle rules and Kinesis retention trimming do not run by themselves.
- SQS drops a message past its retention when its queue is next used, as SQS does.

A test therefore sees exactly the data it wrote. Nothing fails on its own either: no call is
throttled or answers an internal error unless the test
[asks for it](throttling-and-failures.md).

## When to use Testcontainers instead

`stratustest` runs the code of the version in your `go.mod`, in your process. Use the
[Testcontainers module](testcontainers.md) when tests must run the released image, when they are
not in Go, or when the code under test runs in other containers that need to reach the emulator.
