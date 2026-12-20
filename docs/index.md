# stratus

A local emulator of the AWS services an application needs in development and end-to-end tests:
**SQS, SNS, S3, DynamoDB, Kinesis, Lambda, Step Functions, EventBridge, EventBridge Scheduler,
Secrets Manager, SSM Parameter Store, IAM and STS**. One static Go binary, ready in milliseconds,
with the resources you declare in a manifest.

```sh
docker run --rm -p 4566:4566 stratusemulator/stratus
```

![The stratus web panel: the overview, a Kinesis stream whose KPL-aggregated records are decoded, and a DynamoDB item being edited](assets/panel-tour.gif)

## Features

- **One port, any credentials.** Every service is served on `:4566`. Signatures are never
  checked, so any AWS SDK or the AWS CLI works with placeholder credentials.
- **Several accounts.** A request acts in the [account](guides/accounts.md) its access key names:
  a key of 12 digits is the account id, any other key the default account. Two accounts can each
  have a queue called `orders`, and a queue URL or an ARN of another account reaches it.
- **IAM policies, when you want them.** By default every request is allowed. With
  [`-enforce-iam`](guides/iam-enforcement.md) stratus evaluates the caller's policies and the
  resource's policy and denies what they do not allow, as AWS answers it; `-enforce-iam=log` denies
  nothing and lists the permissions a role lacks.
- **Resources are declared, not scripted.** A YAML [manifest](reference/manifest.md) lists what
  exists at start, and stratus is ready only once all of it exists.
- **Built for tests.** `POST /_stratus/reset` returns to the manifest between suites. The emulator
  runs [inside a Go test](guides/go-tests.md) with no container, or
  [with Testcontainers](guides/testcontainers.md).
- **Keeps data when you want it to.** With `-state-dir`, the services keep their data across
  restarts, chosen [per resource](guides/persistence.md).
- **A panel to look inside.** `/_stratus/ui` shows, searches and edits every service: queues, topics,
  event buses and schedules, streams, tables, buckets, functions, state machines, secrets, parameters
  and IAM identities. It invokes functions, publishes messages, puts test events, reveals secrets
  only on request, and decodes Kinesis records aggregated by the KPL.

## Next steps

- [**Getting started**](getting-started.md): from nothing to a queue, a table and a bucket in five
  minutes.
- [**Docker and Compose**](guides/docker.md): run stratus next to your services.
- [**Go tests**](guides/go-tests.md) and [**Testcontainers**](guides/testcontainers.md): use it
  from tests.
- [**Moving from LocalStack**](guides/from-localstack.md): replace LocalStack in an existing
  project.
- [**Several accounts**](guides/accounts.md) and [**Enforcing IAM policies**](guides/iam-enforcement.md):
  test code that spans accounts, or that runs under a role.
- [**Manifest reference**](reference/manifest.md) and
  [**services and operations**](reference/services.md): look things up.

## How fast

All three in Docker with 1 CPU and 2 GB, from the same 63-resource manifest, in one run:

| | LocalStack | moto | stratus |
|---|---|---|---|
| Ready | 10.30 s | 6.05 s | **0.13 s** |
| Memory once ready | 646 MiB | 90 MiB | **4 MiB** |
| Image | 1.81 GB | 578 MB | **16.1 MB** |
| SQS SendMessage, 32 clients | 1 176 ops/s | 78 ops/s | **23 268 ops/s** |
| Kinesis PutRecord, 32 clients | 119 ops/s | 580 ops/s | **17 823 ops/s** |

The [benchmark](benchmark.md) has every operation at 1 to 128 clients, the method, and what it does *not* compare.
