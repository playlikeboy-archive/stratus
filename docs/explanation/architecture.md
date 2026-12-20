# How stratus works

stratus is one Go process. It emulates over a dozen AWS services behind one HTTP port, keeps their
state in memory, and keeps S3 object bytes in files.

```mermaid
flowchart LR
    client[AWS SDK / CLI] -->|:4566| server
    subgraph server [stratus]
        control[/_stratus/* control/]
        gateway[gateway]
        gateway --> sqs[SQS]
        gateway --> kinesis[Kinesis]
        gateway --> dynamodb[DynamoDB]
        gateway --> sfn[Step Functions]
        gateway --> s3[S3]
        s3 --> blobs[(object files)]
        sfn -->|sqs:sendMessage| sqs
        s3 -->|event notifications| sqs
        gateway --> sns[SNS]
        sns -->|subscriptions| sqs
        s3 -->|event notifications| sns
        sfn -->|sns:publish| sns
        gateway --> events[EventBridge and Scheduler]
        events -->|targets| sqs
        gateway --> lambda[Lambda]
        sqs -->|event source mappings| lambda
        events -->|targets| lambda
        gateway --> iam[IAM and STS]
    end
    manifest[manifest.yaml] -.-> server
```

## One port, routed by the request

The gateway picks a service for each request (the [account](#accounts) is picked separately,
from the access key):

1. **`X-Amz-Target`.** The JSON protocols (SQS, Kinesis, DynamoDB, Step Functions, Secrets
   Manager, SSM, EventBridge) name their operation in this header, with a prefix per service, such as `DynamoDB_20120810.PutItem`.
2. **The SigV4 credential scope.** A request without a target, such as SQS's query protocol,
   still names its service in `Authorization: AWS4-HMAC-SHA256 Credential=…/sqs/aws4_request`.
3. **S3**, for everything else: a REST request with a bucket and key in the path or the host.

The signature is read for its scope only and never verified. Any credentials work, including a
placeholder typed by hand into a test tool.

## Accounts

An emulator holds any number of AWS accounts. Each account is a full set of services of its own,
built the first time the account is used, declared in the manifest or found in the saved state.
The services know nothing of accounts: a queue map is still keyed by name. The gateway picks the
service of a request and the server picks the account, in one place (`Server.Caller`):

1. the account of the IAM user or STS session the access key belongs to, when stratus issued it;
2. the access key itself, when it is 12 digits;
3. the account the manifest's `accessKeys` maps the key to;
4. the default account, for every other key and for an unsigned request.

So an emulator used with one set of credentials is a single account, as before. Two parts are not
per account. S3's buckets are shared, because bucket names are one namespace in AWS: every
account works on the same buckets, each bucket has an owner, and listings show the caller's own.
STS is one service, because a role is assumed in the account its ARN names, not the caller's.

A request that names a resource of another account, by a queue URL or an ARN, is handed to that
account's service. The integrations below resolve their targets the same way. No policy is
evaluated by default: any account may use another's resources.
[Several accounts](../guides/accounts.md) lists what can be reached.

## IAM enforcement

With `-enforce-iam` the server gives every service an authorizer; without it a service has none
and asks nothing. Each service package has an `authz.go` next to its table of operations: for
every operation, the IAM actions a request needs, the ARNs it needs them on, the resource's own
policy and the service's condition keys. A test in each package fails when an operation has no
entry. A service asks the authorizer before it runs an operation, and before it reads the body of
an S3 upload, and turns a denial into its own error.

The authorizer is in `internal/server`: it maps the request's access key to a principal and its
policies, adds the condition keys of the request, and hands both to the evaluation engine,
`internal/iampolicy`. Parsed policies are cached by their text. A request the emulator makes
itself (the web panel, a Step Functions integration, an event source mapping) is marked as its
own and is not checked. [Enforcing IAM policies](../guides/iam-enforcement.md) says what is and is
not enforced.

## Services in memory

Each service is a Go package under `internal/<service>` with its own state and locks. An
operation, and a DynamoDB transaction as a whole, runs under the service's lock, so each is
atomic. There is no database and no external process: DynamoDB's expression language, the Kinesis
hash ranges and the Amazon States Language interpreter are implemented in Go.

That is why stratus starts in milliseconds and needs a few MiB of memory. It is also why an
operation that is not implemented answers with an error that names it, instead of behaving
almost right.

## S3 bytes on disk

S3 keeps each object's bytes in a file, so a large object does not hold memory. A file is written
once and never changed. It is removed when nothing refers to it any more: no version, no copy
sharing it, and no reader that took it before a delete. Without `-state-dir` the directory is
removed on exit. stratus never uses `/tmp`, which is a tmpfs held in memory on many systems.

## Declared resources

The manifest is applied before stratus answers `ready`. A `docker compose` health check or a
Testcontainers wait strategy therefore means "every resource exists", and nothing has to poll for
a table or a queue. An unknown key stops the start: a misspelt `visibilityTimout` would otherwise
silently create a queue with the default.

## Services that talk to each other

These AWS integrations are emulated inside the process:

- **S3 event notifications** put an event message on an SQS queue, filtered by event type, prefix
  and suffix, in the format S3 uses.
- **Step Functions `sqs:sendMessage`** tasks send to a queue of the same emulator.
- **SNS subscriptions** deliver a topic's messages to queues of the same emulator, and to local
  HTTP(S) endpoints. S3 event notifications reach topics too, and Step Functions `sns:publish`
  tasks publish to them. Other services can deliver a protocol of their own, such as `lambda`,
  through the SNS package's `RegisterProtocol`, and publish with its `Publish`.
- **Step Functions `dynamodb:*` and `aws-sdk:<service>:<action>`** tasks call DynamoDB, SQS, S3,
  Kinesis and Step Functions of the same emulator through their own request handlers.
- **EventBridge rules** deliver matching events to queues, topics, streams, state machines and
  other buses of the same emulator, through a registry keyed by the service of the target's ARN:
  another service adds a target type, such as `lambda`, with the events package's
  `RegisterTarget`, and puts events with its `PutEvents`. S3 buckets with an
  `EventBridgeConfiguration` and Step Functions execution status changes put their events on the
  default bus, and Step Functions `events:putEvents` tasks put events on any bus.
- **EventBridge Scheduler** schedules invoke their targets through the same registry.
- **Lambda** functions are invoked by event source mappings that read queues, Kinesis streams and
  DynamoDB streams, by SNS subscriptions, S3 notifications, EventBridge and Scheduler targets, and
  Step Functions tasks, and send their asynchronous results to queues, topics and other functions.

Most of them reach another account's resource when they name it by its ARN:
[Several accounts](../guides/accounts.md#reaching-another-accounts-resource) lists which. None of
these calls is checked by IAM enforcement: they are the emulator's own.

## Deterministic time

Nothing time-driven happens on its own unless asked for, so a test sees exactly what it wrote:

| Behaviour | When it happens |
|---|---|
| DynamoDB TTL | every `-ttl-interval`, or on `POST /_stratus/expire-ttl` |
| EventBridge scheduled rules and Scheduler schedules | every `-schedule-interval` once due, or all at once on `POST /_stratus/fire-schedules` |
| S3 lifecycle expiry, Kinesis retention trimming, DynamoDB stream retention | when a test asks through the Go API |
| SQS retention | when the queue is next used, as in SQS |
| Visibility timeouts, delays, `Wait` states, iterator expiry | at the moment they are due |

Inside the packages a clock is injected, so the tests of stratus itself move time by hand.

## The web panel

The panel at `/_stratus/ui` is server-rendered HTML with [htmx](https://htmx.org), embedded in
the binary. Its changes go through the same AWS API a client uses, so they are validated and
have their usual effects.
