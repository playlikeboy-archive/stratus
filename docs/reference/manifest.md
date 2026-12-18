# Manifest

The manifest is a YAML file, given with `-manifest`, that lists the resources that exist when
stratus starts. stratus reports ready only once all of them exist.

```yaml
persistence: true                 # optional, since 0.2.0

sqs:
  queues: [...]
kinesis:
  streams: [...]
s3:
  buckets: [...]
dynamodb:
  tables: [...]
stepFunctions:
  stateMachines: [...]
iam:
  policies: [...]
  groups: [...]
  roles: [...]
  users: [...]
```

Every section is optional. Resources may be listed in any order: a queue may name a dead-letter
queue declared after it. `examples/manifest.yaml` in the repository is a complete one.

## What is checked at start

The start fails, naming the key, when the manifest has:

- a key stratus does not know (a typo is not ignored);
- a resource without a `name`, or a name declared twice in a section;
- a dead-letter queue or a notification queue that is not declared;
- `contentBasedDeduplication` on a queue whose name does not end in `.fifo`;
- a bucket notification to a FIFO queue (S3 delivers only to standard queues);
- a lifecycle rule without `expirationDays`;
- a negative shard count;
- a table without `partitionKey`;
- a state machine with both, or neither, of `definition` and `definitionFile`;
- an IAM role without `assumeRolePolicy`, a policy without `document`, an inline policy without a
  name or a document, a `managedPolicies` entry that is neither an ARN nor a policy of
  `iam.policies`, or a user in a group that is not declared. IAM names are compared regardless of
  case.

The AWS services' own rules apply on top, for example to queue and bucket names, or to an
invalid state machine definition.

## `persistence`

*Since 0.2.0.* Whether a resource keeps its data across restarts of an emulator started with
`-state-dir`. It can be set at three levels, and the nearest one decides:

| Level | Key | Applies to |
|---|---|---|
| manifest | `persistence` at the root | every resource |
| service | `sqs.persistence`, `kinesis.persistence`, `s3.persistence`, `dynamodb.persistence`, `stepFunctions.persistence` | every resource of the service, declared or created through the API |
| resource | `persistence` on a queue, stream, bucket, table or state machine | that resource |

IAM takes `iam.persistence`, and `persistence` on a policy, group, role or user.

Unset everywhere, everything is kept whenever `-state-dir` is given. Without `-state-dir` nothing
is kept, whatever the manifest says. See [Keeping data across restarts](../guides/persistence.md).

## `sqs.queues[]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | the queue name; ending in `.fifo` makes a FIFO queue |
| `visibilityTimeoutSeconds` | int | `30` | `VisibilityTimeout` |
| `delaySeconds` | int | `0` | `DelaySeconds` |
| `receiveWaitTimeSeconds` | int | `0` | `ReceiveMessageWaitTimeSeconds`, the long-polling default |
| `deadLetter.queue` | string | none | the dead-letter queue, declared in the manifest |
| `deadLetter.maxReceiveCount` | int | none | receives before a message moves there |
| `contentBasedDeduplication` | bool | `false` | FIFO queues only |
| `persistence` | bool | the service's | see above |

```yaml
sqs:
  queues:
    - name: orders
      visibilityTimeoutSeconds: 60
      deadLetter: {queue: orders-dlq, maxReceiveCount: 5}
    - name: orders-dlq
    - name: ledger.fifo
      contentBasedDeduplication: true
```

The queue URL is `http://<host>:4566/<account>/<name>`, with account `000000000000` unless
`-account` says otherwise.

## `kinesis.streams[]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | the stream name |
| `shards` | int | `1` | the number of shards, splitting the hash key space evenly |
| `persistence` | bool | the service's | see above |

## `s3.buckets[]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | the bucket name |
| `versioning` | bool | `false` | versioning enabled |
| `lifecycle[].prefix` | string | `""` (every key) | the keys a rule applies to |
| `lifecycle[].expirationDays` | int | required | days after creation an object expires |
| `notifications[].queue` | string | required | a standard queue of the manifest |
| `notifications[].events` | list | `[s3:ObjectCreated:*]` | S3 event types |
| `notifications[].prefix`, `.suffix` | string | none | filter on the object key |
| `persistence` | bool | the service's | see above |

```yaml
s3:
  buckets:
    - name: packages
      versioning: true
      lifecycle:
        - {prefix: tmp/, expirationDays: 7}
      notifications:
        - {queue: uploads, prefix: incoming/, suffix: .zip}
```

## `dynamodb.tables[]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | the table name |
| `partitionKey.name` | string | required | the partition (hash) key |
| `partitionKey.type` | `S`, `N` or `B` | `S` | its type |
| `sortKey` | key | none | the sort (range) key, same shape |
| `ttlAttribute` | string | none | the attribute holding each item's expiry, in epoch seconds |
| `localIndexes[]` | index | none | local secondary indexes: `name`, `sortKey`, `projection`, `nonKeyAttributes` |
| `globalIndexes[]` | index | none | global secondary indexes: also `partitionKey` |
| `persistence` | bool | the service's | see above |

An index's `projection` is `ALL` (the default), `KEYS_ONLY` or `INCLUDE`; `INCLUDE` lists the
attributes it copies in `nonKeyAttributes`.

```yaml
dynamodb:
  tables:
    - name: orders
      partitionKey: {name: customer}
      sortKey: {name: order_id, type: N}
      ttlAttribute: expires_at
      localIndexes:
        - name: by-status
          sortKey: {name: status}
          projection: INCLUDE
          nonKeyAttributes: [total]
```

Tables are created `PAY_PER_REQUEST` and `ACTIVE` at once.

## `stepFunctions.stateMachines[]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | the state machine name |
| `definition` | string | | the Amazon States Language definition, inline |
| `definitionFile` | string | | a file with it, relative to the manifest |
| `substitutions` | map | none | replaces each `${key}` in the definition with its value |
| `type` | `STANDARD` or `EXPRESS` | `STANDARD` | the type; both run the same way |
| `persistence` | bool | the service's | see above |

Exactly one of `definition` and `definitionFile` is required.

```yaml
stepFunctions:
  stateMachines:
    - name: delayed-notification
      definitionFile: delayed-notification.asl.json
      substitutions:
        QueueUrl: http://localhost:4566/000000000000/notifications
```

The state machines are created last, so a definition can refer to the other resources.

## `iam`

IAM is global, so its section names no region. The policies are created first, then the groups,
the roles and the users, so each can refer to those before it; all of them before the other
services' resources.

A policy document, wherever one is expected, is given in one of three forms:

- the name of a file, relative to the manifest (`trust.json`); with `stratustest.WithManifest`,
  relative to the working directory of the test;
- inline JSON, as a string starting with `{`;
- inline YAML, written as JSON.

It must be JSON with a `Statement`: see [IAM](services.md#iam).

### `iam.policies[]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | the customer managed policy's name |
| `document` | document | required | the policy |
| `path` | string | `/` | its path |
| `description` | string | none | its description |
| `tags` | map | none | its tags |
| `persistence` | bool | the service's | see above |

Over a policy kept from an earlier run, a changed document becomes a new default version; the
oldest other version makes room when it has five.

### `iam.roles[]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | the role's name |
| `assumeRolePolicy` | document | required | the trust policy |
| `path` | string | `/` | its path; cannot change for a role kept from an earlier run |
| `description` | string | none | its description |
| `maxSessionDuration` | int | `3600` | the longest session `AssumeRole` grants, in seconds |
| `policies` | list | none | inline policies: a file name, whose base name without its extension names the policy, or `{name, document}` |
| `managedPolicies` | list | none | managed policies to attach: a name from `iam.policies`, or an ARN such as `arn:aws:iam::aws:policy/ReadOnlyAccess` |
| `tags` | map | none | its tags |
| `persistence` | bool | the service's | see above |

### `iam.groups[]`

`name`, `path`, `policies`, `managedPolicies` and `persistence`, as for a role.

### `iam.users[]`

`name`, `path`, `policies`, `managedPolicies`, `tags` and `persistence`, as for a role, and
`groups`, the groups of `iam.groups` the user is in. Access keys are created through the API.

```yaml
iam:
  policies:
    - name: read-orders
      document: read-orders.json
  roles:
    - name: billing-worker
      assumeRolePolicy: trust.json        # a file relative to the manifest, or inline JSON or YAML
      policies: [billing-worker.json]     # inline policies, named billing-worker
      managedPolicies:
        - read-orders
        - arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole
  users:
    - name: ci
```

Applied over a role, group or user kept from an earlier run, the manifest's inline policies are
put and its managed policies attached; those added through the API stay.

## Applied over saved data

With `-state-dir`, the manifest is applied over the data brought back at start. A missing
resource is created. An existing one takes the settings that can change in place, and the start
stops on a change that cannot. The table in [Keeping data across
restarts](../guides/persistence.md#change-the-manifest-of-a-running-stack) lists which is which.
Without `-state-dir` stratus starts empty, and the same rules give the same resources.
