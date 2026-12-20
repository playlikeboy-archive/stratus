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
secretsManager:
  secrets: [...]
ssm:
  parameters: [...]
iam:
  policies: [...]
  groups: [...]
  roles: [...]
  users: [...]
sns:
  topics: [...]
eventBridge:
  buses: [...]
lambda:
  functions: [...]

accounts:                         # the resources of further accounts
  "111111111111": {...}
accessKeys:                       # access keys that act in an account
  AKIAEXAMPLE: "111111111111"
faults: [...]                     # API calls that fail or answer late
```

Every section is optional. The sections above `accounts` are the default account's. Resources may be listed in any order: a queue may name a dead-letter
queue declared after it. `examples/manifest.yaml` in the repository is a complete one.

## What is checked at start

The start fails, naming the key, when the manifest has:

- a key stratus does not know (a typo is not ignored);
- a resource without a `name`, or a name declared twice in a section;
- a dead-letter queue or a notification queue that is not declared;
- a topic subscription, or a bucket notification to a topic, naming a queue or a topic that is not
  declared;
- a FIFO queue subscribed to a standard topic, or a bucket notification to a FIFO topic;
- `contentBasedDeduplication` on a queue or a topic whose name does not end in `.fifo`;
- a bucket notification to a FIFO queue (S3 delivers only to standard queues);
- a lifecycle rule without `expirationDays`;
- an EventBridge rule with an invalid event pattern or schedule, with neither, or with a schedule
  on a bus other than `default`; a target naming a queue, topic, state machine, stream, bus or
  dead-letter queue that is not declared, naming more than one, or a FIFO queue without
  `messageGroupId`;
- a negative shard count;
- a table without `partitionKey`, or with a `stream` that is not a view type;
- a state machine with both, or neither, of `definition` and `definitionFile`;
- a secret with both, or neither, of `value` and `valueFile`, or a `valueFile` that cannot be read;
- a parameter without a `value`, or with a `type` other than `String`, `StringList` or `SecureString`;
- an IAM role without `assumeRolePolicy`, a policy without `document`, an inline policy without a
  name or a document, a `managedPolicies` entry that is neither an ARN nor a policy of
  `iam.policies`, or a user in a group that is not declared. IAM names are compared regardless of
  case;
- a Lambda function with an invalid name, without an `endpoint` or a `zipFile`, with both a
  `zipFile` and an `image`, a `zipFile` without a `runtime` or that cannot be read, a
  `timeoutSeconds` outside 1 to 1800 or a `memorySize` outside 128 to 10240, an event source that
  is not declared or names more than one of `queue`, `stream` and `table`, a table without a
  `stream`, or a bucket notification to a function that is not declared;
- a topic's `maximumMessageSize` outside 1024 to 1048576, or a subscription's `filterPolicyScope`
  other than `MessageAttributes` or `MessageBody`;
- a bucket with both `policy` and `policyFile`, or a CORS rule without `allowedOrigins` or
  `allowedMethods`;
- under `accounts`, a key that is not 12 digits, the default account, a bucket name another
  account declares too, or a nested `accounts` or `accessKeys`; under `accessKeys`, an empty key, a
  key of 12 digits, or an account that is not 12 digits.

The AWS services' own rules apply on top, for example to queue and bucket names, or to an
invalid state machine definition.

## `persistence`

*Since 0.2.0.* Whether a resource keeps its data across restarts of an emulator started with
`-state-dir`. It can be set at three levels, and the nearest one decides:

| Level | Key | Applies to |
|---|---|---|
| manifest | `persistence` at the root | every resource |
| service | `sqs.persistence`, `kinesis.persistence`, `s3.persistence`, `dynamodb.persistence`, `stepFunctions.persistence`, `secretsManager.persistence`, `ssm.persistence`, `iam.persistence`, `sns.persistence`, `eventBridge.persistence`, `lambda.persistence` | every resource of the service, declared or created through the API |
| resource | `persistence` on a queue, stream, bucket, table, state machine, secret, parameter, IAM policy, group, role or user, topic (with its subscriptions), bus (with its rules and their targets) or function (with its versions, aliases and mappings) | that resource |

EventBridge Scheduler has no manifest keys: its groups and schedules follow the root
`persistence`. Under [`accounts`](#accounts), each account takes the same keys, and its root
`persistence`, unset, follows the manifest's.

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
`-account` says otherwise; a queue declared under [`accounts`](#accounts) has that account's id.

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
| `notifications[].queue` | string | | a standard queue of the manifest |
| `notifications[].topic` | string | | a standard topic of the manifest, instead of a queue |
| `notifications[].function` | string | | a Lambda function of the manifest, instead of a queue |
| `notifications[].events` | list | `[s3:ObjectCreated:*]` | S3 event types |
| `notifications[].prefix`, `.suffix` | string | none | filter on the object key |
| `cors[].allowedOrigins`, `.allowedMethods` | list | required | origins (one `*` wildcard each) and methods (`GET`, `PUT`, `POST`, `DELETE`, `HEAD`) a rule allows |
| `cors[].allowedHeaders`, `.exposeHeaders` | list | none | request headers a preflight may list; response headers a browser may read |
| `cors[].maxAgeSeconds`, `.id` | int, string | none | how long a browser may cache a preflight; the rule's id |
| `policy` | JSON string or mapping | none | the bucket policy, stored and returned; evaluated only with [`-enforce-iam`](../guides/iam-enforcement.md) |
| `policyFile` | path | none | the policy in a JSON file, relative to the manifest; not with `policy` |
| `eventBridge` | bool | `false` | send the bucket's object events to the default EventBridge bus, as an `EventBridgeConfiguration` does |
| `persistence` | bool | the service's | see above |

CORS rules are enforced (see [S3](services.md#cors)). `cors` and `policy` are set on every start,
also on a bucket kept in `-state-dir`: a rule or a policy a test put through the API is replaced
by the manifest's, or removed when the manifest has none.

```yaml
s3:
  buckets:
    - name: packages
      versioning: true
      lifecycle:
        - {prefix: tmp/, expirationDays: 7}
      notifications:
        - {queue: uploads, prefix: incoming/, suffix: .zip}
      cors:
        - allowedOrigins: ["https://app.example.com"]
          allowedMethods: [GET, PUT]
          allowedHeaders: ["*"]
          exposeHeaders: [ETag]
          maxAgeSeconds: 3000
      policyFile: packages-policy.json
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
| `globalIndexes[]` | index | none | global secondary indexes: also `partitionKey`; or, for a multi-attribute key, `partitionKeys` and `sortKeys`, lists of up to four keys each |
| `stream` | `KEYS_ONLY`, `NEW_IMAGE`, `OLD_IMAGE` or `NEW_AND_OLD_IMAGES` | none | enables the table's DynamoDB stream with this view type |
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
      stream: NEW_AND_OLD_IMAGES
      localIndexes:
        - name: by-status
          sortKey: {name: status}
          projection: INCLUDE
          nonKeyAttributes: [total]
      globalIndexes:
        - name: by-region
          partitionKeys: [{name: country}, {name: region}]
          sortKeys: [{name: placed_on}, {name: order_id, type: N}]
```

A global index's `partitionKeys` and `sortKeys` make a multi-attribute key, as in DynamoDB: an item
is in the index when it has every one of the attributes, a query gives all the partition key
attributes and the sort key attributes from the left. Either list can stand beside the single form
of the other key (`partitionKey` with `sortKeys`, say).

Tables are created `PAY_PER_REQUEST` and `ACTIVE` at once. Over saved data, a table keeps its
stream while `stream` names the same view type; a different one, or none, disables it, and a new
stream is enabled when one is named.

## `stepFunctions.stateMachines[]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | the state machine name |
| `definition` | string | | the Amazon States Language definition, inline |
| `definitionFile` | string | | a file with it, relative to the manifest |
| `substitutions` | map | none | replaces each `${key}` in the definition with its value |
| `type` | `STANDARD` or `EXPRESS` | `STANDARD` | the type; the executions of an `EXPRESS` machine are not recorded, see [Step Functions](services.md#step-functions) |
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

## `secretsManager.secrets[]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | the secret name |
| `value` | string | | the secret string, inline |
| `valueFile` | string | | a file with it, relative to the manifest; the whole file is the value |
| `persistence` | bool | the service's | see above |

Exactly one of `value` and `valueFile` is required. The secret has one version, `AWSCURRENT`, and
its ARN ends in a random suffix, as in AWS.

```yaml
secretsManager:
  secrets:
    - name: db/password
      value: hunter2
    - name: tls/private-key
      valueFile: certs/key.pem
```

## `ssm.parameters[]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | the parameter name, such as `/app/feature-flag` |
| `value` | string | required | the value |
| `type` | `String`, `StringList` or `SecureString` | `String` | the type; a `SecureString` is kept as plain text |
| `persistence` | bool | the service's | see above |

```yaml
ssm:
  parameters:
    - name: /app/feature-flag
      value: "on"
    - name: /app/hosts
      value: a.example.com,b.example.com
      type: StringList
```

A secret or parameter is created at version 1 when it does not exist. One that exists, kept from an
earlier run with `-state-dir`, keeps its value and versions: the manifest never overwrites it.

## `iam`

IAM is global, so its section names no region. The policies are created first, then the groups,
the roles and the users, so each can refer to those before it; all of them before the other
services' resources.

A policy document, wherever one is expected, is given in one of three forms:

- the name of a file, relative to the manifest (`trust.json`); with `stratustest.WithManifest`,
  relative to the working directory of the test;
- inline JSON, as a string starting with `{`;
- inline YAML, written as JSON.

It must be JSON with a `Statement`: see [IAM](services.md#iam). The policies are evaluated only
with [`-enforce-iam`](../guides/iam-enforcement.md); the manifest itself is applied whatever
they say.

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

## `sns.topics[]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | the topic name; ending in `.fifo` makes a FIFO topic |
| `displayName` | string | `""` | `DisplayName` |
| `contentBasedDeduplication` | bool | `false` | FIFO topics only |
| `maximumMessageSize` | int | SNS's 262144 | `MaximumMessageSize`, 1024 to 1048576 bytes; above 262144 the topic takes only queue, Lambda and Firehose subscriptions, at most 100 |
| `subscriptions[].queue` | string | required | a queue of the manifest; a FIFO queue only on a FIFO topic |
| `subscriptions[].rawMessageDelivery` | bool | `false` | deliver the message itself, with its attributes, instead of SNS's JSON envelope |
| `subscriptions[].filterPolicy` | map | none | the filter policy, written in YAML |
| `subscriptions[].filterPolicyScope` | `MessageAttributes` or `MessageBody` | `MessageAttributes` | what the filter policy applies to |
| `persistence` | bool | the service's | see above; it covers the topic's subscriptions |

```yaml
sns:
  topics:
    - name: orders
      subscriptions:
        - {queue: billing, rawMessageDelivery: true, filterPolicy: {type: [order_placed]}}
        - queue: audit
          filterPolicyScope: MessageBody
          filterPolicy:
            order:
              total: [{numeric: [">", 100]}]
    - name: ledger.fifo
      contentBasedDeduplication: true
      subscriptions:
        - {queue: ledger.fifo}
```

The subscriptions are confirmed at once. A broken filter policy stops the start. The topic ARN is
`arn:aws:sns:<region>:<account>:<name>`.

## `eventBridge.buses[]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | the bus name; `default` always exists and may be listed to add rules to it |
| `description` | string | `""` | the bus's description |
| `rules[].name` | string | required | the rule name |
| `rules[].eventPattern` | mapping or JSON string | | the event pattern, written in YAML or as JSON text |
| `rules[].schedule` | string | | `rate(...)` or `cron(...)`; on the `default` bus only |
| `rules[].state` | `ENABLED` or `DISABLED` | `ENABLED` | the rule's state |
| `rules[].description` | string | `""` | the rule's description |
| `rules[].targets[]` | target | none | at most five, as in EventBridge |
| `persistence` | bool | the service's | see above; it covers the bus's rules and their targets |

A rule needs an `eventPattern`, a `schedule`, or both. A target names exactly one of:

| Key | Target |
|---|---|
| `queue` | a queue of the manifest |
| `topic` | a topic of the manifest |
| `stateMachine` | a state machine of the manifest, started with the event as its input |
| `stream` | a Kinesis stream of the manifest |
| `bus` | a bus of the manifest, or `default` |
| `arn` | any ARN, such as a Lambda function or a CloudWatch Logs log group; needs an `id` |

and may have:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `id` | string | the name of the queue, topic, state machine, stream or bus | the target's `Id` |
| `input` | mapping or JSON string | none | a constant input, instead of the event |
| `inputPath` | string | none | a JSON path, such as `$.detail`, that selects the input |
| `inputTransformer.inputPathsMap`, `.inputTemplate` | map, string | none | an input transformer |
| `messageGroupId` | string | none | the message group of a FIFO queue target; required for one |
| `partitionKeyPath` | string | the event's id | the JSON path of a stream target's partition key |
| `deadLetterQueue` | string | none | a queue of the manifest that gets the events this target could not take |

```yaml
eventBridge:
  buses:
    - name: orders
      rules:
        - name: order-placed
          eventPattern: {source: [orders], detail-type: [OrderPlaced]}
          targets:
            - {queue: billing, deadLetterQueue: billing-dlq}
            - {topic: notifications, inputPath: $.detail}
            - {stateMachine: fulfil}
            - {stream: events, partitionKeyPath: $.detail.id}
            - id: summary
              queue: audit
              inputTransformer:
                inputPathsMap: {id: $.detail.id}
                inputTemplate: '{"order": <id>}'
    - name: default
      rules:
        - name: nightly
          schedule: cron(0 2 * * ? *)
          targets: [{queue: jobs}]
```

The buses and rules are created after every other resource. Over a bus kept from an earlier run,
the manifest's rules take its pattern, schedule, state and description, and its targets are put
by id; rules and targets added through the API stay.

## `lambda.functions[]`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | the function name |
| `endpoint` | URL | | an HTTP endpoint speaking the Runtime Interface Emulator protocol, such as an AWS base image on port 8080; stored as the tag `stratus:endpoint` |
| `zipFile` | path | | the deployment package, relative to the manifest; with a `provided.al2` or `provided.al2023` runtime, its `bootstrap` runs in stratus |
| `runtime` | string | none | the runtime; required with `zipFile` |
| `handler` | string | none | `Handler`, given to the runtime as `_HANDLER` |
| `image` | string | `stratus/endpoint:latest` | the `ImageUri` of an endpoint function without `zipFile` |
| `role` | ARN | `arn:aws:iam::<account>:role/stratus-lambda` | the execution role, stored |
| `description` | string | `""` | `Description` |
| `environment` | map | none | environment variables |
| `timeoutSeconds` | int | `3` | `Timeout`, 1 to 1800, applied |
| `memorySize` | int | `128` | `MemorySize` in MB, 128 to 10240, stored |
| `tags` | map | none | tags |
| `eventSources[]` | list | none | event source mappings, below |
| `persistence` | bool | the service's | see above; it covers the function's versions, aliases and mappings |

A function needs an `endpoint`, a `zipFile`, or both (then the endpoint is used). Each
`eventSources[]` entry names exactly one source of the manifest:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `queue` | string | | a queue |
| `stream` | string | | a Kinesis stream |
| `table` | string | | a table with a `stream`; its current stream is read |
| `batchSize` | int | 10 for a queue, 100 for a stream | records per invocation |
| `batchingWindowSeconds` | int | `0` | how long to gather records before invoking |
| `startingPosition` | `TRIM_HORIZON` or `LATEST` | `TRIM_HORIZON` | streams and tables only |
| `enabled` | bool | `true` | whether the mapping reads |
| `reportBatchItemFailures` | bool | `false` | the function reports the records that failed (`batchItemFailures`) |
| `maximumRetryAttempts` | int | retry until success | streams and tables only |
| `bisectBatchOnFunctionError` | bool | `false` | streams and tables only |

```yaml
lambda:
  persistence: true
  functions:
    - name: resize
      endpoint: http://resize:8080
      timeoutSeconds: 10
      environment: {BUCKET: images}
      eventSources:
        - {queue: resize-jobs, batchSize: 5, reportBatchItemFailures: true}
    - name: orders
      runtime: provided.al2023
      handler: bootstrap
      zipFile: build/orders.zip
      eventSources:
        - {table: orders, startingPosition: LATEST}
        - {stream: clicks, maximumRetryAttempts: 3}
```

The functions are created after the queues, streams, tables and topics, and before the state
machines, so a definition can name a function's ARN,
`arn:aws:lambda:<region>:<account>:function:<name>`. Over saved data, a function takes the
manifest's code and settings, and a mapping between the same function and source keeps its
position. See [Lambda functions](../guides/lambda.md).

## `accounts`

The resources of accounts other than the default one. Each key is an account id, 12 digits,
quoted so that YAML reads it as text. Each value holds the sections a manifest has at its top
level, `persistence` included, with the same keys and checks:

```yaml
accounts:
  "111111111111":
    sqs:
      queues:
        - name: orders
          deadLetter: {queue: orders-dlq, maxReceiveCount: 3}
        - name: orders-dlq
  "222222222222":
    persistence: false
    s3:
      buckets:
        - name: lake
          notifications:
            - queue: lake-events
    sqs:
      queues: [{name: lake-events}]
```

- A name inside an account refers to a resource of that account: `deadLetter.queue`, a bucket's
  `notifications[].queue`, a rule's targets. To target another account's resource, use an ARN
  where the section takes one (an EventBridge target's `arn`), or set it up through the API.
- Bucket names are shared by all accounts: a bucket declared in two accounts is an error.
- The default account, `000000000000` or the one `-account` names, is not declared under
  `accounts`: its resources are the top-level sections. stratus refuses to start otherwise.
- `accounts`, `accessKeys` and `faults` cannot be nested inside an account.
- An account's `persistence`, unset, follows the manifest's top-level `persistence`.

An account the manifest does not declare still exists from its first use, empty.
[Several accounts](../guides/accounts.md) explains how a request picks its account.

## `accessKeys`

Maps access key ids to accounts, for credentials that cannot be an account id themselves:

```yaml
accessKeys:
  AKIATEAMBLUE: "222222222222"
  AKIATEAMGREEN: "333333333333"
```

A request signed with `AKIATEAMBLUE` acts in account `222222222222`. A key of 12 digits needs no
entry, and may not have one: it is its own account. A key IAM or STS of the emulator issued acts
in the account of its user or role, whatever this section says.

## `faults`

*Newer than 0.4.0.*

The [faults](../guides/throttling-and-failures.md#fault-injection) the emulator starts with: each
makes the API calls it matches fail, answer late, or both. `POST /_stratus/reset` brings them
back, with their counts; faults added over `/_stratus/faults` are gone after it.

```yaml
faults:
  - service: dynamodb             # required; "*" is every service
    operation: PutItem            # default: every operation
    resource: orders              # an ARN, a pattern of it with *, or a name; default: every call
    account: "111111111111"       # default: every account
    kind: throttling              # throttling, internal-error, service-unavailable or error
    count: 5                      # default: until it is removed
    probability: 0.2              # default: always
  - service: s3
    operation: GetObject
    delay: 300ms                  # only slow: no kind and no code
  - service: kinesis
    code: KMSThrottlingException  # an error of its own, kind "error"
    status: 400                   # default: 400
    message: Rate exceeded        # default: a message of stratus
```

| Key | Meaning |
|---|---|
| `service` | `sqs`, `sns`, `s3`, `dynamodb`, `dynamodbstreams`, `kinesis`, `lambda`, `states`, `events`, `scheduler`, `secretsmanager`, `ssm`, `iam`, `sts`; the manifest's own section names `stepFunctions`, `eventBridge` and `secretsManager` are understood too. `*` is every service |
| `operation` | the API operation: `PutItem`, `SendMessage`, `GetObject`, `Invoke` |
| `resource` | a resource the call names: its ARN, a pattern of it with `*`, or its name |
| `account` | the account the call acts in, 12 digits, quoted |
| `kind` | `throttling`, `internal-error` or `service-unavailable`: the service's own error for it, listed in the [guide](../guides/throttling-and-failures.md#what-a-fault-does). `error`: the error `code` names |
| `code`, `status`, `message` | the error's code, HTTP status (400 to 599) and message, in place of the kind's |
| `count` | how many calls the fault applies to, after which it is gone |
| `probability` | the chance, above 0 and up to 1, that the fault applies to a call it matches |
| `delay` | how long the call waits before its answer, as a duration: `250ms`, `2s` |

The start fails on a fault without a `service` or with one stratus does not serve, on one with
neither a `kind`, a `code` nor a `delay`, and on a value out of its range. An operation or a
resource that does not exist is not an error: the fault matches nothing.

`faults` is a top-level section, for all accounts: it cannot be nested under `accounts`, where
`account` in a fault says the same. Faults are not kept across restarts by `-state-dir`; the
manifest declares them again. Whether capacity is enforced is not in the manifest: it is the
`-enforce-capacity` flag.

## Applied over saved data

With `-state-dir`, the manifest is applied over the data brought back at start. A missing
resource is created. An existing one takes the settings that can change in place, and the start
stops on a change that cannot. The table in [Keeping data across
restarts](../guides/persistence.md#change-the-manifest-of-a-running-stack) lists which is which.
Without `-state-dir` stratus starts empty, and the same rules give the same resources.
