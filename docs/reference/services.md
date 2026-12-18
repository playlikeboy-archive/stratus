# Services and operations

Every service is served on `:4566`. A request reaches its service by its `X-Amz-Target` header
(the JSON protocols), else by the service named in its SigV4 credential scope, else S3. Signatures
are never checked.

An operation that is not listed answers with an error that names it, such as `NotImplemented` for
`GetBucketPolicy`. Some optional request settings are accepted and have no effect:
server-side encryption, DynamoDB stream and tag settings on `CreateTable`, and consumed-capacity
reporting.

## SQS

JSON protocol (current SDKs) and query protocol (older SDKs and tools).

`CancelMessageMoveTask` · `ChangeMessageVisibility` · `ChangeMessageVisibilityBatch` ·
`CreateQueue` · `DeleteMessage` · `DeleteMessageBatch` · `DeleteQueue` · `GetQueueAttributes` ·
`GetQueueUrl` · `ListDeadLetterSourceQueues` · `ListMessageMoveTasks` · `ListQueues` ·
`ListQueueTags` · `PurgeQueue` · `ReceiveMessage` · `SendMessage` · `SendMessageBatch` ·
`SetQueueAttributes` · `StartMessageMoveTask` · `TagQueue` · `UntagQueue`

**Covers:** standard and FIFO queues, delays, visibility timeouts, long polling, message and system
attributes, dead-letter queues, message move tasks, batches, retention, tags.

**Not emulated:** permissions (`AddPermission`, `RemovePermission`).

**Message move tasks** differ from SQS in a few ways:

- A task moves every available message at once and is recorded as `COMPLETED`; it is never
  `RUNNING`, so `CancelMessageMoveTask` always answers `ResourceNotFoundException`.
- `MaxNumberOfMessagesPerSecond` is validated (1 to 500) and reported back, but not applied.
- In-flight and delayed messages stay in the dead-letter queue, and their receipt handles stay
  valid; a later task moves them once they are visible again.
- The last 10 tasks of each queue are kept. A redrive from the web panel is recorded as a task too.

## Kinesis

`AddTagsToStream` · `CreateStream` · `DecreaseStreamRetentionPeriod` · `DeleteStream` ·
`DescribeStream` · `DescribeStreamSummary` · `GetRecords` · `GetShardIterator` ·
`IncreaseStreamRetentionPeriod` · `ListShards` · `ListStreams` · `ListTagsForStream` · `PutRecord` ·
`PutRecords` · `RemoveTagsFromStream` · `StartStreamEncryption` · `StopStreamEncryption`

**Covers:** streams and shards, every shard iterator type with expiry, `MillisBehindLatest`,
retention, tags, server-side encryption settings (stream status stays `ACTIVE` without an `UPDATING`
transition, and `StopStreamEncryption` clears encryption regardless of which `KeyId` is supplied).
Sequence numbers are 56 digits, like Kinesis's, and grow across streams of the same name: a checkpoint
of an earlier stream (deleted, or from before a restart without `-state-dir`) is refused with
`InvalidArgumentException`, as Kinesis does.

**Not emulated:** enhanced fan-out (`SubscribeToShard`, `RegisterStreamConsumer`), shard split and
merge, `UpdateShardCount`.

## S3

REST protocol, path-style and virtual-hosted-style (`<bucket>.localhost`, `<bucket>.s3.<domain>`).

| Buckets | Objects | Multipart |
|---|---|---|
| `ListBuckets` | `PutObject` | `CreateMultipartUpload` |
| `CreateBucket` | `GetObject` (ranges, conditions, `partNumber`) | `UploadPart` |
| `HeadBucket` | `HeadObject` | `UploadPartCopy` |
| `DeleteBucket` | `CopyObject` | `CompleteMultipartUpload` |
| `GetBucketLocation` | `DeleteObject` | `AbortMultipartUpload` |
| `Get`/`PutBucketVersioning` | `DeleteObjects` | `ListParts` |
| `Get`/`Put`/`DeleteBucketLifecycleConfiguration` | `ListObjects`, `ListObjectsV2` | `ListMultipartUploads` |
| `Get`/`PutBucketNotificationConfiguration` | `ListObjectVersions` | |
| `Get`/`Put`/`DeleteBucketTagging` | `Get`/`Put`/`DeleteObjectTagging` | |

**Covers:** versioning and delete markers, range and conditional requests, every checksum
algorithm (CRC32, CRC32C, CRC64NVME, SHA-1, SHA-256) with full-object and composite multipart
checksums, `aws-chunked` bodies with trailers, presigned URLs and their expiry, lifecycle expiry,
bucket and object tagging, event notifications to queues.

**Not emulated** (each answers `NotImplemented` with its name): ACLs, policies, CORS,
encryption configuration, website, logging, ownership controls, public access block, object lock,
retention and legal hold, replication, `GetObjectAttributes`, `RestoreObject`,
`SelectObjectContent`.

## DynamoDB

`BatchGetItem` · `BatchWriteItem` · `CreateTable` · `DeleteItem` · `DeleteTable` · `DescribeTable` ·
`DescribeTimeToLive` · `GetItem` · `ListTables` · `PutItem` · `Query` · `Scan` ·
`TransactGetItems` · `TransactWriteItems` · `UpdateItem` · `UpdateTimeToLive`

**Covers:** the full expression language (conditions, filters, projections, updates), the legacy
parameters (`Expected`, `QueryFilter`, `ConditionalOperator`), local and global secondary indexes
with every projection, pagination, batches, transactions, TTL.

**Not emulated:** streams, `UpdateTable`, backups, consumed-capacity reporting, reserved-word
checks.

TTL deletes expired items every `-ttl-interval`, or on `POST /_stratus/expire-ttl`. Like DynamoDB,
it ignores a TTL attribute that is not a number, and one more than five years in the past.

## Step Functions

`CreateActivity` · `CreateStateMachine` · `DeleteActivity` · `DeleteStateMachine` ·
`DescribeActivity` · `DescribeExecution` · `DescribeStateMachine` · `GetActivityTask` ·
`GetExecutionHistory` · `ListActivities` · `ListExecutions` · `ListStateMachines` ·
`ListTagsForResource` · `SendTaskFailure` · `SendTaskHeartbeat` · `SendTaskSuccess` ·
`StartExecution` · `StartSyncExecution` · `StopExecution` · `TagResource` · `UntagResource` ·
`UpdateStateMachine` · `ValidateStateMachineDefinition`

**Covers:** Amazon States Language with `Pass`, `Task`, `Wait`, `Choice`, `Parallel`, `Map`,
`Succeed` and `Fail`; `InputPath`, `Parameters`, `ResultSelector`, `ResultPath`, `OutputPath`;
every intrinsic function (`States.Format`, `StringToJson`, `JsonToString`, `Array`,
`ArrayPartition`, `ArrayContains`, `ArrayRange`, `ArrayGetItem`, `ArrayLength`, `ArrayUnique`,
`Base64Encode`, `Base64Decode`, `Hash`, `JsonMerge`, `MathRandom`, `MathAdd`, `StringSplit`,
`UUID`) with AWS's argument limits; JSONata (`QueryLanguage` on the machine or a state,
`Arguments`, `Output`, `Condition`, `Items`, `{% %}` anywhere a value is taken) and variables
(`Assign` with JSONPath or JSONata, `$name` in paths and expressions, `$states.input`, `.result`,
`.errorOutput`, `.context`); `Retry` and `Catch`; timeouts and heartbeats; task tokens
(`.waitForTaskToken`); activities and their workers; tags on state machines and activities;
`StartSyncExecution` for `EXPRESS` machines. Every execution event is recorded, including
`ParallelState*`, `MapState*`, `MapIteration*`, `Activity*` and the assigned variables of
`*StateExited`. `CreateStateMachine` refuses an invalid definition with `InvalidDefinition`, and
`ValidateStateMachineDefinition` reports the same problem as its one diagnostic.

**Integrations** with the services of the same emulator:

| Resource | Calls |
|---|---|
| `arn:aws:states:::sqs:sendMessage` | SQS `SendMessage` |
| `arn:aws:states:::dynamodb:getItem`, `putItem`, `updateItem`, `deleteItem` | DynamoDB; errors are named `DynamoDB.<Exception>` |
| `arn:aws:states:::states:startExecution` (`.sync`, `.sync:2`) | a nested execution; `.sync` waits and returns its description, `.sync:2` with `Input` and `Output` as JSON |
| `arn:aws:states:::aws-sdk:sqs:<action>` | any SQS operation |
| `arn:aws:states:::aws-sdk:dynamodb:<action>` | any DynamoDB operation |
| `arn:aws:states:::aws-sdk:kinesis:<action>` | any Kinesis operation |
| `arn:aws:states:::aws-sdk:sfn:<action>` | any Step Functions operation |
| `arn:aws:states:::aws-sdk:s3:<action>` | `listBuckets`, `createBucket`, `deleteBucket`, `headBucket`, `listObjects`, `listObjectsV2`, `getObject`, `headObject`, `putObject`, `deleteObject`, `copyObject`, `getObjectTagging` |

An `aws-sdk:` task takes the action's request in `Parameters` (or `Arguments`) with PascalCase
fields and returns its response the same way. A service error fails the task as
`<Service>.<Code>Exception` (`Sqs.QueueDoesNotExistException`,
`DynamoDb.ConditionalCheckFailedException`, `S3.NoSuchKeyException`,
`Kinesis.ResourceNotFoundException`, `Sfn.ExecutionDoesNotExistException`); a code that already
ends in `Exception` is not extended.

JSONata is evaluated by [gnata](https://github.com/recolabs/gnata) (JSONata 2.x, MIT), with Step
Functions' own functions `$partition`, `$range`, `$hash`, `$random`, `$uuid` and `$parse`; `$eval`
is refused, as in Step Functions.

**Not emulated:** versions and aliases (`PublishStateMachineVersion`, `*StateMachineAlias`,
`ListStateMachineVersions`), `ItemReader` and `ResultWriter` (a definition with either is
refused), map runs (`DescribeMapRun`, `ListMapRuns`, `UpdateMapRun`), `RedriveExecution`,
`TestState`, `DescribeStateMachineForExecution`, `Credentials` on a Task, integrations with
services stratus does not emulate, and `aws-sdk:s3` actions not listed above.

**Differences from Step Functions:**

- A `DISTRIBUTED` `Map` runs its items like an inline one, from its input, with no map run;
  `ToleratedFailureCount` and `ToleratedFailurePercentage` also apply to inline maps.
- State names must be unique across the whole definition, branches and item processors included.
- A `Parallel` branch or `Map` item processor takes the query language of its state unless it
  names its own.
- A restored execution that was inside a `Parallel` or `Map` state runs that state again from its
  start; one waiting on a `startExecution.sync` task starts a new child execution.
- `StartSyncExecution` executions are not listed and cannot be described afterwards. The AWS SDKs
  send `StartSyncExecution` to the host `sync-<endpoint>`, so turn the host prefix off when the
  endpoint is an IP address or `localhost` (in Go, `smithyhttp.DisableEndpointHostPrefix` set in
  an `Initialize` middleware).
- `GetActivityTask` waits up to 60 seconds of real time, whatever the fake clock says.
- `States.Hash` hashes a non-string value as its JSON text; the size limits of variables and of
  an `Assign` are not enforced.
- `aws-sdk:` results have no `SdkHttpMetadata` or `SdkResponseMetadata`; an unknown action fails
  when the task runs, not when the machine is created.
- A task on an activity that does not exist fails with `States.ActivityDoesNotExist`.
