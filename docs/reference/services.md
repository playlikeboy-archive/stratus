# Services and operations

Every service is served on `:4566`. A request reaches its service by its `X-Amz-Target` header
(the JSON protocols), else by the service named in its SigV4 credential scope, else S3. Signatures
are never checked.

An operation that is not listed answers with an error that names it, such as `NotImplemented` for
`GetBucketPolicy`. Some optional request settings are accepted and have no effect:
server-side encryption and a DynamoDB table class.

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
`DescribeTimeToLive` · `GetItem` · `ListTables` · `ListTagsOfResource` · `PutItem` · `Query` · `Scan` ·
`TagResource` · `TransactGetItems` · `TransactWriteItems` · `UntagResource` · `UpdateItem` ·
`UpdateTable` · `UpdateTimeToLive`

DynamoDB Streams (`X-Amz-Target: DynamoDBStreams_20120810.*`, signed for `dynamodb`):
`DescribeStream` · `GetRecords` · `GetShardIterator` · `ListStreams`

**Covers:** the full expression language (conditions, filters, projections, updates), the legacy
parameters (`Expected`, `QueryFilter`, `ConditionalOperator`), local and global secondary indexes
with every projection, pagination, batches, transactions, TTL; `UpdateTable` creating and deleting
global indexes, changing the billing mode and the table's and indexes' provisioned throughput,
enabling and disabling the stream and deletion protection, which `DeleteTable` honours; tags on
`CreateTable` and through the tagging operations; streams with every view type (`KEYS_ONLY`,
`NEW_IMAGE`, `OLD_IMAGE`, `NEW_AND_OLD_IMAGES`), every shard iterator type (`TRIM_HORIZON`,
`LATEST`, `AT_SEQUENCE_NUMBER`, `AFTER_SEQUENCE_NUMBER`, `AT_TIMESTAMP`) and iterator expiry; consumed-capacity reporting
(`ReturnConsumedCapacity`); reserved-word checks in expressions.

**Not emulated:** backups and point-in-time recovery, global tables (`ReplicaUpdates` is refused),
Kinesis streaming destinations, imports and exports, resource policies.

TTL deletes expired items every `-ttl-interval`, or on `POST /_stratus/expire-ttl`. Like DynamoDB,
it ignores a TTL attribute that is not a number, and one more than five years in the past.

**`UpdateTable`** differs from DynamoDB in a few ways:

- Every change is complete when the call answers: the table stays `ACTIVE`, never `UPDATING`, and a
  new global index is `ACTIVE` at once, backfilled from the items already there, never `CREATING`.
  So `ResourceInUseException` for a table that is still updating never happens.
- An item already in the table whose attribute has another type than the new index's key, or is an
  empty string or binary, stays out of the index, as DynamoDB's backfill leaves it; DynamoDB also
  reports such items as index violations, which stratus does not.
- As DynamoDB documents, one call changes one of the throughput (billing mode, table and index
  throughput), the global indexes (one created or deleted, else `LimitExceededException`) and the
  stream; deletion protection goes with any of them. The wording of this error, and of some other
  validation errors, is stratus's own.
- Switching to `PAY_PER_REQUEST` is not limited to once a day, nor throughput decreases to DynamoDB's
  daily quota. Attribute definitions an update does not use are ignored.
- A global index of a `PROVISIONED` table created without a throughput of its own, through the Go
  API or `CreateTable`, takes the table's.

**Streams** differ from DynamoDB Streams in a few ways:

- A stream has one shard, for its whole life: shards never roll over or split, so `DescribeStream`
  with the `CHILD_SHARDS` filter finds none. A stream is `ENABLED` or `DISABLED` at once.
- A record is written for every write that changes an item: `PutItem`, `UpdateItem`, `DeleteItem`,
  `BatchWriteItem`, `TransactWriteItems` and TTL deletion, whose record carries the `userIdentity`
  of `dynamodb.amazonaws.com`. A write that changes nothing writes none.
- `ApproximateCreationDateTime` is the write's time, in whole seconds. `SizeBytes` is the size of
  the keys and images the record holds, by DynamoDB's item size rules. Sequence numbers are 21
  digits, unique in the emulator and growing; those of one stream have gaps.
- A disabled stream, and the stream of a deleted table, stay readable. Records older than 24 hours,
  and streams disabled longer ago, are dropped only when a test asks through the Go API
  (`TrimStreams`); until then nothing is trimmed.
- A shard iterator is valid for 15 minutes. `GetRecords` returns at once, at most 1,000 records
  or 1 MB; the next iterator of a disabled stream's shard read to its end is absent.

## Step Functions

`CreateStateMachine` · `DeleteStateMachine` · `DescribeExecution` · `DescribeStateMachine` ·
`GetExecutionHistory` · `ListExecutions` · `ListStateMachines` · `SendTaskFailure` ·
`SendTaskHeartbeat` · `SendTaskSuccess` · `StartExecution` · `StopExecution` · `UpdateStateMachine`

**Covers:** Amazon States Language with `Pass`, `Task`, `Wait`, `Choice`, `Succeed` and `Fail`;
`InputPath`, `Parameters`, `ResultSelector`, `ResultPath`, `OutputPath`; the intrinsic functions
`States.Format`, `States.StringToJson`, `States.JsonToString`, `States.Array` and `States.UUID`;
`Retry` and `Catch`; timeouts and heartbeats; task tokens (`.waitForTaskToken`); the
`arn:aws:states:::sqs:sendMessage` integration.

**Not emulated:** `Parallel`, `Map`, `.sync` integrations, integrations other than SQS, JSONata,
activities, versions and aliases.
