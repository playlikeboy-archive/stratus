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

JSON protocol (`application/x-amz-json-1.1`); CBOR is refused. The AWS SDK for Java v2 speaks CBOR
to Kinesis by default: start it with `-Daws.cborEnabled=false`, as for LocalStack.

`AddTagsToStream` · `CreateStream` · `DecreaseStreamRetentionPeriod` · `DeleteResourcePolicy` ·
`DeleteStream` · `DeregisterStreamConsumer` · `DescribeLimits` · `DescribeStream` ·
`DescribeStreamConsumer` · `DescribeStreamSummary` · `DisableEnhancedMonitoring` ·
`EnableEnhancedMonitoring` · `GetRecords` · `GetResourcePolicy` · `GetShardIterator` ·
`IncreaseStreamRetentionPeriod` · `ListShards` · `ListStreamConsumers` · `ListStreams` ·
`ListTagsForResource` · `ListTagsForStream` · `MergeShards` · `PutRecord` · `PutRecords` ·
`PutResourcePolicy` · `RegisterStreamConsumer` · `RemoveTagsFromStream` · `SplitShard` ·
`StartStreamEncryption` · `StopStreamEncryption` · `SubscribeToShard` · `TagResource` ·
`UntagResource` · `UpdateShardCount` · `UpdateStreamMode`

**Covers:** streams and shards, every shard iterator type with expiry, `MillisBehindLatest`,
retention, tags of streams and consumers, server-side encryption settings (stream status stays
`ACTIVE` without an `UPDATING` transition, and `StopStreamEncryption` clears encryption regardless
of which `KeyId` is supplied). Sequence numbers are 56 digits, like Kinesis's, and grow across
streams of the same name: a checkpoint of an earlier stream (deleted, or from before a restart
without `-state-dir`) is refused with `InvalidArgumentException`, as Kinesis does.

- **Resharding.** `SplitShard`, `MergeShards` and `UpdateShardCount` (`UNIFORM_SCALING`) close
  shards and open children that name them in `ParentShardId` and `AdjacentParentShardId`. A
  closed shard keeps its records and gets an `EndingSequenceNumber`; a read that reaches its end
  answers without `NextShardIterator` and with `ChildShards`. Records go to open shards only.
  `UpdateShardCount` splits at the new boundaries, then merges pairwise, so the open shards end up
  even and every shard has at most two parents; the shards made and closed on the way stay in the
  lineage, as in Kinesis. It refuses to more than double or less than halve the open shards
  (`LimitExceededException`); an `ON_DEMAND` stream refuses all three (`ValidationException`).
  `ListShards` takes a `ShardFilter` (`AFTER_SHARD_ID`, `AT_TRIM_HORIZON`, `FROM_TRIM_HORIZON`,
  `AT_LATEST`, `AT_TIMESTAMP`, `FROM_TIMESTAMP`), kept in its `NextToken`. A closed shard that
  closed longer than the retention period ago goes from every listing when retention trimming
  runs, which happens only when a test asks for it, like the trimming of records.
- **Enhanced fan-out.** Up to 20 consumers per stream. `SubscribeToShard` answers an
  `application/vnd.amazon.eventstream` stream: the `initial-response` event, then
  `SubscribeToShardEvent`s with `Records`, `ContinuationSequenceNumber` and `MillisBehindLatest`,
  pushed as records arrive and at least every 5 seconds while idle, and `ChildShards` (without a
  continuation number) when a closed shard is read to its end, which ends the stream. A stream lasts
  5 minutes. Calling it again for the same consumer and shard within 5 seconds of a successful call
  answers `ResourceInUseException`; later, the new subscription ends the earlier one. A stream
  deleted under a subscription, or its consumer deregistered, ends it with a
  `ResourceNotFoundException` event. A stream with consumers is deleted only with
  `EnforceConsumerDeletion`.
- **HTTP/2.** `SubscribeToShard` works over HTTP/1.1 and over HTTP/2: on the plain port with prior
  knowledge (h2c), and on the `-tls-listen` port both negotiated by ALPN and with prior knowledge
  over TLS, which is what the AWS SDK for Java v2's async client (and so the KCL) does by default.
- **Accepted and reported back:** `UpdateStreamMode` (the shards stay as they are),
  enhanced monitoring metrics (none is published), resource policies of streams and consumers
  (stored, never enforced; `GetResourcePolicy` answers `{}` when there is none), `DescribeLimits`
  (`ShardLimit` is the emulator's 100000 open shards; `OnDemandStreamCountLimit` is Kinesis's
  default of 50, not enforced).

**Not emulated:** throughput limits and throttling, CloudWatch metrics, KMS (encryption is a
setting only), the 10-per-day limit of `UpdateShardCount`, warm throughput, maximum record size
settings, account settings, and the newer channel and queue operations of the API.

**Differences from Kinesis:**

- Every status change is instant: a stream is never `UPDATING` during a reshard, and a consumer
  is `ACTIVE` as soon as it is registered and gone as soon as it is deregistered.
- `UpdateShardCount` to the current count leaves even shards as they are and answers success.
- The sequence number counter is stream-wide, so a child shard's numbers start above every number
  of its parents.
- The wording of some error messages is not Kinesis's own.
- The AWS SDK for Go v2 (as of `service/kinesis` 1.60) shares one event stream decoder between
  the open streams of a client: open each concurrent subscription on a client of its own. Over
  HTTP/1.1 stratus waits 50 ms before it answers `SubscribeToShard`, to keep clear of a race in that
  SDK between closing a request body and an answer that arrives at once.

**Verified with:** the AWS SDK for Go v2 over HTTP/1.1, h2c and HTTP/2 over TLS (in the test
suite), the AWS SDK for Java v2 async client (2.33, Netty, HTTP/2) over h2c and over TLS with and
without ALPN, and a KCL 2.7.4 consumer with enhanced fan-out that read on through an
`UpdateShardCount`, by hand. The KCL's lease table needs DynamoDB's legacy `Expected` parameter,
which stratus's DynamoDB refuses: that run kept its leases in DynamoDB Local.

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
