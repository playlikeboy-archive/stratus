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
bucket and object tagging, event notifications to queues and to SNS topics.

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
`arn:aws:states:::sqs:sendMessage` and `arn:aws:states:::sns:publish` integrations.

**Not emulated:** `Parallel`, `Map`, `.sync` integrations, integrations other than SQS and SNS,
JSONata, activities, versions and aliases.

## SNS

Query protocol.

`ConfirmSubscription` · `CreateTopic` · `DeleteTopic` · `GetSubscriptionAttributes` ·
`GetTopicAttributes` · `ListSubscriptions` · `ListSubscriptionsByTopic` · `ListTagsForResource` ·
`ListTopics` · `Publish` · `PublishBatch` · `SetSubscriptionAttributes` · `SetTopicAttributes` ·
`Subscribe` · `TagResource` · `Unsubscribe` · `UntagResource`

**Covers:** standard and FIFO topics (message groups, deduplication by id or by content, sequence
numbers); subscriptions of SQS queues of the same emulator, confirmed at once; HTTP and HTTPS
endpoints with the confirmation flow (`SubscriptionConfirmation`, `SubscribeURL`, the
`x-amz-sns-*` headers, `UnsubscribeConfirmation`); the message envelope SNS delivers, field for
field and signed; `RawMessageDelivery`; `MessageStructure: json`; filter policies on message
attributes and on the body (`FilterPolicyScope`) with exact values, `anything-but`, `prefix`,
`suffix`, `equals-ignore-case`, `numeric`, `exists`, `cidr` and `$or`; a subscription's
`RedrivePolicy` dead-letter queue for a message that could not be delivered; tags; S3 event
notifications to topics; the Step Functions `sns:publish` integration.

**Not emulated:** email, SMS and mobile push (`PhoneNumber`, platform applications and endpoints),
Firehose, delivery retries and delivery policies (stored and returned, not applied), message data
protection, archiving and replay, `AddPermission` and `RemovePermission`. A protocol other than
`sqs`, `http` and `https`, such as `lambda`, is accepted only once another service of the emulator
provides it.

**Differences from SNS:**

- Messages reach queues before `Publish` returns, so a test can receive at once. HTTP(S) endpoints
  get theirs in the background, as in SNS, once, with no retry; an answer other than 2xx, or none
  within 15 seconds, sends the message to the subscription's dead-letter queue, if it has one.
- The `SubscribeURL`, `UnsubscribeURL` and `SigningCertURL` of a message point at the emulator, under
  `/_stratus/sns/`, on the host the publishing or subscribing request used; a message published by
  another service (S3, Step Functions) uses `http://localhost:4566`. An endpoint can fetch them
  without signing.
- Messages are signed (`SignatureVersion` 1 or 2) with a key the emulator generates, whose
  certificate is at `SigningCertURL`. A validator that insists on a certificate from
  `sns.<region>.amazonaws.com` refuses it.
- HTTPS endpoints must present a certificate the system trusts, as with SNS.
- A message of a FIFO topic delivered in its envelope carries `SequenceNumber` after `MessageId`,
  and keeps the signature fields.
- `MessageGroupId` is accepted on a standard topic and passed to the queues. A FIFO topic delivers
  to queues and to the protocols of other services, not to HTTP(S) endpoints.
- Confirmation tokens do not expire, and the `SubscribeURL` of an `UnsubscribeConfirmation` does not
  restore the subscription.
- Filter policies are checked for their syntax and for the limit of 150 combinations; the limits on
  the number of keys and of policies per account are not applied.
