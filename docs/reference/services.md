# Services and operations

Every service is served on `:4566`. A request reaches its service by its `X-Amz-Target` header
(the JSON protocols), else by the service named in its SigV4 credential scope, else S3. Signatures
are never checked.

An operation that is not listed answers with an error that names it, such as `NotImplemented` for
`SelectObjectContent`. Some optional request settings are accepted and have no effect:
server-side encryption, DynamoDB stream and tag settings on `CreateTable`, and consumed-capacity
reporting.

## SQS

JSON protocol (current SDKs) and query protocol (older SDKs and tools).

`CancelMessageMoveTask` · `ChangeMessageVisibility` · `ChangeMessageVisibilityBatch` ·
`CreateQueue` · `DeleteMessage` · `DeleteMessageBatch` · `DeleteQueue` · `GetQueueAttributes` ·
`GetQueueUrl` · `ListDeadLetterSourceQueues` · `ListMessageMoveTasks` · `ListQueues` ·
`ListQueueTags` · `PurgeQueue` · `ReceiveMessage` · `SendMessage` · `SendMessageBatch` ·
`SetQueueAttributes` · `StartMessageMoveTask` · `TagQueue` · `UntagQueue` · `AddPermission` ·
`RemovePermission`

**Covers:** standard and FIFO queues, delays, visibility timeouts, long polling, message and system
attributes, dead-letter queues, message move tasks, batches, retention, tags, permissions.

**Not emulated:** nothing of the API; the queue policy is not evaluated (see "Stored but not
enforced" below).

**Permissions.** `AddPermission` and `RemovePermission` edit the `Policy` attribute, one statement
per label (`Sid`), as SQS does: `AddPermission` adds an `Allow` statement for each account
(`arn:aws:iam::<account>:root`) and action (`SQS:<action>`), on the queue's ARN; a label that exists
is `InvalidParameterValue`, as is a missing one on removal. A policy set with `SetQueueAttributes`
or `CreateQueue` is kept as written and statements are added to it; removing the last statement
removes the attribute. Both work in the JSON and the query protocol.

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
| `Get`/`Put`/`DeleteBucketCors` | `GetObjectAttributes` | |
| `Get`/`Put`/`DeleteBucketPolicy`, `GetBucketPolicyStatus` | `Get`/`PutObjectAcl` | |
| `Get`/`PutBucketAcl` | `Get`/`PutObjectRetention` | |
| `Get`/`Put`/`DeleteBucketEncryption` | `Get`/`PutObjectLegalHold` | |
| `Get`/`Put`/`DeletePublicAccessBlock` | `RestoreObject` | |
| `Get`/`Put`/`DeleteBucketOwnershipControls` | | |
| `Get`/`Put`/`DeleteBucketWebsite` | | |
| `Get`/`PutBucketLogging` | | |
| `Get`/`PutBucketRequestPayment` | | |
| `Get`/`PutBucketAccelerateConfiguration` | | |
| `Get`/`Put`/`DeleteBucketReplication` | | |
| `Get`/`PutObjectLockConfiguration` | | |
| `Get`/`Put`/`Delete`/`List` of `BucketAnalytics`, `BucketMetrics`, `BucketInventory` and `BucketIntelligentTiering` configurations | | |

**Covers:** versioning and delete markers, range and conditional requests, every checksum
algorithm (CRC32, CRC32C, CRC64NVME, SHA-1, SHA-256) with full-object and composite multipart
checksums, `aws-chunked` bodies with trailers, presigned URLs and their expiry, lifecycle expiry,
bucket and object tagging, event notifications to queues, CORS, object lock, and the bucket
configuration listed above.

**Not emulated:** `SelectObjectContent`, `GetObjectTorrent` and `RenameObject` (each answers
`NotImplemented` with its name); the website endpoint (the website configuration is only stored);
actual replication.

### CORS

CORS is enforced. A preflight `OPTIONS` request (it carries `Origin` and
`Access-Control-Request-Method`, and needs no signature) is answered from the bucket's rules: the
first rule whose `AllowedOrigins` (one `*` wildcard each), `AllowedMethods` and, when the request
lists them, `AllowedHeaders` (case-insensitive, `*` wildcard) all match answers `200` with
`Access-Control-Allow-Origin` (`*` when the rule allows every origin, else the request's origin),
`-Allow-Methods`, `-Allow-Headers`, `-Expose-Headers`, `-Max-Age` and `Vary`. No matching rule, or
no CORS configuration, is `403 AccessForbidden`. Any other request that carries an `Origin`, errors
included, gets the headers of the first rule matching its origin and method. This is what makes
browser uploads through presigned URLs work. A bucket in the manifest declares rules with `cors:`.
A difference: `Access-Control-Allow-Methods` lists the rule's methods on every answer.

### Object lock

A bucket has object lock when it is created with `x-amz-bucket-object-lock-enabled: true`
(`ObjectLockEnabledForBucket`), which also enables versioning, or when `PutObjectLockConfiguration`
is called on a versioned bucket; versioning cannot be suspended afterwards. A default retention
(`Days` or `Years`) is given to each new version. A version has a retention (`GOVERNANCE` or
`COMPLIANCE`, until a date) and a legal hold (`ON`/`OFF`), set with the `x-amz-object-lock-*`
headers of `PutObject`, `CopyObject` and `CreateMultipartUpload` or with `PutObjectRetention` and
`PutObjectLegalHold`, and returned by `HeadObject` and `GetObject`.

**Enforced:** `DeleteObject` and `DeleteObjects` of a version (with `versionId`) answer `AccessDenied`
while the version has a legal hold or is under retention. `GOVERNANCE` gives way to
`x-amz-bypass-governance-retention: true`; `COMPLIANCE` never does. A delete without a version id
only adds a delete marker, as in S3. A retention under `COMPLIANCE` can only be extended; a
`GOVERNANCE` one can be shortened or removed with the bypass header. Dates are compared with the
emulator's clock. **Not enforced:** lifecycle expiry (`ExpireLifecycle`) does not look at locks, and
overwriting a key never touches older versions.

### Stored but not enforced

These are accepted, validated for their shape, stored, returned as put, and cleared by a reset;
they change nothing in how a request is handled (every request is allowed):

- bucket policy (`PutBucketPolicy` must be a JSON object with a `Statement`, else `MalformedPolicy`;
  `GetBucketPolicyStatus` reads `IsPublic` from an `Allow` statement for `*` without a `Condition`);
- ACLs of buckets and objects: a body, a canned `x-amz-acl` or `x-amz-grant-*` headers, on
  `PutBucketAcl`, `PutObjectAcl`, `PutObject`, `CopyObject`, `CreateMultipartUpload` and
  `CreateBucket`; the default answer is the owner with `FULL_CONTROL`;
- public access block, ownership controls (`x-amz-object-ownership` on `CreateBucket` sets them),
  website, logging, request payment, accelerate, replication (needs versioning; nothing is
  replicated), and analytics, metrics, inventory and intelligent-tiering configurations (all in one
  page; no pagination);
- server-side encryption: `GetBucketEncryption` answers SSE-S3 (`AES256`) until another
  configuration is put, as AWS does since 2023, so `ServerSideEncryptionConfigurationNotFoundError`
  is never answered. Each object reports `x-amz-server-side-encryption` (and the KMS key id and
  bucket-key headers) from its request, else from the bucket's default; nothing is encrypted;
- queue policies of SQS (see SQS).

Unset configurations answer with AWS's codes: `NoSuchBucketPolicy`, `NoSuchCORSConfiguration`,
`NoSuchPublicAccessBlockConfiguration`, `OwnershipControlsNotFoundError`, `NoSuchWebsiteConfiguration`,
`ObjectLockConfigurationNotFoundError`, `ReplicationConfigurationNotFoundError`, `NoSuchConfiguration`
(analytics and the like) and `NoSuchObjectLockConfiguration` (retention and legal hold of an object).
Documents are returned as sent, minus the XML declaration.

### Smaller differences

- `GetObjectAttributes` lists the parts of a multipart object with their numbers and sizes only: the
  checksums of the individual parts are not kept once the upload is completed.
- `RestoreObject` answers `202` for an existing object and does nothing: objects are always
  available and are always `STANDARD`.
- `PutBucketCors`, `PutBucketPolicy` and the other configuration calls do not require `Content-MD5`
  or a checksum header.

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
