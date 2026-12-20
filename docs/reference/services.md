# Services and operations

Every service is served on `:4566`. A request reaches its service by its `X-Amz-Target` header
(the JSON protocols), else by the service named in its SigV4 credential scope, else S3. Signatures
are never checked.

Every request is allowed, unless stratus runs with `-enforce-iam`: then IAM policies and the
resource policies named below are evaluated for every operation of every service. "Stored, not
enforced" below describes the default. [Enforcing IAM policies](../guides/iam-enforcement.md) has
the details, the error each service answers and what stays unenforced.

A request acts in the [account](../guides/accounts.md) its access key names: every service below
exists once per account, except that S3's bucket names are shared and STS serves every account.
A queue URL or an ARN of another account of the emulator reaches that account's resource.

Nothing is throttled and no call fails on its own, unless stratus runs with `-enforce-capacity`,
which makes DynamoDB and Kinesis refuse what exceeds a table's or a shard's capacity, or a fault
is injected, which makes the calls of any service fail with the error it names.
[Simulating throttling and failures](../guides/throttling-and-failures.md) has both.

An operation that is not listed answers with an error that names it, such as `NotImplemented` for
`SelectObjectContent`. Some optional request settings are accepted and have no effect:
server-side encryption and a DynamoDB table class.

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

**Not emulated:** nothing of the API. The queue policy is evaluated only with
[`-enforce-iam`](../guides/iam-enforcement.md), and only for requests: a delivery from S3, SNS or
EventBridge never needs it.

**Accounts.** A queue URL carries its account, `http://<host>:4566/<account>/<name>`. A request
with the queue URL of another account of the emulator is served by that account's queue, whoever
sends it, and `GetQueueUrl` with `QueueOwnerAWSAccountId` finds another account's queue. A
dead-letter queue must be in the account of its source queue, as in SQS.

**Permissions.** `AddPermission` and `RemovePermission` edit the `Policy` attribute, one statement
per label (`Sid`), as SQS does: `AddPermission` adds an `Allow` statement for each account
(`arn:aws:iam::<account>:root`) and action (`SQS:<action>`), on the queue's ARN; a label that exists
is `InvalidParameterValue`, as is a missing one on removal. A policy set with `SetQueueAttributes`
or `CreateQueue` is kept as written and statements are added to it; removing the last statement
removes the attribute. Both work in the JSON and the query protocol.

**Validation.** A message body with a character outside the set SQS allows (`#x9`, `#xA`, `#xD`,
`#x20`–`#xD7FF`, `#xE000`–`#xFFFD`, `#x10000`–`#x10FFFF`) is `InvalidMessageContents`; in
`SendMessageBatch` it fails that entry only. A receipt handle the queue could never have issued
(made up, or from another queue) is `ReceiptHandleIsInvalid` for `DeleteMessage`,
`ChangeMessageVisibility` and their batches; a genuine but stale handle is accepted by
`DeleteMessage` and deletes nothing, and is `MessageNotInflight` for `ChangeMessageVisibility`.
`GetQueueAttributes` with a name SQS does not define is `InvalidAttributeName`.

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
- **Limits and `DryRun`.** A record is at most 1 MiB with its partition key (the default
  `MaxRecordSizeInKiB`, which cannot be raised here); a `PutRecords` request carries up to 500
  records and 10 MiB. `CreateStream` stores its `Tags` (at most 50). `DryRun` on `PutRecord`,
  `PutRecords`, `GetShardIterator`, `GetRecords` and `SubscribeToShard` checks the request and then
  refuses it with `DryRunOperationException` without storing, reading or subscribing anything; a
  request that is wrong fails with its own error.
- **Accepted and reported back:** `UpdateStreamMode` (the shards stay as they are),
  enhanced monitoring metrics (none is published), resource policies of streams and consumers
  (stored, evaluated only with `-enforce-iam`; `GetResourcePolicy` answers `{}` when there is none), `DescribeLimits`
  (`ShardLimit` is the emulator's 100000 open shards; `OnDemandStreamCountLimit` is Kinesis's
  default of 50, not enforced).

- **Throughput limits, with `-enforce-capacity`** (newer than 0.4.0). By default nothing is
  throttled. With the flag, each shard of a stream in the `PROVISIONED` mode takes 1,000 records
  and 1 MiB a second, and gives 2 MiB a second over at most 5 `GetRecords` calls a second, and 5
  `GetShardIterator` calls a second. `PutRecord`, `GetRecords` and `GetShardIterator` beyond that
  fail with `ProvisionedThroughputExceededException`; `PutRecords` answers 200 with `ErrorCode`
  and `ErrorMessage` on the records that did not fit, and counts them in `FailedRecordCount`.
  Streams in the `ON_DEMAND` mode, `SubscribeToShard` and the reads stratus makes itself are
  never throttled. See
  [Simulating throttling and failures](../guides/throttling-and-failures.md#kinesis).

**Not emulated:** throttling of on-demand streams and of the control operations (their
`LimitExceededException` can be [injected](../guides/throttling-and-failures.md#fault-injection)),
CloudWatch metrics, KMS (encryption is a setting only), the 10-per-day limit of `UpdateShardCount`, warm throughput, maximum record size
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
`UpdateShardCount`, by hand; that run kept its leases in DynamoDB Local. stratus's DynamoDB now
takes the legacy `Expected` and `AttributeUpdates` parameters the KCL's lease table uses, and the
test suite makes the lease calls the KCL makes, but a KCL run against it has not been made by hand.

## S3

REST protocol, path-style and virtual-hosted-style (`<bucket>.localhost`, `<bucket>.s3.<domain>`).

Bucket names are one namespace for every account. A bucket belongs to the account that created
it: `ListBuckets` lists the caller's buckets, `CreateBucket` answers `BucketAlreadyExists` for a
name another account has and `BucketAlreadyOwnedByYou` for the caller's own, and any account, or
an unsigned request, reaches a bucket by name, unless `-enforce-iam` is on: then another account
needs the bucket policy to allow it, and an unsigned request is allowed only by a bucket policy
for `*`. `x-amz-expected-bucket-owner` is not checked.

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

**Covers:** versioning and delete markers, range and conditional requests (also conditional
deletes: `If-Match` on `DeleteObject` and a per-object `ETag` on `DeleteObjects`, checked against
the current version; a mismatch, or a delete marker as current version, is `412 PreconditionFailed`,
a key without versions `404 NoSuchKey`, reported per object in a `DeleteObjects` `<Error>`), every checksum
algorithm (CRC32, CRC32C, CRC64NVME, SHA-1, SHA-256, SHA-512, MD5, XXHASH64, XXHASH3, XXHASH128;
xxHash with seed 0, big-endian) with full-object (CRCs only) and composite (all but CRC64NVME)
multipart checksums; a multipart upload must name SHA-512, MD5 or an xxHash algorithm in
`CreateMultipartUpload` for `CompleteMultipartUpload` to accept a checksum of it (else
`InvalidRequest`), `aws-chunked` bodies with trailers, presigned URLs and their expiry, lifecycle expiry,
bucket and object tagging, event notifications to queues and to SNS topics, CORS, object lock, and the
bucket configuration listed above.

**Notification destinations are validated:** `PutBucketNotificationConfiguration` sends an
`s3:TestEvent` message to every SQS queue and SNS topic of the configuration and checks that every
Lambda function exists (its resource policy is not checked); if one is missing the call fails with
`400 InvalidArgument` ("Unable to validate the following destination configurations") and nothing
is stored. `x-amz-skip-destination-validation: true` skips the check and the test events.
Notifications declared in the manifest are not validated.

**Lifecycle:** `PutBucketLifecycleConfiguration` takes the whole configuration: filters by prefix,
tag (`Tag`, or `Tags` under `And`) and object size; `Expiration` (`Days`, `Date`,
`ExpiredObjectDeleteMarker`), `NoncurrentVersionExpiration` (with `NewerNoncurrentVersions`,
1–100, which needs a `Filter`), `AbortIncompleteMultipartUpload`, `Transition` and
`NoncurrentVersionTransition` (storage class one of `GLACIER`, `STANDARD_IA`, `ONEZONE_IA`,
`INTELLIGENT_TIERING`, `DEEP_ARCHIVE`, `GLACIER_IR`, else `InvalidStorageClass`; `Days` or a `Date` at
midnight UTC, never mixed with `Days` in one rule), up to 1,000 rules, and
`x-amz-transition-default-minimum-object-size`; `GetBucketLifecycleConfiguration` returns them.
`ExpireLifecycle` (nothing expires in the background) applies the expiration and abort actions with
their prefix, tag and size filters, keeping the `NewerNoncurrentVersions` newest noncurrent versions.
**Transitions are stored but never applied:** there are no storage classes to move objects to, so
every object stays `STANDARD`.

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
they change nothing in how a request is handled (every request is allowed). The bucket policy is
the exception with [`-enforce-iam`](../guides/iam-enforcement.md): it is then evaluated. ACLs and
Block Public Access never are:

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
`DescribeTimeToLive` · `GetItem` · `ListTables` · `ListTagsOfResource` · `PutItem` · `Query` · `Scan` ·
`TagResource` · `TransactGetItems` · `TransactWriteItems` · `UntagResource` · `UpdateItem` ·
`UpdateTable` · `UpdateTimeToLive`

DynamoDB Streams (`X-Amz-Target: DynamoDBStreams_20120810.*`, signed for `dynamodb`):
`DescribeStream` · `GetRecords` · `GetShardIterator` · `ListStreams`

**Covers:** the full expression language (conditions, filters, projections, updates), the legacy
parameters (see below), local and global secondary indexes
with every projection, global indexes with multi-attribute keys (see below), pagination, batches,
transactions with `ClientRequestToken` idempotency, TTL; a table's ARN in place of its name; the
key length limits (2048 bytes for a partition key value, 1024 for a sort key value, on tables and
indexes); `UpdateTable` creating and deleting
global indexes, changing the billing mode and the table's and indexes' provisioned throughput,
enabling and disabling the stream and deletion protection, which `DeleteTable` honours; tags on
`CreateTable` and through the tagging operations; streams with every view type (`KEYS_ONLY`,
`NEW_IMAGE`, `OLD_IMAGE`, `NEW_AND_OLD_IMAGES`), every shard iterator type (`TRIM_HORIZON`,
`LATEST`, `AT_SEQUENCE_NUMBER`, `AFTER_SEQUENCE_NUMBER`, `AT_TIMESTAMP`) and iterator expiry; consumed-capacity reporting
(`ReturnConsumedCapacity`); reserved-word checks in expressions.

**Not emulated:** backups and point-in-time recovery, global tables (`ReplicaUpdates` is refused),
Kinesis streaming destinations, imports and exports, resource policies.

**Provisioned throughput, with `-enforce-capacity`** (newer than 0.4.0). By default a table's
`ProvisionedThroughput` is stored and reported, and nothing is throttled. With the flag, a table
in the `PROVISIONED` mode and each of its global secondary indexes take their read and write
capacity units a second, with up to 300 seconds of unused capacity kept for bursts. Beyond that
an item operation, a `Query` or a `Scan` fails with `ProvisionedThroughputExceededException` and
its `ThrottlingReasons`; `BatchWriteItem` and `BatchGetItem` return what did not fit in
`UnprocessedItems` and `UnprocessedKeys`, and fail only when nothing did; a transaction is
cancelled with `ProvisionedThroughputExceeded` reasons. `PAY_PER_REQUEST` tables are never
throttled, and partitions are not modelled. See
[Simulating throttling and failures](../guides/throttling-and-failures.md#dynamodb).

TTL deletes expired items every `-ttl-interval`, or on `POST /_stratus/expire-ttl`. Like DynamoDB,
it ignores a TTL attribute that is not a number, and one more than five years in the past.

**Table ARNs.** Every `TableName` takes the table's ARN as well as its name, as do the keys of
`RequestItems` in `BatchGetItem` and `BatchWriteItem` and the actions of the transactions. A
response names the table as the request did: `Responses` of `BatchGetItem` is keyed by the name or
the ARN the request used, and `ConsumedCapacity.TableName` is the ARN when the request gave one.
Naming one table twice in a batch, by its name and by its ARN, is a `ValidationException`. Where
DynamoDB's documentation is silent, stratus answers so: a malformed ARN, the ARN of something that
is not a table, and the ARN of a table in another region are a `ValidationException` (the wording
is stratus's own); the ARN of a table in another account is a `ResourceNotFoundException`, as
resource policies, which alone would give access to it, are not emulated. `ListStreams` of
DynamoDB Streams takes a table name only.

**Multi-attribute keys.** A global secondary index may have up to four partition key attributes
and up to four sort key attributes (`KeySchema` lists the `HASH` elements, then the `RANGE`
ones), on `CreateTable`, on `UpdateTable` creating an index, and in the manifest. As in DynamoDB:

- An item is in the index only when it has every attribute of the key; each attribute keeps its
  own type (`S`, `N` or `B`), which writes enforce.
- A `Query` gives an equality for every partition key attribute, and conditions on the sort key
  attributes from the left without a gap; a condition other than an equality (`<`, `<=`, `>`,
  `>=`, `BETWEEN`, `begins_with`) must be the last. Anything else is a `ValidationException`.
  `KeyConditions` follows the same rules.
- Items sort by the sort key attributes in order, numbers by value. `LastEvaluatedKey` holds every
  key attribute of the index and of the table.
- `KEYS_ONLY` and `INCLUDE` projections hold every key attribute of the index and of the table.

Tables and local secondary indexes have one partition key attribute and at most one sort key
attribute. The length limits apply to each attribute of a multi-attribute key by itself, which
DynamoDB's documentation does not spell out. The wording of the key schema errors (more than four
attributes, a `HASH` element after a `RANGE` one, an attribute named twice) is stratus's own.

**Transaction idempotency.** A `ClientRequestToken` on `TransactWriteItems` is remembered for 10
minutes after the request that used it succeeded. The same request again within that time
changes nothing and succeeds; with `ReturnConsumedCapacity` it reports read capacity units, those
of a transactional read of each item, in place of the write units of the first call. The token on
a request that differs in any other parameter is an `IdempotentParameterMismatchException`. After
the 10 minutes the token is free again. A request that failed does not use its token up, and
tokens are not kept across a restart; DynamoDB's documentation leaves both open.

**Legacy parameters.** The parameters from before expressions work as in DynamoDB: `Expected`
(both the `Value`/`Exists` form and the `ComparisonOperator`/`AttributeValueList` form) on
`PutItem`, `UpdateItem` and `DeleteItem`; `AttributeUpdates` (`PUT`, `ADD`, `DELETE`) on
`UpdateItem`; `AttributesToGet` on `GetItem`, `BatchGetItem`, `Query` and `Scan`; `KeyConditions`
and `QueryFilter` on `Query`; `ScanFilter` on `Scan`; `ConditionalOperator` (`AND`, `OR`) for
`Expected` and the filters. Every comparison operator (`EQ`, `NE`, `LE`, `LT`, `GE`, `GT`,
`NOT_NULL`, `NULL`, `CONTAINS`, `NOT_CONTAINS`, `BEGINS_WITH`, `IN`, `BETWEEN`) is checked for its
number and types of arguments. stratus translates them into the expressions they stand for, so
indexes, stream records, consumed capacity, `ReturnValues` and
`ReturnValuesOnConditionCheckFailure` behave as with expressions, and a request that has both
legacy and expression parameters is a `ValidationException`. Known differences:

- `NE` and `NOT_CONTAINS` are evaluated as `<>` and `NOT contains()`, so both hold when the
  attribute is missing.
- `TransactWriteItems` and `TransactGetItems` take no legacy parameters, as in DynamoDB; legacy
  parameters an operation does not have are ignored.
- The wording of some validation errors of the legacy parameters (invalid `Expected` combinations,
  `ConditionalOperator` without conditions, `AttributesToGet` with another `Select`) may differ
  from DynamoDB's.

**`UpdateTable`** differs from DynamoDB in a few ways:

- Every change is complete when the call answers: the table stays `ACTIVE`, never `UPDATING`, and a
  new global index is `ACTIVE` at once, backfilled from the items already there, never `CREATING`.
  So `ResourceInUseException` for a table that is still updating never happens.
- An item already in the table whose attribute has another type than the new index's key, is an
  empty string or binary, or is longer than a key may be, stays out of the index, as DynamoDB's backfill leaves it; DynamoDB also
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

`CreateActivity` · `CreateStateMachine` · `CreateStateMachineAlias` · `DeleteActivity` ·
`DeleteStateMachine` · `DeleteStateMachineAlias` · `DeleteStateMachineVersion` ·
`DescribeActivity` · `DescribeExecution` · `DescribeStateMachine` · `DescribeStateMachineAlias` ·
`GetActivityTask` · `GetExecutionHistory` · `ListActivities` · `ListExecutions` ·
`ListStateMachineAliases` · `ListStateMachineVersions` · `ListStateMachines` ·
`ListTagsForResource` · `PublishStateMachineVersion` · `SendTaskFailure` · `SendTaskHeartbeat` ·
`SendTaskSuccess` · `StartExecution` · `StartSyncExecution` · `StopExecution` · `TagResource` ·
`UntagResource` · `UpdateStateMachine` · `UpdateStateMachineAlias` ·
`ValidateStateMachineDefinition`

**Covers:** Amazon States Language with `Pass`, `Task`, `Wait`, `Choice`, `Parallel`, `Map`,
`Succeed` and `Fail`; `InputPath`, `Parameters`, `ResultSelector`, `ResultPath`, `OutputPath`;
JsonPath paths with wildcards (`.*`, `[*]`), recursive descent (`..`), unions (`[0,1]`,
`['a','b']`), slices (`[from:to]`) and filters (`[?(@.price < 10 && @.tags contains 'x')]`)
wherever a path is not a reference path (see below);
every intrinsic function (`States.Format`, `StringToJson`, `JsonToString`, `Array`,
`ArrayPartition`, `ArrayContains`, `ArrayRange`, `ArrayGetItem`, `ArrayLength`, `ArrayUnique`,
`Base64Encode`, `Base64Decode`, `Hash`, `JsonMerge`, `MathRandom`, `MathAdd`, `StringSplit`,
`UUID`) with AWS's argument limits; JSONata (`QueryLanguage` on the machine or a state,
`Arguments`, `Output`, `Condition`, `Items`, `{% %}` anywhere a value is taken) and variables
(`Assign` with JSONPath or JSONata, `$name` in paths and expressions, `$states.input`, `.result`,
`.errorOutput`, `.context`); `Retry` and `Catch`, with `States.TaskFailed` as the wildcard for every
error but `States.Timeout`; `TimeoutSeconds` and `HeartbeatSeconds` (and their `Path` forms) on
every `Task`; task tokens (`.waitForTaskToken`, and for the heartbeats of a `.sync` task);
activities and their workers; a `Map` over a JSON array or a JSON object; tags on state machines
and activities; `EXPRESS` machines through `StartExecution` and `StartSyncExecution`; versions (`PublishStateMachineVersion`, `publish` and
`versionDescription` on `CreateStateMachine` and `UpdateStateMachine`, `revisionId` checks,
version ARNs `…:stateMachine:name:N` in `DescribeStateMachine`, `StartExecution`,
`StartSyncExecution`, `ListExecutions` and nested `startExecution` tasks) and aliases (`…:name:alias`,
routing to one or two versions by weight, a version an alias routes to cannot be deleted, 1000
versions and 100 aliases per machine); `DescribeExecution`, `ListExecutions` and the
`ExecutionStarted` event report the version and alias an execution started from. Versions and
aliases are kept with `-state-dir` and dropped by a reset. Every execution event is recorded, including
`ParallelState*`, `MapState*`, `MapIteration*`, `Activity*` and the assigned variables of
`*StateExited`; a `Task` records `TaskScheduled`, `TaskStarted`, `TaskSubmitted` or
`TaskSubmitFailed` (`.sync` and `.waitForTaskToken`), and `TaskSucceeded`, `TaskFailed` or
`TaskTimedOut`, each with the service (`resourceType`, such as `sqs`) and the action (`resource`,
such as `sendMessage.waitForTaskToken`) of its integration. `CreateStateMachine` refuses an
invalid definition with `InvalidDefinition`, and `ValidateStateMachineDefinition` reports the same
problem as its one diagnostic. Neither checks that the Lambda function a `Task` names exists: a
missing function fails the task when it runs, with `Lambda.ResourceNotFoundException`.

**Paths.** `Parameters`, `ResultSelector`, `ItemSelector`, `Assign`, `InputPath`, `OutputPath` and
the arguments of intrinsic functions take any JsonPath. A path of names and indexes gives the node
it points at, and fails with `States.Runtime` when the node is missing. A path with a wildcard,
`..`, a union of indexes, a slice or a filter gives the list of the nodes it matches, which is
empty when it matches none; several names at the end of a path (`$.a['x','y']`) give one object
with those members. A filter compares with `==`, `!=`, `<`, `<=`, `>`, `>=`, `=~` (`/regex/`,
`/regex/i`), `in`, `nin`, `subsetof`, `anyof`, `noneof`, `contains`, `size` and `empty`, combines
with `&&`, `||`, `!` and parentheses, and reads `@` (the current node) and `$` (the document).
`ResultPath`, `ItemsPath`, a Choice `Variable` and every field named `...Path` take a reference
path: names and indexes only; `ResultPath` takes names only.

**Timeouts and heartbeats.** The clocks of a task start with `TaskStarted`, and those of an
activity task with `ActivityStarted`, when a worker takes it from `GetActivityTask`: a scheduled
activity task that no worker takes waits until the execution's own timeout. A task without a
heartbeat for `HeartbeatSeconds`, or longer than `TimeoutSeconds`, fails with `States.Timeout`.
A `.sync` task reads its token from `$$.Task.Token` and keeps itself alive with
`SendTaskHeartbeat`. `HeartbeatSeconds` must be smaller than `TimeoutSeconds`.

**EXPRESS machines.** `StartExecution` of an `EXPRESS` machine is not idempotent and lets an
execution name be used again at once; the execution's ARN is
`arn:aws:states:<region>:<account>:express:<machine>:<name>:<id>`. As in Step Functions, such an
execution is not recorded: `DescribeExecution`, `GetExecutionHistory` and `StopExecution` answer
`InvalidArn` for its ARN, `ListExecutions` answers `StateMachineTypeNotSupported` for the machine,
no status change reaches EventBridge, and nothing of it is kept with `-state-dir`. Step Functions
writes the history of such executions to CloudWatch Logs, which stratus does not emulate: use a
`STANDARD` machine, or `StartSyncExecution`, to see how an execution went.

**Map over an object.** When the items of a `Map` (its input, `ItemsPath` or the JSONata `Items`)
are a JSON object, the state runs once per key-value pair, with the key in `$$.Map.Item.Key`
(`$states.context.Map.Item.Key`), the value in `$$.Map.Item.Value` and the position in
`$$.Map.Item.Index`.

**Integrations** with the services of the same emulator:

| Resource | Calls |
|---|---|
| `arn:aws:states:::sqs:sendMessage` | SQS `SendMessage` |
| `arn:aws:states:::sns:publish` | SNS `Publish`; errors are named `SNS.<Exception>` |
| `arn:aws:states:::lambda:invoke` (`.waitForTaskToken`), or a function, version or alias ARN | Lambda `Invoke` of a function of the emulator, see [Lambda](#lambda) |
| `arn:aws:states:::events:putEvents` | EventBridge `PutEvents`; a failed entry fails the task with `EventBridge.FailedEntry` |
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

**Not emulated:** `ItemReader` and `ResultWriter` (a definition with either is
refused), map runs (`DescribeMapRun`, `ListMapRuns`, `UpdateMapRun`), `RedriveExecution`,
`TestState`, `DescribeStateMachineForExecution`, `Credentials` on a Task, integrations with
services stratus does not emulate, and `aws-sdk:s3` actions not listed above.

**Differences from Step Functions:**

- A `DISTRIBUTED` `Map` runs its items like an inline one, from its input, with no map run;
  `ToleratedFailureCount` and `ToleratedFailurePercentage` also apply to inline maps.
- The members of a JSON object are visited by name, not in the order of the document: this is the
  order of the matches of a wildcard or `..` in a path, and of the iterations of a `Map` over an
  object. JsonPath functions (`.length()`, `.min()` and the like) are refused.
- Without an `ItemSelector`, an iteration of a `Map` over an object gets the pair as
  `{"Key": "<key>", "Value": <value>}`; the AWS documentation says only that the pair is passed.
- The token of a `.sync` task takes `SendTaskHeartbeat` only; `SendTaskSuccess` and
  `SendTaskFailure` answer `TaskDoesNotExist` for it. A request-response task has no token, so
  with `HeartbeatSeconds` it times out when it runs longer than that. A missed heartbeat is
  `States.Timeout`, never `States.HeartbeatTimeout`.
- An `EXPRESS` machine takes the `.sync` and `.waitForTaskToken` patterns, activities and a
  distributed `Map`, which Step Functions refuses for Express workflows.
- A `Task` whose `Resource` is a Lambda function's ARN records `Task*` events with the ARN as
  `resource`, not the `LambdaFunction*` events of Step Functions.
- State names must be unique across the whole definition, branches and item processors included.
- A `Parallel` branch or `Map` item processor takes the query language of its state unless it
  names its own.
- A restored execution that was inside a `Parallel` or `Map` state runs that state again from its
  start; one waiting on a `startExecution.sync` task starts a new child execution.
- The AWS SDKs send `StartSyncExecution` to the host `sync-<endpoint>`, so turn the host prefix off when the
  endpoint is an IP address or `localhost` (in Go, `smithyhttp.DisableEndpointHostPrefix` set in
  an `Initialize` middleware).
- `GetActivityTask` waits up to 60 seconds of real time, whatever the fake clock says.
- `States.Hash` hashes a non-string value as its JSON text; the size limits of variables and of
  an `Assign` are not enforced.
- `aws-sdk:` results have no `SdkHttpMetadata` or `SdkResponseMetadata`; an unknown action fails
  when the task runs, not when the machine is created.
- A task on an activity that does not exist fails with `States.ActivityDoesNotExist`.
- A state machine gets a new `revisionId` only when an update changes its definition or role; a
  machine never updated has none (`PublishStateMachineVersion` takes `INITIAL` for it). Logging,
  tracing and encryption settings are not stored, so they are not part of a revision.
- `UpdateStateMachine` with a version or alias ARN, `DescribeStateMachine` with an alias ARN, and
  `PublishStateMachineVersion` or `ListStateMachineVersions` with a qualified ARN fail with
  `InvalidArn`. `ListStateMachineVersions` of a missing machine fails with
  `StateMachineDoesNotExist`; `DeleteStateMachineAlias` of a missing alias with `ResourceNotFound`.
- `DescribeExecution`'s `stateMachineArn` is the unqualified ARN for every execution, and the
  context object's `$$.StateMachine.Id` too; the version and alias are in
  `stateMachineVersionArn` and `stateMachineAliasArn`.
- An alias change applies to the very next `StartExecution`, not within a few seconds.

## Secrets Manager

JSON protocol (`X-Amz-Target: secretsmanager.*`).

`BatchGetSecretValue` · `CancelRotateSecret` · `CreateSecret` · `DeleteResourcePolicy` ·
`DeleteSecret` · `DescribeSecret` · `GetRandomPassword` · `GetResourcePolicy` · `GetSecretValue` ·
`ListSecretVersionIds` · `ListSecrets` · `PutResourcePolicy` · `PutSecretValue` ·
`RestoreSecret` · `RotateSecret` · `TagResource` · `UntagResource` · `UpdateSecret` ·
`UpdateSecretVersionStage` · `ValidateResourcePolicy`

**Covers:** secrets with a `SecretString` or a `SecretBinary`; ARNs that end in a random six-character
suffix, so a secret is found by name, full ARN or ARN without the suffix; versions with staging
labels (`AWSCURRENT` moves to a new version and the one it replaces becomes `AWSPREVIOUS`; a version
put with its own label does not take `AWSCURRENT`); `GetSecretValue` by `VersionId` and `VersionStage`;
`ClientRequestToken` idempotency on `CreateSecret`, `PutSecretValue` and `UpdateSecret`;
`ListSecrets` filters (`name`, `description`, `tag-key`, `tag-value`, `all`, a leading `!` to exclude;
`description` and `all` ignore case, the others do not), `SortBy` (`created-date`, the default,
`last-accessed-date`, `last-changed-date`, `name`; ties are broken by name), `SortOrder` and paging
(a `NextToken` is refused with another `SortBy` or `SortOrder`); `BatchGetSecretValue` by id list or
by filters; scheduled deletion (`RecoveryWindowInDays` 7 to 30, default 30, `ForceDeleteWithoutRecovery`,
which also succeeds for a secret that does not exist or is already deleted) and `RestoreSecret`; tags;
resource policies, which are stored and returned, and evaluated only with `-enforce-iam`. Errors are typed:
`ResourceNotFoundException`, `ResourceExistsException`, `InvalidRequestException`,
`InvalidParameterException`, `InvalidNextTokenException`, `MalformedPolicyDocumentException`, and
`ValidationException` for a value outside its documented range.

**Not emulated:** rotation: `RotateSecret` stores the Lambda ARN and the rotation rules (and sets
`RotationEnabled` and `NextRotationDate` for `AutomaticallyAfterDays`), `CancelRotateSecret` turns
`RotationEnabled` off, and nothing is ever rotated: no Lambda is invoked, no version is made, and
`RotateSecret` answers without a `VersionId`. Replication (`AddReplicaRegions`,
`ReplicateSecretToRegions`, `RemoveRegionsFromReplication`, `StopReplicationToReplica`) answers an
error that names the operation, as does every other operation not listed. Values are not encrypted;
`KmsKeyId` is stored and returned.

**Differences from AWS:**

- A secret marked for deletion is removed when its recovery window ends by the emulator's clock, the
  next time any operation runs; there is no background job.
- `DeleteSecret` on a secret already marked for deletion answers with its deletion date and changes
  nothing (unless `ForceDeleteWithoutRecovery`, which deletes it at once).
- `LastAccessedDate` is the day (midnight UTC) of the last read, as in AWS.
- A version that loses its last staging label stays, as a deprecated version, for
  `ListSecretVersionIds` with `IncludeDeprecated`, until the secret has more than 100 versions.
- `SortOrder` defaults to `asc`; the AWS reference does not name a default.
- A forced `DeleteSecret` of a missing secret answers its name with an ARN of a new random suffix (or
  the ARN it was given) and the current time as `DeletionDate`; AWS documents only that it does not
  answer `ResourceNotFoundException`.
- The `all` filter of `ListSecrets` matches each word of the filter against the start of a word of the
  name, description, tag keys and tag values, ignoring case.
- `ValidateResourcePolicy` accepts any policy that is a JSON object; it reports no findings.

## SSM Parameter Store

JSON protocol (`X-Amz-Target: AmazonSSM.*`). Only the Parameter Store is emulated.

`AddTagsToResource` · `DeleteParameter` · `DeleteParameters` · `DescribeParameters` ·
`GetParameter` · `GetParameterHistory` · `GetParameters` · `GetParametersByPath` ·
`LabelParameterVersion` · `ListTagsForResource` · `PutParameter` · `RemoveTagsFromResource` ·
`UnlabelParameterVersion`

**Covers:** `String`, `StringList` and `SecureString` parameters; flat and hierarchical names
(up to 15 levels, none starting with `aws` or `ssm`); `Overwrite`; versions (each overwrite is a new
one, at most 100 are kept, and the oldest goes unless it carries a label); labels (up to 10 per
version, moved between versions when reused); `GetParameter` by name, `name:version`, `name:label` or
ARN, answering a `Selector`; `GetParametersByPath` with `Recursive`, `ParameterFilters` (`Type` and
`KeyId` with `Equals` or `BeginsWith`, `Label` with `Equals`; the other keys are an `InvalidFilterKey`)
and paging (10 per page); `DescribeParameters` with `ParameterFilters` (`Name` with `Equals`,
`BeginsWith` or `Contains`, `Path` with `OneLevel` or `Recursive`, and `Type`, `KeyId`, `Tier`,
`DataType` and `tag:<key>` with `Equals` or `BeginsWith`; `Label` is an `InvalidFilterKey`), the older
`Filters`, and paging;
`GetParameterHistory`; tags on parameters (`ResourceType` `Parameter`, the name as `ResourceId`);
tiers (`Standard`, `Advanced`, `Intelligent-Tiering`, which picks `Advanced` for a value over 4096
characters), `AllowedPattern`, and every documented `DataType`: `text`, `aws:ec2:image`,
`aws:ssm:integration`, `aws:region`, `aws:account:id`, `boolean`, `integer`, `float`, `binary`,
`hostname`, `email`, `ipv4-address`, `ipv6-address`, `url`, `json` and `jsonc`, each checked against
its value rules (every item of a `StringList`) and the parameter types it allows, with `url`, `json`
and `jsonc` needing the advanced tier (`Intelligent-Tiering` picks it); the data type can change
except to or from `aws:ec2:image` and `aws:ssm:integration`. Errors are typed:
`ParameterNotFound`, `ParameterAlreadyExists`, `ParameterVersionNotFound`,
`ParameterVersionLabelLimitExceeded`, `ParameterMaxVersionLimitExceeded`, `ParameterPatternMismatchException`,
`InvalidAllowedPatternException`, `HierarchyLevelLimitExceededException`, `HierarchyTypeMismatchException`,
`UnsupportedParameterType`,
`InvalidFilterKey`, `InvalidFilterOption`, `InvalidFilterValue`, `InvalidNextToken`,
`InvalidResourceId`, `InvalidResourceType`, `TooManyTagsError`, and `ValidationException`.

**Not emulated:** every other Systems Manager operation (documents, commands, automation,
maintenance windows, inventory and the rest) answers `UnsupportedOperation` with a message that
names it. `GetParameter` does not resolve the public `/aws/service/...` parameters. Parameter
policies are stored and returned by `DescribeParameters` but never run, so nothing expires.

**Differences from AWS:**

- A `SecureString` is kept as plain text. Read without `WithDecryption`, its value is answered as
  `kms:<KeyId>:<value>`, which is not the plain value, so code that forgets to decrypt fails as it
  does against AWS (AWS answers ciphertext). `KeyId` defaults to `alias/aws/ssm`.
- `PutParameter` without `Type` on a new parameter creates a `String`.
- An overwrite that leaves out `Description`, `AllowedPattern`, `DataType`, `KeyId`, `Tier` or
  `Policies` keeps the earlier version's. Changing the type of a parameter is a
  `HierarchyTypeMismatchException`.
- A value that does not suit its `DataType` is a `ValidationException` (the user guide does not name
  the error), except `aws:ec2:image`, whose AMI ID format is checked at once and answers
  `ParameterPatternMismatchException`; AWS checks that data type asynchronously, also checks that the
  AMI exists, and reports a failure through EventBridge. `aws:ssm:integration` takes any JSON object,
  as AWS does not document the definition's form; `aws:region` takes the Regions of the `aws`
  partition.
- `AllowedPattern` is a Go (RE2) regular expression that has to match the whole value; AWS uses Java
  regular expressions, so a pattern with lookahead or a backreference is an
  `InvalidAllowedPatternException` here.
- `LabelParameterVersion` applies the labels that are valid and lists the others in `InvalidLabels`.
- `DescribeParameters` with a `Path` filter and no option lists one level, as `OneLevel` does.
- A deleted parameter loses its versions, labels and tags; creating it again starts at version 1.
- The limit of 10,000 standard parameters is enforced; the limits on API throughput are not.

## STS

Query protocol. `AssumeRoleWithWebIdentity` and `AssumeRoleWithSAML` are sent unsigned and are
recognised by their `Action`.

`AssumeRole` · `AssumeRoleWithSAML` · `AssumeRoleWithWebIdentity` · `GetAccessKeyInfo` ·
`GetCallerIdentity` · `GetFederationToken` · `GetSessionToken`

**Covers:** temporary credentials (an `ASIA…` access key, a secret, a session token and an
expiration) that stratus remembers, so that `GetCallerIdentity` signed with them answers the
assumed role (`arn:aws:sts::<account>:assumed-role/<role>/<session>`), the federated user, or the
user a session token was issued to. The access key is read from the SigV4 credential scope, or
from `X-Amz-Credential` for a presigned request. A key that stratus did not issue answers the
root user of its account (the key itself when it is 12 digits, else the default account), as any
credentials work; an IAM user's access key answers that user, in the user's account. A role is
assumed in the account its ARN names, and the credentials act there. `GetAccessKeyInfo` answers
the account a key acts in. The SDKs'
`stscreds.AssumeRoleProvider`, web identity provider and the like work against it.

Validated as STS does: the role ARN and session name, `DurationSeconds` (900 s up to the role's
`MaxSessionDuration`, one hour for a role assumed with session credentials), a session policy that
is not JSON (`MalformedPolicyDocument`), `GetSessionToken` and `GetFederationToken` with session
credentials (`AccessDenied`), and `GetCallerIdentity` with expired credentials
(`ExpiredTokenException`) or with an IAM access key made inactive (`InvalidClientTokenId`).

**Not emulated:** trust policy enforcement by default (see below), signature verification, `DecodeAuthorizationMessage`,
`AssumeRoot`, regional endpoints settings.

**Differences from STS:**

- Any role can be assumed by anyone: the trust policy is not evaluated, and a role ARN that does
  not exist, in this account or another, is accepted. With
  [`-enforce-iam`](../guides/iam-enforcement.md) the trust policy must allow the caller, the root
  user included, so a role that does not exist cannot be assumed. The role id in `AssumedRoleId` is the role's
  own when it exists in stratus, else one derived from the ARN.
- A web identity token must be a JWT, whose `sub`, `aud` and `iss` claims are reported; its
  signature, expiry and audience are not checked, and no OIDC provider needs to exist. A SAML
  assertion is read for its issuer, `NameID`, recipient and `RoleSessionName` attribute; its
  signature is not checked and no SAML provider needs to exist.
- Credentials are checked only by STS itself: expired credentials still work with every other
  service, as do any others. With `-enforce-iam` they keep the permissions they had.
- `PackedPolicySize` is an estimate from the length of the session policy, policy ARNs and tags.
- Temporary credentials are not kept by `-state-dir`: after a restart they answer the root user
  of the default account.

## IAM

Query protocol. IAM is global: its ARNs have no region (`arn:aws:iam::<account>:role/<name>`).
Each account has its own users, groups, roles and policies.

| Users and keys | Groups | Roles | Policies | Instance profiles |
|---|---|---|---|---|
| `CreateUser` | `CreateGroup` | `CreateRole` | `CreatePolicy` | `CreateInstanceProfile` |
| `GetUser` | `GetGroup` | `GetRole` | `GetPolicy` | `GetInstanceProfile` |
| `UpdateUser` | `UpdateGroup` | `UpdateRole`, `UpdateRoleDescription` | `DeletePolicy` | `DeleteInstanceProfile` |
| `DeleteUser` | `DeleteGroup` | `UpdateAssumeRolePolicy` | `ListPolicies` | `ListInstanceProfiles` |
| `ListUsers` | `ListGroups` | `DeleteRole` | `CreatePolicyVersion` | `AddRoleToInstanceProfile` |
| `Tag`/`Untag`/`ListUserTags` | `AddUserToGroup` | `ListRoles` | `GetPolicyVersion` | `RemoveRoleFromInstanceProfile` |
| `Put`/`DeleteUserPermissionsBoundary` | `RemoveUserFromGroup` | `Tag`/`Untag`/`ListRoleTags` | `ListPolicyVersions` | `ListInstanceProfilesForRole` |
| `CreateAccessKey` | `ListGroupsForUser` | `Put`/`DeleteRolePermissionsBoundary` | `DeletePolicyVersion` | `Tag`/`Untag`/`ListInstanceProfileTags` |
| `ListAccessKeys` | | | `SetDefaultPolicyVersion` | |
| `UpdateAccessKey` | | | `Tag`/`Untag`/`ListPolicyTags` | |
| `DeleteAccessKey` | | | `ListEntitiesForPolicy` | |
| `GetAccessKeyLastUsed` | | | | |

Inline policies, for users, groups and roles alike: `Put`/`Get`/`Delete`/`List{User,Group,Role}Policies`.
Managed policies attached: `Attach`/`Detach`/`ListAttached{User,Group,Role}Policies`. The account:
`GetAccountSummary`, `ListAccountAliases`, `CreateAccountAlias`, `DeleteAccountAlias`.

**Covers:** users, groups and membership, roles with their trust policy, customer managed policies
with up to five versions, inline policies, attachments, access keys (`AKIA…`, two per user),
instance profiles (one role each), permissions boundaries, tags, `Marker`/`MaxItems` pagination
with `IsTruncated`, and IAM's typed errors: `NoSuchEntity`, `EntityAlreadyExists`, `DeleteConflict`
(deleting a user, group, role or profile that still has keys, members, policies or roles; a
policy still attached or with other versions; the default version), `MalformedPolicyDocument`,
`LimitExceeded` and `ValidationError` for names, paths and enum values. Names are unique and found
regardless of case, as in IAM. Policy documents are returned URL-encoded, as IAM returns them.

A policy document must be JSON with a `Statement` (an object or a list) whose every statement has
an `Effect` of `Allow` or `Deny`, and, when given, a `Version` of `2012-10-17` or `2008-10-17`.
Sizes are checked without white space: 6,144 characters for a managed policy, and for all of an
entity's inline policies together 2,048 (user), 5,120 (group) and 10,240 (role).

**Policy enforcement is off by default:** every request to every service is allowed whatever the
policies say, and permissions boundaries are stored only. With
[`-enforce-iam`](../guides/iam-enforcement.md) the policies of users, groups and roles, the
permissions boundaries and the resource policies are evaluated for every request, and a request
they do not allow is denied; `-enforce-iam=log` only records what would be denied. The requests
of an access key IAM did not create are the root user's and are never restricted. Of AWS's managed
policies only `AdministratorAccess` has its document; any other grants nothing.

**Not emulated:** login
profiles and passwords, MFA, SSH keys, signing and server certificates, OIDC and SAML providers,
service-linked roles, service-specific credentials, the policy simulator, credential reports,
`GetAccountAuthorizationDetails`, Organizations SCPs and Identity Center.

**Differences from IAM:**

- AWS managed policies (`arn:aws:iam::aws:policy/…`) can be attached and read by ARN, but stratus
  does not know their documents: `GetPolicyVersion` answers `{"Version":"2012-10-17","Statement":[]}`,
  and `ListPolicies` with `Scope=AWS` lists only the ones used so far. Changing one answers
  `AccessDenied`.
- An entity may have 20 managed policies attached (AWS's default quota is 10, which can be raised
  to 20); the other quotas are AWS's defaults.
- `GetAccessKeyLastUsed` always answers `N/A`: use is not tracked, and neither is `RoleLastUsed`.
- `GetUser` and `CreateAccessKey` without a `UserName` act on the user whose access key signed the
  request; for any other key, `GetUser` answers the root user and `CreateAccessKey` is refused, as
  root access keys are not emulated.
- Lists are sorted by name (policies by ARN, versions newest first).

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
attributes and on the body (`FilterPolicyScope`) with exact values, `anything-but` (values,
`prefix`, `suffix`, `equals-ignore-case`, `wildcard`), `prefix`, `suffix`, `equals-ignore-case`,
`wildcard`, `numeric`, `exists`, `cidr` and `$or`; a subscription's
`RedrivePolicy` dead-letter queue for a message that could not be delivered; tags; the topic's
`Policy` (stored and returned; evaluated only with [`-enforce-iam`](../guides/iam-enforcement.md));
S3 event notifications to topics; the Step Functions `sns:publish` integration.

**Not emulated:** email, SMS and mobile push (`PhoneNumber`, platform applications and endpoints),
Firehose, delivery retries and delivery policies (stored and returned, not applied), delivery status
logging (the `<kind>SuccessFeedbackRoleArn`, `<kind>FailureFeedbackRoleArn` and
`<kind>SuccessFeedbackSampleRate` attributes of `HTTP`, `Firehose`, `Lambda`, `Application` and
`SQS` are checked, stored and returned, but nothing is written to CloudWatch Logs), message data
protection, archiving and replay, `AddPermission` and `RemovePermission`. The protocols are `sqs`,
`http`, `https` and `lambda` (a function of the emulator, see [Lambda](#lambda)); any other is
refused.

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
- A message, its attributes included, may be as large as the topic's `MaximumMessageSize` (1024 to
  1048576 bytes, 262144 when unset; `GetTopicAttributes` returns it only once set); a `PublishBatch`
  may be that large in total. A topic set above 262144 takes at most 100 subscriptions, of `sqs`,
  `firehose` and `lambda` only, and cannot be raised there while it has others; the queue's own
  `MaximumMessageSize` does not apply to what SNS delivers to it.
- `Subject` is UTF-8 text of less than 100 characters (counted in characters, not bytes) with no line
  breaks or control characters.
- Filter policies are checked for their syntax, the limit of 150 combinations and the wildcard
  limits (at most 3 wildcards in a pattern, no consecutive ones, a total wildcard complexity of 100:
  for each key with a wildcard, the sum of its patterns' points times their number, a pattern with
  one wildcard being 1 point, with several 3 points per wildcard, and `anything-but` 1 point or
  the points of its wildcard); the limits on the number of keys and of policies per account are not
  applied, and the nesting depth does not count towards the combinations.
- `"exists": false` matches only a message that has at least one attribute (in the
  `MessageBody` scope: a body that is a JSON object with at least one property), as SNS documents.

## EventBridge

JSON protocol (`AWSEvents.`), credential scope `events`.

`CreateEventBus` · `DeleteEventBus` · `DeleteRule` · `DescribeEventBus` · `DescribeRule` ·
`DisableRule` · `EnableRule` · `ListEventBuses` · `ListRuleNamesByTarget` · `ListRules` ·
`ListTagsForResource` · `ListTargetsByRule` · `PutEvents` · `PutPermission` · `PutRule` ·
`PutTargets` · `RemovePermission` · `RemoveTargets` · `TagResource` · `TestEventPattern` ·
`UntagResource` · `UpdateEventBus`

**Covers:** the `default` bus, which always exists, and custom buses, by name or ARN; bus policies
built by `PutPermission` or given whole (stored and returned; evaluated only with `-enforce-iam`); rules with an event
pattern, a schedule or both, `ENABLED` or `DISABLED`; event patterns with exact values (strings,
numbers, `true`, `false`, `null`, `""`), `prefix` and `suffix` (also with `equals-ignore-case`),
`anything-but` (values, a list, `prefix`, `suffix`, `equals-ignore-case`, `wildcard`), `numeric`
(numbers compared as doubles, within -2^53 to 2^53: a bound outside that range is refused, and such
a number in an event matches no numeric comparison),
`exists`, `equals-ignore-case`, `wildcard`, `cidr` and `$or`, on nested fields and arrays, an
invalid one refused with `InvalidEventPatternException`; `PutEvents` with the event envelope
EventBridge delivers (`version`, `id`, `detail-type`, `source`, `account`, `time`, `region`,
`resources`, `detail`, in that order), per-entry errors (`FailedEntryCount`, `ErrorCode`,
`ErrorMessage`) and the 10-entry limit and the 1 MB (1,048,576 bytes) limit on the entries' total
size, counted as EventBridge counts it (the UTF-8 bytes of `Source`, `DetailType`, `Detail` and each
resource, and 14 bytes for a `Time` that is given); targets of SQS queues (FIFO with
`SqsParameters.MessageGroupId`), SNS topics, Kinesis streams (`KinesisParameters.PartitionKeyPath`),
Step Functions state machines (an execution with the event as its input) and other buses of the
emulator; `Input`, `InputPath` and `InputTransformer` with EventBridge's quoting rules and the
reserved variables `<aws.events.rule-arn>`, `<aws.events.rule-name>`,
`<aws.events.event.ingestion-time>`, `<aws.events.event>` and `<aws.events.event.json>`; a target's
`DeadLetterConfig` queue, which gets the event with the `RULE_ARN`, `TARGET_ARN`, `ERROR_CODE` and
`ERROR_MESSAGE` attributes when the delivery fails; scheduled rules with `rate(...)` and the
six-field `cron(...)` (`*`, `?`, `,`, `-`, `/`, `L`, `W`, `#`, month and day names; UTC);
`TestEventPattern`; tags of buses and rules.

Other services put their events on the default bus: S3, for a bucket whose notification
configuration has an `EventBridgeConfiguration` (`Object Created` and `Object Deleted`, source
`aws.s3`), and Step Functions, for every status change of an execution of a standard state machine
(`Step Functions Execution Status Change`, source `aws.states`). Step Functions has the
`arn:aws:states:::events:putEvents` integration; an entry that fails fails the task with
`EventBridge.FailedEntry`.

**Not emulated** (each answers `UnsupportedOperation` naming it): archives and replays, API
destinations and connections, global endpoints (`PutEvents` with `EndpointId`), partner event
sources and partner buses, the schema registry and EventBridge Pipes. CloudWatch Logs, ECS, Batch
and every other target the emulator does not deliver to are accepted, stored and returned, and
never invoked.

A Lambda function of the emulator is a target too: it is invoked asynchronously with the target's
input, so the function's retries and destinations apply. A function that does not exist fails the
delivery, which sends the event to the target's dead-letter queue.

**Differences from EventBridge:**

- Delivery to the emulator's own targets happens before `PutEvents` returns, one target after
  another, so a test can receive at once. A Step Functions target starts its execution then; the
  execution runs in the background.
- A failed delivery is not retried: `RetryPolicy` is stored and returned, not applied. The event
  goes to the target's dead-letter queue at once, if it has one, with `RETRY_ATTEMPTS` `0`.
- Scheduled rules fire only when asked: every `-schedule-interval` for those whose time has come,
  or all at once on `POST /_stratus/fire-schedules` (`stratustest.Server.FireSchedules`). A
  `rate` rule first fires one period after it was created or enabled; missed times are not caught
  up, only the latest fires. The event's `time` is the scheduled time.
- An event that a rule sends to another bus keeps its `id` and `time`, and never comes back to a
  bus it went through, so buses that target each other do not pass it round for ever. `Input`,
  `InputPath` and `InputTransformer` are not applied to a bus target.
- `DeleteRule` refuses a rule that still has targets, as EventBridge does, also with `Force`;
  managed rules do not exist. Deleting a bus deletes its rules; deleting a bus or a rule that does
  not exist succeeds.
- `PutEvents` refuses a source starting with `aws.` (`NotAuthorizedForSourceException`), as
  EventBridge does; the emulator's own services put their events through the Go API. An unknown
  bus fails its entry with `ResourceNotFoundException`.
- A FIFO queue target gets the event's `id` as the deduplication id. An SNS FIFO topic target is
  not supported: its delivery fails. An `InputPath` that selects nothing fails the delivery.
- An input transformer's variable that holds an object or array and is put inside a string is
  written as compact JSON without its quotes (`"Detail is <detail>"` gives
  `"Detail is {state:RUNNING}"`), as EventBridge documents; escapes inside its strings are kept, so
  the output stays valid JSON. AWS does not document that last detail.
- An input transformer's path that selects nothing gives `null` outside quotes and an empty string
  inside them; placeholders that are neither in `InputPathsMap` nor reserved stay as written.
- In S3's events the key is not URL-encoded, the `reason` of a delete is `DeleteObject` (also for
  `DeleteObjects`) and lifecycle expiry sends no event; `Object Restore`, `Object Tags Added` and
  the other S3 event types are not sent.
- Pattern limits (the number of fields and of combinations), quotas on buses, rules and requests,
  and `ConcurrentModificationException` are not emulated.

## EventBridge Scheduler

REST-JSON protocol, credential scope `scheduler`.

`CreateSchedule` · `CreateScheduleGroup` · `DeleteSchedule` · `DeleteScheduleGroup` ·
`GetSchedule` · `GetScheduleGroup` · `ListScheduleGroups` · `ListSchedules` ·
`ListTagsForResource` · `TagResource` · `UntagResource` · `UpdateSchedule`

**Covers:** the `default` schedule group, which always exists and cannot be deleted, and custom
groups with tags; schedules with `at(...)`, `rate(...)` and the six-field `cron(...)` read in
`ScheduleExpressionTimezone` (UTC by default), `StartDate`, `EndDate`, `ENABLED` or `DISABLED`,
`ActionAfterCompletion` `NONE` or `DELETE`; listing by group, name prefix and state, in pages;
targets invoked through EventBridge's target registry: SQS queues (FIFO with
`SqsParameters.MessageGroupId`), SNS topics, Kinesis streams, Step Functions state machines, event
buses (with `EventBridgeParameters`, as an event whose detail is the input) and the universal
targets `arn:aws:scheduler:::aws-sdk:sqs:sendMessage`, `sns:publish` and `sfn:startExecution`;
the context attributes `<aws.scheduler.schedule-arn>`, `<aws.scheduler.scheduled-time>`,
`<aws.scheduler.execution-id>` and `<aws.scheduler.attempt-number>` in the input; a target's
`DeadLetterConfig` queue, which gets the input with the `ERROR_CODE`, `ERROR_MESSAGE`,
`TARGET_ARN`, `EXECUTION_ID` and `X-Amz-Scheduler-*` attributes when the invocation fails. A `rate`
schedule first fires at its `StartDate`, or at once when it has none (a `StartDate` in the past
puts its first time at the next whole period after it). Targets are checked as the API reference
documents, each failure a `ValidationException`: the `RoleArn` pattern, `RetryPolicy`
(`MaximumEventAgeInSeconds` 60 to 86400, `MaximumRetryAttempts` 0 to 185), `EventBridgeParameters`
(`DetailType` 1 to 128 characters; `Source` 1 to 256, not starting with `aws.`, or a JSONPath),
`KinesisParameters.PartitionKey` (1 to 256), an `Input` of at most 256 KB, and well-formed JSON as
the `Input` of a Lambda, Step Functions or event bus target.

**Not emulated:** any other operation answers `UnknownOperationException` naming it. Other
universal targets, and ECS, SageMaker and other templated targets the emulator does not deliver
to, are accepted, stored and returned, and never invoked.

**Differences from EventBridge Scheduler:**

- Schedules fire only when asked, like EventBridge scheduled rules: every `-schedule-interval` for
  those whose time has come, or all at once on `POST /_stratus/fire-schedules`
  (`stratustest.Server.FireSchedules`). Missed times are not caught up; an `at` schedule in the
  past never fires by itself, and once fired it fires no more, also on demand.
- `FlexibleTimeWindow` is checked and stored; the schedule fires at the scheduled time.
  `RetryPolicy` and `KmsKeyArn` are stored, not applied: a failed invocation goes to the
  dead-letter queue at once.
- Deleting a group deletes its schedules at once, not in the background, and the group has no
  `DELETING` state. Tags exist on groups only, as in EventBridge Scheduler.
- `ClientToken` is accepted and not used for idempotency; a second `CreateSchedule` with the same
  name is a `ConflictException`.
- Quotas and `ServiceQuotaExceededException` are not emulated. Nothing is throttled on its own;
  a [fault](../guides/throttling-and-failures.md#fault-injection) answers `ThrottlingException`
  (HTTP 429) where a test needs it.

## Lambda

REST-JSON protocol. See [Lambda functions](../guides/lambda.md) for how code runs.

`AddPermission` · `CreateAlias` · `CreateEventSourceMapping` · `CreateFunction` ·
`CreateFunctionUrlConfig` · `DeleteAlias` · `DeleteEventSourceMapping` · `DeleteFunction` ·
`DeleteFunctionConcurrency` · `DeleteFunctionEventInvokeConfig` · `DeleteFunctionUrlConfig` ·
`GetAccountSettings` · `GetAlias` · `GetEventSourceMapping` · `GetFunction` ·
`GetFunctionConcurrency` · `GetFunctionConfiguration` · `GetFunctionEventInvokeConfig` ·
`GetFunctionUrlConfig` · `GetPolicy` · `Invoke` · `InvokeAsync` · `ListAliases` ·
`ListEventSourceMappings` · `ListFunctionEventInvokeConfigs` · `ListFunctionUrlConfigs` ·
`ListFunctions` · `ListTags` · `ListVersionsByFunction` · `PublishVersion` ·
`PutFunctionConcurrency` · `PutFunctionEventInvokeConfig` · `RemovePermission` · `TagResource` ·
`UntagResource` · `UpdateAlias` · `UpdateEventSourceMapping` · `UpdateFunctionCode` ·
`UpdateFunctionConfiguration` · `UpdateFunctionEventInvokeConfig` · `UpdateFunctionUrlConfig`

**Covers:** functions with zip code (`ZipFile`, or `S3Bucket`/`S3Key`/`S3ObjectVersion` from the
emulator's S3) or an `ImageUri`, `CodeSha256`, `CodeSize`, `RevisionId` and its preconditions,
environment, timeout (1 to 1800 seconds), memory, handler, role, architectures; `State: Active` and
`LastUpdateStatus: Successful` at once; versions (`PublishVersion`, unchanged code and
configuration giving the latest version again) and aliases with weighted routing; qualifiers by
version, alias, `name:qualifier` and full or partial ARNs; `Invoke` with `RequestResponse`,
`Event` and `DryRun`, `LogType: Tail`, `ClientContext`, payload size limits (6 MB synchronous,
1 MB asynchronous) and
`X-Amz-Executed-Version`; asynchronous invocations retried by `MaximumRetryAttempts` (default 2)
and `MaximumEventAgeInSeconds`, with `OnSuccess`/`OnFailure` destinations to SQS, SNS and Lambda
and a dead-letter queue (`DeadLetterConfig`, SQS or SNS), in the record formats Lambda uses;
reserved concurrency (invocations beyond it are throttled with `TooManyRequestsException`); event
source mappings for SQS (standard and FIFO, batch size, batching window,
`ReportBatchItemFailures`, deletion of handled messages, failed ones left to the queue's redrive
policy), Kinesis and DynamoDB streams (`TRIM_HORIZON`, `LATEST`, `AT_TIMESTAMP` for Kinesis,
ordering per shard, children after their parents after a reshard (a merged shard after both), retry
until success,
`MaximumRetryAttempts`, `MaximumRecordAgeInSeconds`, `BisectBatchOnFunctionError`,
`ReportBatchItemFailures`, on-failure destinations to SQS and SNS), with the events Lambda sends
and `Enabled`/`Disabled`; SNS subscriptions with the `lambda` protocol; S3
`LambdaFunctionConfigurations`; the Step Functions `arn:aws:states:::lambda:invoke` integration
(also `.waitForTaskToken`) and function ARNs as a `Task` `Resource`; function URLs served under
`/_stratus/lambda/url/<function>/` with the payload format 2.0; `GetFunction`'s `Code.Location`,
a URL on the emulator that serves the zip. Permissions (`AddPermission`, `GetPolicy`), event
invoke configurations, tags, account settings and function URL settings (`AuthType`, CORS) are
stored and returned.

**Not emulated:** built-in language runtimes: a function runs only behind an endpoint or as a
native `provided.*` bootstrap, and invoking any other one fails with `InvalidRuntimeException`;
layers (accepted and returned, not added to the code); `InvokeWithResponseStream`; code signing;
provisioned concurrency; SnapStart; recursive loop detection; VPC configuration, file systems and
X-Ray (stored); event sources other than SQS, Kinesis and DynamoDB streams (Kafka, MQ, DocumentDB);
`FilterCriteria`, `ScalingConfig`, tumbling windows and `ParallelizationFactor` (stored, not
applied); Kinesis enhanced fan-out consumers as event sources; tags on event source mappings;
EventBridge and S3 destinations (stored, a record for them is logged and dropped).

**Differences from Lambda:**

- `InvalidRuntimeException` answers with status 400, not 502, so SDKs do not retry it.
- Functions are `Active` at once and mappings `Enabled` at once; there is no `Pending`, `Creating`
  or `Enabling` state.
- Asynchronous retries wait 1 and 2 seconds, not about one and two minutes, and the queue of
  asynchronous events is not kept across restarts.
- An endpoint function's error is recognised by `X-Amz-Function-Error` or by an answer that is
  exactly an error document (`errorType` and `errorMessage`, and optionally `stackTrace`,
  `requestId`, `cause`). An endpoint that cannot be reached, or that answers with a status other
  than 200, gives the function errors `Stratus.EndpointUnreachable` and `Stratus.EndpointError`.
- An endpoint function's environment, memory and handler are not passed to its endpoint: they are
  the container's.
- A native `bootstrap` without the executable bit is made executable. Native processes get dummy
  credentials whose access key is `stratus` in the default account and the account id in any other,
  so their calls act as the root user of the function's account, and their output goes to stratus's log, not to CloudWatch
  Logs.
- Deleting a function deletes its event source mappings; Lambda keeps them.
- An SQS mapping reads one batch at a time; Lambda scales to several pollers.
- A batch is sent in one event only up to the 6 MB payload limit of a synchronous invocation:
  records or messages that add up to more go to the function in several events, in order. A stream
  record that makes an event over the limit by itself (which the record sizes of the emulated
  Kinesis and DynamoDB cannot reach) is sent to the on-failure destination, if there is one, and
  skipped; the failure record's `condition` is `RetryAttemptsExhausted` with an
  `approximateInvokeCount` of 0, as Lambda does not document what it sends for this case.
- The DynamoDB on-failure record names its shard `stream`, as the emulated stream has one shard.
- Weighted alias routing picks a version at random for each invocation.
- `ClientContext` is base64 of at most 3,583 bytes, as `Invoke` documents; one that is longer or
  not base64 is an `InvalidRequestContentException`. What it holds is not checked. A native function
  gets it decoded in `Lambda-Runtime-Client-Context`, which the runtime interface clients parse as
  JSON; an endpoint function gets the base64 in `X-Amz-Client-Context`, as the Runtime Interface
  Emulator expects.
- Permissions are evaluated only with [`-enforce-iam`](../guides/iam-enforcement.md), for the
  requests to the Lambda API: an invocation by S3, SNS, EventBridge, Scheduler or Step Functions
  never needs one. Function URL authentication is not enforced.
