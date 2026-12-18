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
`ListSecrets` filters (`name`, `description`, `tag-key`, `tag-value`, `all`, a leading `!` to exclude),
sort order and paging; `BatchGetSecretValue` by id list or by filters; scheduled deletion
(`RecoveryWindowInDays` 7 to 30, default 30, `ForceDeleteWithoutRecovery`) and `RestoreSecret`; tags;
resource policies, which are stored and returned but never enforced. Errors are typed:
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
ARN, answering a `Selector`; `GetParametersByPath` with `Recursive`, `ParameterFilters` (`Type`,
`KeyId`, `Label`, `Tier`, `DataType`) and paging (10 per page); `DescribeParameters` with
`ParameterFilters` (`Name` with `Equals`, `BeginsWith` or `Contains`, `Type`, `KeyId`, `Path` with
`OneLevel` or `Recursive`, `Label`, `Tier`, `DataType`, `tag:<key>`), the older `Filters`, and paging;
`GetParameterHistory`; tags on parameters (`ResourceType` `Parameter`, the name as `ResourceId`);
tiers (`Standard`, `Advanced`, `Intelligent-Tiering`, which picks `Advanced` for a value over 4096
characters), `AllowedPattern`, `DataType` `text` and `aws:ec2:image`. Errors are typed:
`ParameterNotFound`, `ParameterAlreadyExists`, `ParameterVersionNotFound`,
`ParameterVersionLabelLimitExceeded`, `ParameterMaxVersionLimitExceeded`, `ParameterPatternMismatchException`,
`InvalidAllowedPatternException`, `HierarchyLevelLimitExceededException`, `UnsupportedParameterType`,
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
  `Policies` keeps the earlier version's. Changing the type of a parameter is a `ValidationException`.
- `AllowedPattern` is a Go (RE2) regular expression that has to match the whole value; AWS uses Java
  regular expressions, so a pattern with lookahead or a backreference is an
  `InvalidAllowedPatternException` here.
- `LabelParameterVersion` applies the labels that are valid and lists the others in `InvalidLabels`.
- `DescribeParameters` with a `Path` filter and no option lists one level, as `OneLevel` does.
- A deleted parameter loses its versions, labels and tags; creating it again starts at version 1.
- The limit of 10,000 standard parameters is enforced; the limits on API throughput are not.
