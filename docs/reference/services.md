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
account's root user, as any credentials work; an IAM user's access key answers that user. The SDKs'
`stscreds.AssumeRoleProvider`, web identity provider and the like work against it.

Validated as STS does: the role ARN and session name, `DurationSeconds` (900 s up to the role's
`MaxSessionDuration`, one hour for a role assumed with session credentials), a session policy that
is not JSON (`MalformedPolicyDocument`), `GetSessionToken` and `GetFederationToken` with session
credentials (`AccessDenied`), and `GetCallerIdentity` with expired credentials
(`ExpiredTokenException`) or with an IAM access key made inactive (`InvalidClientTokenId`).

**Not emulated:** policy enforcement of any kind, signature verification, `DecodeAuthorizationMessage`,
`AssumeRoot`, regional endpoints settings.

**Differences from AWS:**

- Any role can be assumed by anyone: the trust policy is not evaluated, and a role ARN that does
  not exist, in this account or another, is accepted. The role id in `AssumedRoleId` is the role's
  own when it exists in stratus, else one derived from the ARN.
- A web identity token must be a JWT, whose `sub`, `aud` and `iss` claims are reported; its
  signature, expiry and audience are not checked, and no OIDC provider needs to exist. A SAML
  assertion is read for its issuer, `NameID`, recipient and `RoleSessionName` attribute; its
  signature is not checked and no SAML provider needs to exist.
- Credentials are checked only by STS itself: expired credentials still work with every other
  service, as do any others.
- `PackedPolicySize` is an estimate from the length of the session policy, policy ARNs and tags.
- Temporary credentials are not kept by `-state-dir`: after a restart they answer the root user.

## IAM

Query protocol. IAM is global: its ARNs have no region (`arn:aws:iam::<account>:role/<name>`).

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

**Not emulated:** policy enforcement (the issue's `-enforce-iam`): every request to every service
is allowed whatever the policies say, and permissions boundaries are stored only. Also login
profiles and passwords, MFA, SSH keys, signing and server certificates, OIDC and SAML providers,
service-linked roles, service-specific credentials, the policy simulator, credential reports,
`GetAccountAuthorizationDetails`, Organizations SCPs and Identity Center.

**Differences from AWS:**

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
