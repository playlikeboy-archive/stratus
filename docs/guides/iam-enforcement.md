# Enforcing IAM policies

*Newer than 0.4.0: in the `edge` image until the next release.*

By default stratus stores IAM policies and allows every request. With `-enforce-iam` it evaluates
them: a request that its caller's policies do not allow is denied with the service's own
`AccessDenied` error, as AWS answers it. Use it to test that a role's policy is enough for the
code that runs under it, before the code meets AWS.

```sh
stratus -manifest stratus.yaml -enforce-iam        # deny what the policies do not allow
stratus -manifest stratus.yaml -enforce-iam=log    # allow everything, record what would be denied
```

| Where | Enforce | Log only |
|---|---|---|
| Command line, Docker | `-enforce-iam` | `-enforce-iam=log` |
| `stratustest` | `stratustest.WithIAMEnforcement()` | `stratustest.WithIAMLog()` |
| Testcontainers | `stratus.WithIAMEnforcement()` | `stratus.WithIAMLog()` |

Without the flag nothing is evaluated and nothing changes.

## Who a request comes from

stratus reads the access key of a request and never checks its signature. The key decides the
principal:

| Access key | Principal | Restricted by policies |
|---|---|---|
| An access key of an IAM user, made by `CreateAccessKey` | that user | yes |
| Temporary credentials from `AssumeRole`, `AssumeRoleWithWebIdentity` or `AssumeRoleWithSAML` | the role session | yes |
| Temporary credentials from `GetSessionToken` | the user who asked for them | yes, as the user |
| Temporary credentials from `GetFederationToken` | the federated user | yes |
| Any other key: `test`, a 12-digit account id, a key the manifest's `accessKeys` maps | the root user of the account | **no** |
| None (an unsigned request) | anonymous | only a resource policy can allow it |

!!! warning "A key stratus did not issue is the root user"
    Enforcement restricts only the principals that stratus knows: IAM users with an access key
    and sessions of STS. Every other access key acts as the root user of its
    [account](accounts.md), which identity-based policies do not restrict, as in AWS. So a client
    that signs with `test`/`test` is allowed everything, with or without `-enforce-iam`. To test a
    policy, sign with the access key of an IAM user or assume a role first.

    One thing the root user cannot do: assume a role whose trust policy does not name it or its
    account.

    A deleted access key, and temporary credentials from before a restart, are keys stratus no
    longer knows: they act as the root user too.

A presigned URL acts as the principal whose key signed it.

## Trying a policy

Create the user or the role through the IAM API, with root credentials, then sign with what IAM
or STS returns:

```go
srv := stratustest.Start(t, stratustest.WithManifestFile("stratus.yaml"), stratustest.WithIAMEnforcement())
cfg := aws.Config{
    Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL),
    Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""), // the root user
}

admin := iam.NewFromConfig(cfg)
admin.CreateUser(ctx, &iam.CreateUserInput{UserName: aws.String("worker")})
admin.PutUserPolicy(ctx, &iam.PutUserPolicyInput{
    UserName: aws.String("worker"), PolicyName: aws.String("queue"),
    PolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[
      {"Effect":"Allow","Action":["sqs:GetQueueUrl","sqs:SendMessage"],"Resource":"arn:aws:sqs:*:*:orders"}]}`),
})
key, _ := admin.CreateAccessKey(ctx, &iam.CreateAccessKeyInput{UserName: aws.String("worker")})

cfg.Credentials = credentials.NewStaticCredentialsProvider(
    *key.AccessKey.AccessKeyId, *key.AccessKey.SecretAccessKey, "")
queues := sqs.NewFromConfig(cfg)
_, err := queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: url})
// err: AccessDenied: User: arn:aws:iam::000000000000:user/worker is not authorized to perform:
// sqs:ReceiveMessage on resource: "arn:aws:sqs:eu-central-1:000000000000:orders" because no
// identity-based policy allows the sqs:ReceiveMessage action
```

Roles and users declared in the [manifest](../reference/manifest.md#iam) work the same way: assume
the role with `sts:AssumeRole`, or create an access key for the user.

## What is evaluated

For every request, stratus works out the IAM actions it needs and the ARNs it needs them on, after
the AWS Service Authorization Reference, and evaluates:

- **Identity-based policies:** a user's inline policies, its attached managed policies (the
  default version) and those of its groups; a role's inline and attached policies.
- **Permissions boundaries** of users and roles.
- **Session policies:** the `Policy` and `PolicyArns` of `AssumeRole*` and `GetFederationToken`.
  A federated user without a session policy has no permissions, as in AWS.
- **Resource-based policies:** S3 bucket policies, SQS queue policies, SNS topic policies, Secrets
  Manager resource policies, Lambda function policies (`AddPermission`), EventBridge bus policies
  (`PutPermission`), Kinesis stream and consumer policies, and the trust policy of a role.
- **The order AWS uses:** an explicit deny wins; inside one account an allow of the identity's
  policies or of the resource's policy is enough; across accounts both must allow. The root user
  of another account has every permission on its own side, so the resource's policy alone decides.
- **A role's trust policy** must allow `sts:AssumeRole`, even inside one account. A web identity
  or SAML caller is the federated principal: `accounts.google.com` and the like for the well-known
  providers, else `arn:aws:iam::<account>:oidc-provider/<issuer>`, and the SAML provider's ARN.
- **`iam:PassRole`**, with `iam:PassedToService`, where a request hands a role to a service:
  Lambda functions, Step Functions state machines, EventBridge targets, Scheduler schedules,
  instance profiles.

A request that needs several permissions needs all of them: `CopyObject` reads the source and
writes the destination, a `BatchWriteItem` needs every table it names. `DeleteObjects` answers for
each key, as S3 does.

No permission is needed for `sts:GetCallerIdentity` and `sts:GetSessionToken`, as in AWS.

### Condition keys

| Keys | Value |
|---|---|
| `aws:CurrentTime`, `aws:EpochTime` | the emulator's clock |
| `aws:SecureTransport` | whether the request came over `-tls-listen` |
| `aws:RequestedRegion` | the region of the request's signature, else `-region` |
| `aws:UserAgent`, `aws:Referer` | the request's headers |
| `aws:PrincipalArn`, `aws:PrincipalAccount`, `aws:PrincipalType`, `aws:username`, `aws:userid` | the caller |
| `aws:PrincipalTag/<key>` | the tags of the user or the role, and the session tags |
| `aws:ResourceTag/<key>`, `aws:ResourceAccount` | the tags and the account of the resource, where it has tags |
| `aws:RequestTag/<key>`, `aws:TagKeys` | the tags of a create or a tag request |
| `aws:MultiFactorAuthPresent` | `false` for temporary credentials, absent otherwise |
| `aws:ViaAWSService` | `false` |
| `s3:prefix`, `s3:delimiter`, `s3:max-keys` | of a listing; `s3:prefix` and `s3:delimiter` are empty when the request has none |
| `s3:x-amz-acl`, `s3:x-amz-server-side-encryption`, `s3:x-amz-storage-class`, `s3:VersionId`, `s3:object-lock-mode`, `s3:object-lock-legal-hold` | the request's headers and `versionId` |
| `sts:ExternalId`, `sts:RoleSessionName`, `sts:SourceIdentity` | of `AssumeRole*` |
| `<provider>:sub`, `<provider>:aud`, `saml:aud`, `saml:iss`, `saml:sub`, `saml:sub_type` | of a web identity token or a SAML assertion |
| `iam:PassedToService`, `iam:PolicyARN`, `iam:PermissionsBoundary` | of `iam:PassRole` and the IAM operations that attach a policy or set a boundary |
| `sns:Protocol`, `sns:Endpoint` | of `Subscribe` |
| `secretsmanager:SecretId`, `secretsmanager:VersionId`, `secretsmanager:VersionStage` | of the secret operations |
| `ssm:Overwrite`, `ssm:Recursive` | of `PutParameter` and `GetParametersByPath` |
| `events:source`, `events:detail-type` | of `PutEvents` |
| `lambda:FunctionArn` | of the event source mapping operations |

Any other key is absent: a condition on it does not match, unless its operator ends in
`IfExists` or is `Null`. That holds for the keys about the network, which stratus cannot know:
`aws:SourceIp`, `aws:SourceVpc`, `aws:SourceVpce`, `aws:VpcSourceIp`. A policy that allows only
from an address range denies everything here; a policy that denies outside one denies everything
as well.

### The answer to a denied request

| Service | Error | HTTP status |
|---|---|---|
| S3 | `AccessDenied` | 403 |
| SQS | `AccessDenied` | 400 (JSON protocol), 403 (query protocol) |
| SNS | `AuthorizationError` | 403 |
| DynamoDB, DynamoDB Streams | `AccessDeniedException` | 400 |
| Kinesis | `AccessDeniedException` | 400 |
| Secrets Manager, Systems Manager | `AccessDeniedException` | 400 |
| Step Functions | `AccessDeniedException` | 400 |
| EventBridge | `AccessDeniedException` | 400 |
| EventBridge Scheduler | `AccessDeniedException` | 403 |
| Lambda | `AccessDeniedException` | 403 |
| IAM, STS | `AccessDenied` | 403 |

The message is the one AWS writes: who, which action, on which resource, and why (`because no
identity-based policy allows the … action`, `with an explicit deny in a resource-based policy`,
`because no permissions boundary allows …`, `because no session policy allows …`).

## Finding missing permissions: the log mode

With `-enforce-iam=log` every request is evaluated and allowed. Each permission that enforcement
would have denied is written to the log once, and kept:

```text
WARN iam: would deny principal=arn:aws:iam::000000000000:user/worker action=sqs:ReceiveMessage resource=arn:aws:sqs:eu-central-1:000000000000:orders reason="ImplicitDeny: no identity-based policy allows"
```

```sh
curl -s localhost:4566/_stratus/iam/denials
```

```json
{"mode": "log", "denials": [{
  "time": "2026-01-10T09:30:00Z", "count": 3, "account": "000000000000",
  "principal": "arn:aws:iam::000000000000:user/worker",
  "action": "sqs:ReceiveMessage", "resource": "arn:aws:sqs:eu-central-1:000000000000:orders",
  "reason": "ImplicitDeny: no identity-based policy allows",
  "message": "User: arn:aws:iam::000000000000:user/worker is not authorized to perform: sqs:ReceiveMessage on resource: …",
  "enforced": false}]}
```

Run the stack once in the log mode, read the list, add the actions and resources it names to the
policy, and repeat until it is empty. `DELETE /_stratus/iam/denials` empties it, as does a reset.
The list holds one entry for each principal, action and resource, the latest 1000. With
`-enforce-iam` the same list holds what was denied, with `"enforced": true`.

In Go tests, `Server.IAMDenials()` (`stratustest`) and `Container.IAMDenials(ctx)` (Testcontainers)
return the list:

```go
srv := stratustest.Start(t, stratustest.WithManifestFile("stratus.yaml"), stratustest.WithIAMLog())
// … run the code under test with the credentials of its role …
for _, d := range srv.IAMDenials() {
    t.Errorf("%s lacks %s on %s (%s)", d.Principal, d.Action, d.Resource, d.Reason)
}
```

## What is not enforced

- **Access keys stratus did not issue**, as said above: they are the root user.
- **What the services do themselves.** Only requests to the API are checked. An S3 notification
  to a queue, a topic or a function, an SNS delivery to a queue or a function, an EventBridge
  rule's delivery to its targets, a Scheduler schedule's call, a Step Functions task, a Lambda
  event source mapping reading its queue or stream, a function's destination: none of them needs
  a queue policy, a function permission or an execution role's policy. In AWS they do. The
  manifest cannot declare queue policies, topic policies or function permissions, so enforcing
  them would break every wiring the manifest declares.
- **Execution roles.** The role of a function, a state machine, a rule's target or a schedule is
  stored and passed (`iam:PassRole` is checked), and never evaluated. Code inside a Lambda
  function that calls stratus is restricted only if it signs with credentials of an IAM user or a
  session.
- **Lambda function URLs:** `AuthType` is stored, a function URL answers everyone.
- **The control plane:** `/_stratus/*`, the [web panel](web-panel.md), the manifest and a state
  restored from `-state-dir`.
- **S3 ACLs and Block Public Access:** stored, never evaluated. An ACL allows nothing: a bucket is
  public only through its bucket policy. A missing object answers `404` whether or not the caller
  may list the bucket.
- **Signatures, expired temporary credentials and inactive access keys.** Only STS itself refuses
  expired credentials; with enforcement they keep the permissions they had.
- **AWS managed policies** other than `arn:aws:iam::aws:policy/AdministratorAccess`. stratus does
  not have their documents: any other one grants nothing. Copy what you need into a customer
  managed policy.
- **Service control policies, resource control policies, Organizations, IAM Identity Center,**
  and KMS key policies: stratus has none of them.
- **Fine-grained keys of DynamoDB** (`dynamodb:LeadingKeys`, `dynamodb:Attributes`,
  `dynamodb:Select`) and `s3:ExistingObjectTag`: absent.

Three approximations:

- `BatchGetSecretValue` is denied as a whole when one of its secrets is denied; AWS answers an
  error for that secret alone. With `Filters` it needs `secretsmanager:ListSecrets` and
  `secretsmanager:GetSecretValue` on every secret.
- A stored policy that stratus cannot parse denies: the requests of the user or the role that
  carries it, and the requests to the resource whose policy it is. The denial's reason names the
  policy. The root user of the resource's own account is let through, to replace it.
- Tags of a resource are known for the resources stratus stores tags for; `aws:ResourceTag` is
  absent on the others.
