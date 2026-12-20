# Several accounts

*Newer than 0.4.0: in the `edge` image until the next release.*

One stratus holds any number of AWS accounts side by side. Two accounts can each have a queue
called `orders`, a service in one account can send to a queue in another, and a data lake account
can own the buckets other accounts write to. Nothing has to be switched on: an account exists
from its first use.

With one account nothing changes. Every request whose credentials name no account acts in the
default account, `000000000000` unless `-account` says otherwise, with the same URLs, ARNs and
manifests as before.

## Which account a request acts in

The account comes from the access key id of the request's credentials. Signatures are never
checked, so the secret key can be anything.

1. **A key IAM or STS of this emulator issued.** An IAM user's access key acts in the user's
   account. Temporary credentials from `AssumeRole` act in the account of the role, so assuming a
   role of account B from account A gives credentials that work in B.
2. **A key of 12 digits** is the account id itself, as in LocalStack.
3. **A key the manifest maps** to an account under [`accessKeys`](../reference/manifest.md#accesskeys).
4. **Any other key**, and an unsigned request, acts in the default account.

```sh
AWS_ACCESS_KEY_ID=111111111111 AWS_SECRET_ACCESS_KEY=x \
  aws --endpoint-url http://localhost:4566 sqs create-queue --queue-name orders
# http://localhost:4566/111111111111/orders

AWS_ACCESS_KEY_ID=222222222222 AWS_SECRET_ACCESS_KEY=x \
  aws --endpoint-url http://localhost:4566 sqs create-queue --queue-name orders
# http://localhost:4566/222222222222/orders
```

`aws sts get-caller-identity` shows the account a set of credentials acts in.

## Resources per account

Every account has its own queues, topics, streams, tables, state machines, secrets, parameters,
event buses, schedules, functions and IAM users, roles and policies. Names, ARNs, queue URLs and
listings are per account.

S3 is the exception, as in AWS: **bucket names are one namespace for all accounts**. A bucket
belongs to the account that created it. `ListBuckets` shows the caller's buckets only, creating a
bucket whose name another account has answers `BucketAlreadyExists`, and every account, and an
unsigned or presigned request, reaches a bucket by its name.

## Reaching another account's resource

A queue URL or an ARN that names another account of the emulator reaches that account's
resource.

| From | To another account's |
|---|---|
| An SQS request | queue, by its queue URL, or `GetQueueUrl` with `QueueOwnerAWSAccountId` |
| An SNS request | topic, by `TopicArn`: `Publish`, and `Subscribe` by the owner of the queue |
| A Kinesis, Secrets Manager, Step Functions, EventBridge or Lambda request | stream (`StreamARN`), secret (the ARN as `SecretId`), state machine or execution, event bus (`EventBusName` as an ARN), function (the ARN as its name) |
| An SNS subscription | queue or function, by the endpoint's ARN |
| An S3 event notification | queue, topic or function, by its ARN |
| An EventBridge rule or Scheduler schedule | queue, topic, stream, state machine or function, by the target's ARN |
| A Step Functions task | queue (`sqs:sendMessage` and `aws-sdk:sqs:*`, by `QueueUrl`), topic (`sns:publish`), function (`lambda:invoke` with an ARN) |

```go
// Account A sends to account B's queue.
a.SendMessage(ctx, &sqs.SendMessageInput{
    QueueUrl:    aws.String("http://localhost:4566/222222222222/orders"),
    MessageBody: aws.String("hello"),
})
```

What stays inside one account, as it does in AWS or because stratus does not emulate it:

- An SQS dead-letter queue is in the account of its source queue. AWS requires that too.
- A Lambda event source mapping reads a queue, stream or table of the function's account, and a
  function's destinations are in its account. AWS allows other accounts here.
- A DynamoDB table and an SSM parameter are reached by name, from their own account only.
- A Step Functions task whose `Resource` is a function's ARN runs a function of the state
  machine's account. Use `lambda:invoke` for another account's function.

!!! note "No permission checks between accounts, by default"
    Any account may use any other account's resources: resource policies and role trust policies
    are stored, not evaluated. With [`-enforce-iam`](iam-enforcement.md) they are: a request to
    another account's resource needs that resource's policy to allow it. What the services do
    themselves, the last four rows of the table above, is never checked.

A queue URL or an ARN that names an account the emulator does not have is taken as the caller's
own, as it always was: a state machine definition with a placeholder account id keeps working.
An account that was never used does not exist yet, so create account B's queue before account A
sends to it.

## Declaring accounts in the manifest

The top-level sections are the default account's. [`accounts`](../reference/manifest.md#accounts)
holds the same sections for every other account:

```yaml
sqs:
  queues: [{name: orders}]          # the default account

accounts:
  "111111111111":
    sqs:
      queues: [{name: orders}]
  "222222222222":
    s3:
      buckets: [{name: lake}]

accessKeys:
  AKIATEAMBLUE: "222222222222"      # this key acts in 222222222222
```

stratus reports ready once the resources of every account exist. `GET /_stratus/ready` lists the
accounts.

## Reset, state and the panel

- **Reset** returns every account to the manifest's resources. An account the manifest does not
  declare is gone, with everything in it.
- **`-state-dir`** keeps every account. See [how state is kept](../explanation/state.md#accounts).
- **The [web panel](web-panel.md)** shows one account at a time, with a switcher in its header
  once there are several.

## In Go tests

```go
srv := stratustest.Start(t)
cfg := aws.Config{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL)}

a := sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.Credentials = stratustest.Credentials("111111111111") })
b := sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.Credentials = stratustest.Credentials("222222222222") })
```

`stratustest.Credentials(account)` returns credentials whose access key is the account id.
`Server.Accounts()` lists the accounts the emulator holds. With Testcontainers, give each client
static credentials with the account id as the access key; `Container.Accounts(ctx)` lists them.
