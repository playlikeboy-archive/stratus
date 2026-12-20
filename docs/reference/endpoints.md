# Control endpoints

Next to the AWS APIs, stratus answers a few endpoints of its own on the same port.

| Endpoint | Answer |
|---|---|
| `GET /_stratus/ready` | `200` once the manifest's resources exist, in every account: `{"ready":true,"services":["sqs","kinesis","s3",…],"accounts":["000000000000"]}`, `services` naming every service it serves. `accounts` lists the [accounts](../guides/accounts.md) the emulator holds, the default one first |
| `POST /_stratus/reset` | `204`: every resource and all data dropped, in every account, and the manifest's resources created again; an account the manifest does not declare is gone |
| `POST /_stratus/expire-ttl` | `200` `{"deleted": n}`: the DynamoDB items past their TTL deleted now, in every account |
| `POST /_stratus/save` | `204`: the state saved to `-state-dir` now; does nothing without one. *Since 0.2.0* |
| `POST /_stratus/fire-schedules` | `200` `{"fired": n}`: every enabled EventBridge scheduled rule and EventBridge Scheduler schedule fired now, whether its time has come or not; `?rule=<name>` fires only that rule of the default bus, of the default account or the one `&account=<id>` names. The targets have the event when it answers |
| `GET /_stratus/iam/denials` | `200` `{"mode": "off"\|"log"\|"enforce", "denials": [...]}`: the requests [IAM enforcement](../guides/iam-enforcement.md) denied or, in the log mode, would have denied, oldest first, one entry for each principal, action and resource: `time`, `count`, `account`, `principal`, `action`, `resource`, `reason`, `message`, `enforced` |
| `DELETE /_stratus/iam/denials` | `204`: the list emptied |
| `GET /_stratus/ui` | the [web panel](../guides/web-panel.md) |
| `GET /_localstack/health` | `200` in LocalStack's shape, for health checks written for it |
| `GET /_stratus/sns/?Action=…` | the `SubscribeURL` and `UnsubscribeURL` of SNS messages: `ConfirmSubscription` and `Unsubscribe`, unsigned |
| `/_stratus/accounts/<id>/lambda/…` | the function URLs and code locations of the Lambda functions of an account other than the default one; the default account's are under `/_stratus/lambda/` |
| `GET /_stratus/sns/SimpleNotificationService-stratus.pem` | the `SigningCertURL` of SNS messages: the certificate their signatures check against |

The endpoints act on the whole emulator, every account included. The web panel shows one account
at a time: `GET /_stratus/ui/account?id=<id>` chooses it, in a cookie. None of them is subject
to IAM enforcement. With enforcement on, `/_stratus/ready` also says `"iam": "enforce"` or
`"iam": "log"`.

A failed reset or save answers `500` with `{"error": "…"}`.

```sh
curl -sf localhost:4566/_stratus/ready
curl -sf -X POST localhost:4566/_stratus/reset
curl -s  -X POST localhost:4566/_stratus/expire-ttl
curl -s  -X POST 'localhost:4566/_stratus/fire-schedules?rule=nightly'
```
