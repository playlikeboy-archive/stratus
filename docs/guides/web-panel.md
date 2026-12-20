# Web panel

Open [http://localhost:4566/_stratus/ui](http://localhost:4566/_stratus/ui).

![The overview of the web panel: cards grouped by service, with a button per service to show or hide it and a filter by name](../assets/panel-overview-light.png#only-light)
![The overview of the web panel: cards grouped by service, with a button per service to show or hide it and a filter by name](../assets/panel-overview-dark.png#only-dark)

The overview groups a card per resource by service: queues, topics, event buses, schedule groups,
streams, tables, buckets, functions, state machines, secrets, parameter paths and IAM identities,
each with its counts, refreshed every 2 seconds. A button per service shows or hides its section
(the choice is kept in the browser; Alt-click shows that service alone), and a field filters the
cards by name. Resources of each kind can be created from it. **Reset** returns to the manifest's
state, **Expire TTL** deletes expired DynamoDB items.

## Accounts

The panel shows one [account](accounts.md) at a time: the default account at first. Once the
emulator holds more than one, the header lists them, and a click on an account switches the
panel to it. The choice is kept in a cookie. Everything on the panel, and everything it creates
or changes, is of the account shown; **Reset** and **Expire TTL** act on every account. With one
account the header shows its id, as it always did.

## A resource's page

A resource's name opens its page. It shows the resource's settings, a search suited to the service,
its operations and its data, refreshed every 3 seconds (but not while you edit).

| Resource | Settings | Search | Change |
|---|---|---|---|
| Queue | attributes, dead-letter queue and its sources | text in bodies and attributes | send; edit (a new message replaces the old: SQS cannot change one); delete; purge; redrive a DLQ to its source |
| Topic (SNS) | attributes, access and delivery policies, tags | subscription protocol or endpoint | publish (subject, body, attributes, FIFO group); subscribe a queue, an HTTP(S) endpoint or a Lambda function, with raw delivery and a filter policy; unsubscribe |
| Event bus (EventBridge) | ARN, policy, rules with their pattern or schedule, state and targets | rule name, state | put a test event and see which rules matched; create a rule; enable or disable it; add and remove targets; fire a scheduled rule now (default bus) |
| Schedule group (Scheduler) | ARN, state, schedules with expression, time zone, target and state | schedule name, state | create a schedule with an SQS, SNS, Step Functions or Lambda target and its input; enable or disable it; delete it |
| Stream (Kinesis) | ARN, mode, retention, shards with hash ranges, record counts and lineage (parents, closed) | partition key, shard, text in the decoded data | put a record (records cannot be changed or deleted); register and deregister consumers, which the page lists |
| Table (DynamoDB) | key schema, indexes, TTL, item count and size, stream status and view type, tags | partition key value, in the table or an index; text | put, edit and delete items as DynamoDB JSON; the stream's latest records, with old and new images |
| Bucket (S3) | versioning, lifecycle rules, notifications, tags, object lock, ACL; CORS rules, policy and other stored configuration (read-only) | key prefix and text | upload a file or store text; edit a text object; delete; empty |
| Function (Lambda) | runtime, how it runs (endpoint or native), handler, timeout, environment, versions, aliases | event source mappings by state and source | invoke with a JSON payload and see the result, function error and log tail; publish a version; create or move an alias; enable, disable or delete an event source mapping, with its state and last result |
| State machine (Step Functions) | ARN, type, role, definition | execution status and name | start an execution of the latest definition, a version or an alias; stop a running one (the executions of an `EXPRESS` machine are not recorded, so none is shown); publish versions; create, move (with a weighted second version) and delete aliases |
| Secret (Secrets Manager) | description, encryption key, rotation, tags, versions and their stages | version or stage | reveal the current value or a version's, only on request; store a new value; schedule deletion; restore |
| Parameters (SSM), by top-level path | type, version, labels and history of each parameter | path prefix, name | put a parameter or a new version; delete; reveal a SecureString value, only on request |
| Role, user, group (IAM) | ARN, trust policy, attached and inline policies as indented JSON, groups or members, access keys (never their secrets), tags | policy name | attach and detach managed policies |
| Managed policy (IAM) | document of each version, what it is attached to | version or document text | store a new default version |

Every resource can also be deleted from its page. Changes go through the emulator's own AWS API,
so they are validated and have their usual effects, such as S3 notifications to queues, a
published message reaching its subscribed queues, or an event reaching a rule's targets. The default
event bus and the default schedule group cannot be deleted. IAM is shown as it is stored. The
panel is never subject to [IAM enforcement](iam-enforcement.md): it acts as the account it shows.

**Secret values stay hidden.** A secret's value and a SecureString parameter's value never appear
on the overview or in a refreshed part of a page: they are fetched only when you open their
**Reveal**, and shown there alone.

## Decoded data

A Kinesis record aggregated by the Kinesis Producer Library is split into its user records, each
with its partition key. gzip and zlib payloads are decompressed (up to 1 MiB), and JSON is
indented, so a record reads `KPL → gzip → JSON`. A search by partition key finds an aggregate by
the keys inside it. zstd is recognised but not decompressed. S3 objects, SQS bodies and execution
input and output are decoded the same way.

| A Kinesis record aggregated by the KPL | A DynamoDB item, edited in place |
|---|---|
| ![Three gzip-compressed JSON records decoded from one KPL aggregate](../assets/panel-kinesis-kpl.png) | ![The items of a table searched by partition key, one of them open for editing](../assets/panel-dynamodb-edit.png) |

## Security

The panel is part of the binary. It is server-rendered with [htmx](https://htmx.org), embedded, and
needs no network. Like the rest of the endpoint it has no login: anyone who can reach the port can
use it. Its changes accept only requests sent by the panel itself (the `HX-Request` header), so a
page on another site cannot make them in a browser that has the panel open. Downloads are sent as
attachments, so an uploaded HTML page never runs in the panel.

!!! danger
    Do not expose stratus on a network you do not trust. It is a development tool and has no
    authentication.
