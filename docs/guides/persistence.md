# Keeping data across restarts

*Since 0.2.0.*

By default stratus starts from the manifest every time, which is what tests want. A local stack
that lives for days next to a database on a volume wants more. Its queues, tables, streams and
objects should survive `docker compose down` like the database's rows. Otherwise a user exists in
Postgres but not in DynamoDB, and seed scripts have to run after every restart.

## Turn it on

Give stratus a state directory on a volume:

```yaml
services:
  stratus:
    image: stratusemulator/stratus:0.4.0
    command: ["-manifest", "/manifest/manifest.yaml", "-state-dir", "/data/state"]
    volumes:
      - ./stratus:/manifest:ro
      - stratus-state:/data

volumes:
  stratus-state:
```

That is all. Unless the manifest says otherwise, every resource now keeps its data.

| | Kept |
|---|---|
| SQS | queues, messages (in-flight ones keep their receipt handle and visibility), tags, FIFO deduplication |
| Kinesis | streams, records, and the sequence numbers, so consumers' checkpoints stay valid; closed shards and their lineage, enhanced fan-out consumers (not their open subscriptions), monitoring settings and resource policies |
| S3 | buckets, every object version, multipart uploads in progress; the bytes stay on disk |
| DynamoDB | tables, items, the TTL attribute, tags, settings changed by `UpdateTable`, streams and their records |
| Step Functions | state machines and executions; a running execution resumes where it was |
| SNS | topics, their subscriptions (pending ones included), tags, FIFO deduplication and sequence numbers |
| EventBridge | buses with their policies and tags, rules with their targets, and when each scheduled rule fires next |
| EventBridge Scheduler | schedule groups with their tags, schedules, when each fires next and which `at` schedules fired |
| Secrets Manager | secrets with every version and staging label, tags, resource policies, rotation settings and scheduled deletions |
| SSM Parameter Store | parameters with every version, label and tag |
| IAM | users, groups, roles, policies with their versions, access keys and instance profiles; not the temporary credentials of STS |
| Lambda | functions with their code, versions, aliases, permissions, concurrency, event invoke configurations, URLs and tags, and event source mappings with their position; not the asynchronous invocations still queued |

stratus saves every `-state-interval` (10 s) and on exit. `docker stop` sends SIGTERM, so a
clean stop loses nothing, and a crash loses at most the last interval. `POST /_stratus/save`
saves at once, for example before a snapshot of the volume.

Every [account](accounts.md) is kept, each in a directory of its own under `accounts/` in the
state directory; the default account's files stay at its top.

## Choose what is kept

`persistence` can be set at three levels. The nearest one decides:

```yaml
persistence: true              # 1. every resource (the default once -state-dir is given)

sqs:
  persistence: false           # 2. every queue...
  queues:
    - name: orders
      persistence: true        # 3. ...but this one
    - name: scratch            #    not kept: empty after every restart

dynamodb:
  tables:
    - name: sessions
      partitionKey: {name: id}
      persistence: false       # 3. a cache that may start empty
```

- A resource created through the API, not declared in the manifest, follows its service's setting.
- Without `-state-dir`, `persistence` is ignored, so the same manifest serves tests (nothing kept)
  and the local stack (data kept).
- When the manifest stops keeping a resource, its saved data is dropped at the next start.

## Change the manifest of a running stack

At start stratus brings the saved data back, then applies the manifest over it:

| Change in the manifest | What happens |
|---|---|
| a new resource | created |
| a resource removed | stays, with its data; delete it through the API or the panel |
| queue attributes, dead-letter queue | taken from the manifest; an attribute removed from it goes back to SQS's default |
| bucket versioning, lifecycle, notifications | taken from the manifest; versioning removed from a versioned bucket suspends it, as S3 does |
| a table's TTL attribute | taken from the manifest |
| a table's `stream` | taken from the manifest; the stream stays while its view type is unchanged, else it is disabled and a new one enabled |
| a state machine's definition | a new version; running executions finish on the version they started with |
| a topic's display name and deduplication, a subscription's raw delivery and filter policy | taken from the manifest |
| a bucket's `cors` and `policy` | taken from the manifest; one put through the API is replaced, or removed when the manifest has none |
| a secret's or a parameter's value | **not** taken: one that exists keeps its value and versions |
| an IAM policy's document | a new default version |
| a role's, group's or user's policies | the manifest's inline policies are put and its managed policies attached; those added through the API stay |
| a bus's rules and targets | the manifest's rules take its pattern, schedule, state and description, and its targets are put by id; those added through the API stay |
| a function's code and settings | taken from the manifest; a mapping between the same function and source keeps its position |
| a table's keys or indexes, a stream's shard count, a state machine's type | **the start stops** with an error naming the resource |

The last row cannot be applied in place, just as in AWS. Delete that resource through the API or
the panel, or delete the state, and start again.

## Start over

| To | Do |
|---|---|
| empty every resource, keep running | `POST /_stratus/reset` (the next save writes the empty state) |
| forget one service's data | delete `sqs.json`, `dynamodb.json`… from the state directory while stratus is stopped |
| forget everything | `docker compose down -v`, or delete the state directory |

## Kinesis consumers

The Kinesis Client Library keeps its checkpoints outside the emulator, in DynamoDB, Redis or
elsewhere. With persistence, the stream's sequence numbers continue after a restart, so the
checkpoints stay valid and consumers resume where they stopped.

If the stream's data is *not* kept but the checkpoints are, which happens after `down -v` of
stratus alone or with `persistence: false` on the stream, a consumer resuming from an old checkpoint
gets `InvalidArgumentException`, as it would from Kinesis. Drop the checkpoints together with the
stream.

The manifest's `shards` is compared with the stream's open shards. A stream resharded at run time
(`SplitShard`, `MergeShards`, `UpdateShardCount`) whose open shard count then differs from the
manifest stops the next start, as any change of the shard count does; set `shards` to the new
count, or `persistence: false` on the stream.

## Step Functions

A running execution is saved with the state it is in, that state's input, and when it entered it.
After a restart it resumes there:

- a `Wait` ends when it would have, not a whole wait after the restart;
- a `Task` that was waiting for its integration, or for a task token, is called again: the
  integration sees the call twice, as it can on a retry in AWS.

More on how this works: [How state is kept](../explanation/state.md).
