# dead-letter-controller
One sentence per line, so git merges edits to different sentences.

## Purpose

`dead-letter-controller` keeps every dead letter in the system in one place, so an operator can see what was given up on and send it through again once its cause is fixed.

It is responsible for:
- consuming `consumer.dead_letter:v1` (messages a stream consumer gave up on) and `outbox.dead_letter:v1` (outbox rows a relay gave up on) and storing every entry in `continuo_dead_letter`
- serving gRPC `DeadLetterService` (`ListDeadLetters`, `GetDeadLetter`, `RedriveDeadLetters`), which the `continuo dlq` commands call
- redriving a dead letter: republishing its stored fields to the stream that failed, addressed to the consumer group that failed it, through its own outbox
- deleting dead letters whose original message has left the 30-day replay horizon
- creating every Redis stream and consumer group of the release, once per install or upgrade, with its `streams-init` command, which first signs in as every Redis login it is given (see "streams-init")
- trimming every contract Redis stream (the trim loop): each stream is cut back to the oldest entry any of its contract consumer groups still needs, entries past the retention cap that a lagging group still needs are first stored as `quarantine` dead letters, and the keys of retired streams are deleted
- exposing the open backlog, the stored, redriven and expired counts, the trim loop's counters, stream lengths, Redis memory and the lag and pending counts of every contract consumer group as Prometheus series

It does not decide whether a dead letter should be redriven, and it does not run any other component's handler: a redrive only puts the original fields back on the stream.

**Runtime**: Go component.
The image holds two binaries: the component, and `/streams-init`, which is not part of the component process (see "streams-init"). gRPC on port 50055 (`DEAD_LETTER_GRPC_PORT`), HTTP health on port 8096 (`DEAD_LETTER_HTTP_PORT`: `/health`, `/ready`, `/livez`), Prometheus on `METRICS_PORT` (default 9464).
Depends on Postgres (`continuo_dead_letter`, including an advisory lock for the trim loop) and Redis.
It uses no S3 and no Kubernetes API, and makes no outbound gRPC calls.

## Package Structure

| Layer | Package | Contents |
|---|---|---|
| Domain | `dead-letter-controller/domain/deadletter` | the `DeadLetter` aggregate (source, status, failure kind, redrive record), `CheckRedrive`, `MarkRedriven`, `TargetGroup`, the list `Filter`, the dedup-key constructors; the redrive `Contract` (`NewContract`, `RedriveRefusal`) and the `View` a reader gets (`ViewUnder`: the dead letter and why it cannot be redriven) |
| Domain repository port | `dead-letter-controller/domain/repository` | `DeadLetterRepository` |
| Application / technical ports | `dead-letter-controller/service/ports` | `Clock`, `Observer`, `StreamAdmin`, `StreamInspector`, `TrimLock`, `TrimObserver` |
| UnitOfWork interface | `dead-letter-controller/service/uow` | `UnitOfWork` — transaction lifecycle plus `DeadLetters()` and `Outbox()` |
| Use cases | `dead-letter-controller/service/handlers` | `Recorder` (store), `Query` (list and get, each dead letter viewed under the redrive contract), `Redriver`, `Expirer` |
| Use cases | `dead-letter-controller/service/trimmer` | `Trimmer` (the trim loop) |
| Use cases | `dead-letter-controller/service/streamsinit` | `Run`: creates the streams and groups of a `Plan` through `StreamAdmin` |
| Domain | `dead-letter-controller/domain/trim` | `PlanTrim`: the trim id and the groups to quarantine for, computed from a stream's group snapshot |
| Concrete implementations | `dead-letter-controller/adapters/postgres` | `DeadLetterRepository`, `UnitOfWork`, the advisory-lock `TrimLock` |
| Concrete implementations | `dead-letter-controller/adapters/redis` | the two dead-letter stream bindings, `RedrivePublisher`, `StreamInspector` (`XINFO GROUPS`, `XRANGE`, `XTRIM MINID`, `DEL`), `StreamAdmin` (`XGROUP CREATE ... MKSTREAM`, `XGROUP DESTROY`) |
| Entry points | `dead-letter-controller/cmd/streams-init` | the `streams-init` command |
| Concrete implementations | `dead-letter-controller/adapters/grpc` | the `DeadLetterService` server |
| Concrete implementations | `dead-letter-controller/adapters/metrics`, `adapters/http` | the Prometheus collectors (dead letters, trim loop, stream length and Redis memory), the health server |
| Wire shapes | `dead-letter-controller/serialization` | the redrive outbox payload |

`service/handlers` imports no `adapters/*` package, as `TestServiceHandlersDoNotImportAdapters` enforces.

## Owned Storage (Postgres: `continuo_dead_letter`)

| Table | Purpose |
|---|---|
| `dead_letters` | One row per dead letter. `dedup_key` is unique. Columns: `source` (`consumer`, `outbox` or `quarantine`), `failure_kind` (`permanent`, `transient_exhausted` or `trimmed`), `stream`, `consumer_group` (empty for an outbox dead letter), `original_message_id`, `producer`, `error`, `delivery_count`, `fields` (JSONB: the stream fields a redrive publishes), `redrivable`, `original_event_type`, `failed_outbox_id`, `original_at`, `recorded_at`, and `status` (`open` or `redriven`) with `redriven_by`, `redrive_reason` and `redriven_at`, which are all set exactly when the status is `redriven` (a check constraint). Partial index on open rows by `recorded_at`; indexes on `(stream, recorded_at)` and `original_at`. |
| `dead_letter_outbox` | The component's transactional outbox, in the shared outbox table shape. One row per redrive (`event_type` `dead_letter_redrive`), plus the dead-letter rows of the component's own relay. An `AFTER INSERT` trigger sends a `pg_notify` on the channel `dead_letter_outbox`, which wakes the relay. |

The database is provisioned and migrated by the shared Flyway job from `db/migration/dead_letter`, like the other component databases.
The pool allows 12 open and 5 idle connections (`DB_MAX_OPEN_CONNS` and `DB_MAX_IDLE_CONNS` override them).

## Inbound Interfaces

### Redis consumers

Both streams are read at their prefixed keys, `continuo:consumer.dead_letter:v1` and `continuo:outbox.dead_letter:v1`; the groups are the ones `streams-init` created.

| Stream | Group | Behaviour |
|---|---|---|
| `consumer.dead_letter:v1` | `dead-letter-controller-consumer-dead-letters` | Decodes the entry and stores a `consumer` dead letter keyed `consumer\|<stream>\|<group>\|<message id>`. It is redrivable when the entry carries the original fields. |
| `outbox.dead_letter:v1` | `dead-letter-controller-outbox-dead-letters` | Decodes the entry and stores an `outbox` dead letter keyed `outbox\|<outbox table>\|<failed outbox id>`. It is redrivable when `original_fields` is present. `producer` holds the outbox table. |

Both consumers run without dead-lettering (`pkg/redis.WithoutDeadLetters`).
Storing an entry is idempotent: a second insert of the same key keeps the first row and counts nothing.
A store failure is returned, so the entry stays pending and is stored when the database recovers; the pending entry is retried on every reclaim sweep, never written to a dead-letter stream.
An entry that cannot be decoded is stored as an unreadable dead letter (`unreadable|<stream>|<dedup message id>`, `permanent`, not redrivable, raw fields kept for inspection) and acknowledged.
Both consumers read only the prefixed key of their stream, and an entry's dedup message id is its entry ID followed by `@` and that key (`pkg/redis.DedupMessageID`).

### gRPC `DeadLetterService` (port 50055)

| Method | Behaviour |
|---|---|
| `ListDeadLetters` | Filters by `source`, `stream` and `status` (default `open`); `limit` defaults to 50 and is capped at 500; newest first. Returns `total_open`, the count of every open dead letter. Each dead letter carries `redrivable` and, when it is false, `not_redrivable_reason` (see "Not redrivable" below). `INVALID_ARGUMENT` for an unknown source or status. |
| `GetDeadLetter` | One dead letter with its `fields`, `original_event_type`, `failed_outbox_id`, `redrivable` and `not_redrivable_reason`. `NOT_FOUND` for an unknown id, `INVALID_ARGUMENT` for a malformed one. |
| `RedriveDeadLetters` | Redrives every listed dead letter, or none. The caller's identity is read from the `x-continuo-user-id` metadata and recorded as `redriven_by`. `NOT_FOUND` for an unknown id, `FAILED_PRECONDITION` for a dead letter past the replay horizon or not redrivable, with the reason, `INVALID_ARGUMENT` for no ids or a blank reason. While maintenance mode is on it answers `UNAVAILABLE` (see "Maintenance mode"). |

The component is cluster-internal and unauthenticated; it is reached only through the `continuo` CLI, whose chat-driven `dlq redrive` is gated behind human confirmation.

### Maintenance mode

`MAINTENANCE_ENABLED` is read once at startup from the shared ConfigMap; the component refuses to start unless the value is exactly `true` or `false` (see `docs/arch/04-component-ownership.md`, "Maintenance Mode Convention").
While it is `true`, `RedriveDeadLetters` answers gRPC `UNAVAILABLE` with the message `continuo is in maintenance mode: new work is not accepted until it is turned off` and the trailer `continuo-maintenance: true`, because a redrive re-admits work.
`ListDeadLetters` and `GetDeadLetter` still work, and the trim loop keeps running.

## Redrive

`Redriver.Redrive` runs one transaction: it locks the listed rows (`SELECT … FOR UPDATE`), checks each, and for every open dead letter marks it `redriven` (actor, reason, time) and writes one `dead_letter_outbox` row addressed to the dead letter's original stream.
The commit makes both durable together; the relay then publishes the row.
The result lists the dead letters in the order of the request, without duplicates.

`RedrivePublisher` XADDs the stored fields to the prefixed key of the original stream (`continuo:<stream>`) with `NOMKSTREAM`, so it never creates a stream: a stream missing from Redis fails the publish with `stream <key> does not exist; the streams-init step creates it`, and the outbox retries the row.
It adds `redriven_from` (the dead letter's id), `redrive_group` when the dead letter is addressed to one group, and `outbox_entry_id` (the outbox row's id, for consumer-side dedup).
Consumers route these fields before their handlers run; see `docs/arch/streams.md`, "Dead-letter streams and redrive".

## streams-init

`streams-init` (`dead-letter-controller/cmd/streams-init`, built into the image as `/streams-init`) is the only creator of Redis streams and consumer groups.
It runs once, to completion, before the components need the streams, and exits 0 or 1.

`streamsinit.Run` first signs in as every Redis login its `ports.RedisLogins` lists, whether or not creation is turned on.
The command builds that list from `REDIS_LOGINS_DIR` with the `adapters/loginfiles` adapter.
Each file there is one login: its name is the username and its content the password, with one trailing newline trimmed and an empty file an error; an entry whose name starts with `.` (the `..data` link and timestamped directory of a mounted Secret) and a directory are skipped, and a symbolic link is followed.
`StreamAdmin.CheckLogin` opens a connection of its own to the same Redis as that login and sends `PING`; a `NOPERM` answer still counts as signed in, since the rule only refuses the command.
Each login that signs in is logged (`redis login signs in`), then `every redis login signs in` with the count.
Every login that cannot sign in, or whose file cannot be read, is collected, and the run fails before it creates anything with one error listing each as `redis login <login>: <Redis's answer>; create it as described in deploy/CREDENTIALS.md`; a directory that cannot be read fails it with `read the Redis logins of REDIS_LOGINS_DIR: ...`.
An empty `REDIS_LOGINS_DIR` checks no login.

It then walks `streams.Groups` in name order.
For every group it runs `XGROUP CREATE <continuo:stream> <group> 0 MKSTREAM`, so a group reads its stream from the first entry; a group that already exists (`BUSYGROUP`) is left as it is.
A stream that has no group is created by creating a temporary group named `streams-init` with `MKSTREAM` and destroying it at once, which leaves an empty stream with no group; a stream that exists is not touched.
Retired streams are not created.
It logs one `stream ready` line per stream with the number of groups it created, and returns the first error with the stream and group named.
Running it again creates nothing.
A cancelled context ends the run with its error.
With `REDIS_INIT_CREATE_STREAMS=false` it signs in and creates nothing.

| Variable | Default | Purpose |
|---|---|---|
| `REDIS_ADDR` | required | `host:port` of Redis |
| `REDIS_USERNAME` | empty | Redis login the command signs in as (`continuo_redis_migrate` in the shipped manifests in `perComponent` mode); empty signs in as the default user |
| `REDIS_PASSWORD` | required | Password of that login (or `REDIS_PASSWORD_FILE`) |
| `REDIS_ACL_MODE` | `shared` | `perComponent` runs the permission fence on the command's own login after the `PING` wait (see `docs/arch/04-component-ownership.md`, "Credential Convention"); any other value than `shared` or `perComponent` fails the start |
| `REDIS_LOGINS_DIR` | empty | Directory of Redis logins to sign in as before anything is created, one file per login named after its username and holding its password; empty checks none |
| `REDIS_INIT_CREATE_STREAMS` | `true` | `false` makes the command create nothing and exit 0 once the login check has passed, connecting to Redis only when `REDIS_LOGINS_DIR` is set: the streams and groups come from outside the release (a Redis login that may not run `XGROUP CREATE ... MKSTREAM`). The Redis owner then runs `/streams-init` with a login that may, and this left at `true`. The chart value is `redisInit.createStreams` |
| `LOG_LEVEL` | `info` | log level |

Whenever it creates streams or checks logins, the command connects through `pkg/redis.Connect`: it waits up to 30 seconds for Redis to answer `PING` (1 s doubling to 5 s), so a Redis that is still starting is waited for and an unreachable one fails the run, then runs the permission fence of `REDIS_ACL_MODE`.
With creation turned off and no `REDIS_LOGINS_DIR` it never connects.

Where it runs:
- **Helm, `redis.enabled=false`** (an external Redis, which exists before the release): a `pre-install,pre-upgrade` hook Job (weight -4, after the migration hook), so the streams exist, and every login has signed in, before the components roll.
  In `credentials.redis.mode=shared` the Redis address and the shared password are given to the Job inline, and a small hook Secret (weight -10) carries the password when it resolves to the chart's own credentials Secret, because a hook cannot read a Secret the release creates as a regular resource.
  In `perComponent` the Job signs in as `continuo_redis_migrate` from its login's `existingSecret`, which exists before the release.
- **Helm, bundled Redis**: a regular Job of the release, named per revision, with a `wait-for-redis` init container (signed in as `continuo_redis_migrate` in `perComponent`).
  Pre-install hooks run before any release resource, Redis included, so it cannot be a hook; the components wait for their groups, so they need no ordering against it.
- **Helm, `perComponent` (either Redis)**: the Job sets `REDIS_USERNAME`, `REDIS_PASSWORD` from the `streams-init` login's Secret and, when at least one login's password is in a Secret, `REDIS_LOGINS_DIR=/var/run/secrets/continuo/redis-logins`, a projected volume of the Redis password key of every component in `continuo.redis.clientComponents`, each file named after the login's username.
  A login whose password reaches its component only as a company file (`credentials.files`) is not mounted; that component's own start checks it.
  The Job reads no ConfigMap of the release, so it sets `REDIS_ACL_MODE` itself, from `credentials.redis.mode`, and the command checks its own login's reach as every component does.
- **docker-compose**: the one-shot `streams-init` service (`go run ./cmd/streams-init` from this component's `Dockerfile.dev`), which `make test-deps-up` also runs, signed in as `continuo_redis_migrate` with `REDIS_ACL_MODE=perComponent` and no `REDIS_LOGINS_DIR`.
  The kind e2e stack gets its streams through this compose Redis.

No component depends on it for starting: consumers wait up to five minutes for their groups, and producers retry a missing stream.
After Redis loses its data, `streams-init` runs again; consumers stop until it has.

## Trim loop

Stream IDs retain Redis's unsigned 64-bit millisecond and sequence components.
`StreamID.Time` converts whole seconds and the remaining milliseconds separately into a UTC time, preserving millisecond precision across the full unsigned range without signed wraparound.

The `Trimmer` is the only thing that bounds Redis stream length: no publisher caps a stream.
It runs once at startup and then every 5 minutes (`trimmer.Interval`), and a run first takes a Postgres advisory lock (`pg_try_advisory_lock`) through `TrimLock`, so with several replicas one trims at a time and the others skip the run.
A run covers every stream in `pkg/streams/contract.yaml`, at its prefixed key (`continuo:<stream>`):

1. **Plan.**
   `StreamInspector.Snapshot` reads `XINFO GROUPS` for the stream, and `trim.PlanTrim` considers only the consumer groups the contract declares for it (`streams.Groups`).
   A group needs everything from the smaller of its oldest pending id and the successor of its last-delivered id; the trim id is the smallest of those over the contract groups present in Redis.
   A group in Redis the contract does not declare is ignored (and logged); it never holds trimming back.
   A contract group that is absent from Redis (its component has not started) is not waited for: while one is absent, or when no contract group is present, the stream is trimmed to the retention cap and no further, with nothing quarantined for the absent group.
   When a present group needs only entries newer than the cap and none is absent, the trim id is the smallest need; otherwise it is the cap.
2. **Quarantine.**
   The retention cap is `STREAM_RETENTION` (default 72h).
   For each present group that still needs entries older than the cap, `StreamInspector.NeededEntries` reads them (skipping an entry a previous redrive addressed to a different group, which this group ignores when consuming) and the trimmer stores each as a `quarantine` dead letter with `failure_kind` `trimmed`, keyed `quarantine|<stream>|<group>|<message id>`, holding the entry's fields, addressed to that group and redrivable inside the replay horizon.
   Only rows newly stored in a run spend the per-stream budget, so entries stored by an earlier run never starve a later group.
   The cap therefore deletes an entry only after its payload is stored; if the store fails, the stream is left untrimmed for the run and the loop continues with the next stream.
3. **Budget.**
   At most 50,000 entries are quarantined per stream per run.
   A run that reaches the budget lowers the trim id to the first entry it did not store, and the next run continues from there.
4. **Trim.**
   `XTRIM MINID` removes everything below the trim id.
   The removed count is added to `continuo_stream_trimmed_entries_total`.
5. **Retired streams.**
   The loop then `DEL`etes the Redis key of every name in the contract's `retired_streams` (`trimmer.Config.Retired`, wired from `streams.Retired`), by name only and never by key scan, at the prefixed key, logging a warning for each key it deleted.
   The list is empty, so the step deletes nothing.

A run that completes without an error sets `continuo_stream_trim_last_success_timestamp_seconds`.
The trim loop reads and writes only Redis streams and `dead_letters`; it adds no outbound call and no table.

## Decisions

| Decision | Behaviour | Reason |
|---|---|---|
| Loop guard | The component's own two consumers never dead-letter. The outbox processor never dead-letters a dead-letter row (the `outbox_dead_letter` sentinel). | A dead letter written about the dead-letter streams would be consumed by the component that stores it and could repeat forever. A store failure leaves the entry pending instead. |
| Dedup keys | One key per source message: consumer `(stream, group, dedup message id)`, outbox `(table, failed outbox id)`, quarantine `(stream, group, message id)`, unreadable `(stream, dedup message id)`. A consumer dead letter's dedup message id is `events.ConsumerDeadLetter.DedupMessageID`: its `original_message_id` when its `original_key` is empty or equals the stream name, and `<original_message_id>@<original_key>` otherwise. The `original_message_id` column keeps the raw entry ID. Insert is `ON CONFLICT DO NOTHING`. | A redelivered dead-letter entry, or a message dead-lettered again by the same group, is stored once. A different group's dead letter for the same message is a separate dead letter. Consumers read only prefixed keys, so a consumer dead letter names one. A stored record that names the stream's unprefixed key, or no key, keeps its key built from the entry ID alone, and stays a separate dead letter from one with the same entry ID on the prefixed key. A quarantine reads only the prefixed key, so its entry ID is unique. |
| Replay horizon | A dead letter is redrivable until `original_at` plus 30 days (`model.ReplayHorizon`); the hourly expirer deletes older ones and logs each. `original_at` is the original message's own time (the stream id's timestamp for a consumer dead letter, the row's creation time for an outbox dead letter), not the time it was stored. | Consumers keep their dedup records for the same 30 days, so a redrive inside the horizon is still deduplicated against the original handling, and a redrive beyond it could be applied twice. |
| Redrive target | A consumer or quarantine dead letter is addressed to the group that failed it (`redrive_group`). An outbox dead letter, which was never published to any group, carries no `redrive_group` and goes to every group of its stream. | Redriving to the group that failed avoids repeating work the other groups already did. |
| Redrive is all-or-nothing and idempotent | One unknown, expired or non-redrivable id fails the whole call and changes nothing. A dead letter that is already `redriven` is returned unchanged, with its first actor and reason, and publishes nothing. | A retried call, or two operators acting together, never publish a dead letter twice. |
| Reason required | A blank reason is refused. | The redrive record is the audit trail. |
| Not redrivable | A dead letter is not redrivable when its fields are not a publishable message (an unreadable entry, or an outbox row its publisher could not render), its stream is retired, the streams contract does not name its stream, or, for a consumer or quarantine dead letter, the contract's groups for that stream do not include its group. It is stored and listed for inspection with `not_redrivable_reason` — `its fields are not a publishable message`, `stream <s> is retired`, `stream <s> is not in the streams contract`, `group <g> does not read stream <s>` — and refused by a redrive. `main` builds the contract once from `pkg/streams` (`streams.Groups`, `streams.Retired`) and hands it to the query and the redriver; the domain receives it as plain maps. | There is nothing to republish, or nothing would read the republished message: a redrive into a retired stream would report success and lose it. An open dead letter of `query.model:v1`, `task.status.updated:v1` or `task.execution.recorded:v1` is therefore listed with `stream <s> is retired` until the replay horizon expires it. |
| Cap after quarantine | The retention cap removes an entry only after its dead letter is stored, in the same run, and quarantine is bounded per stream per run. | A slow or stopped consumer group cannot make Redis grow without bound, and nothing a group had not finished is lost without a stored, redrivable copy. |
| Contract groups only | Trimming waits for the groups `contract.yaml` declares and no others; a declared group that is missing from Redis is not waited for. | A leftover group nobody reads cannot pin a stream forever, and a group `streams-init` has not created cannot either. |
| One trimmer at a time | The loop holds a Postgres advisory lock for the whole run. | Two replicas never quarantine the same entries or trim the same stream concurrently. |
| Metrics at scrape time | The backlog gauges are read from Postgres when `/metrics` is scraped; the counters are updated when a dead letter is stored, redriven or expired. | A process nobody scrapes does no metrics I/O. |

## Observability

Series (see `docs/arch/metrics.md`): `continuo_dead_letters_total`, `continuo_dead_letters_redriven_total`, `continuo_dead_letters_expired_total`, `continuo_dead_letter_backlog`, `continuo_dead_letter_oldest_open_age_seconds`, `continuo_stream_trimmed_entries_total`, `continuo_stream_quarantined_total`, `continuo_stream_length`, `continuo_redis_used_memory_bytes`, `continuo_redis_maxmemory_bytes`, `continuo_stream_trim_last_success_timestamp_seconds`, `continuo_consumer_lag` and `continuo_consumer_pending` for every contract consumer group, plus the shared consumer, outbox and `go_sql_*` series.
The lag, pending and stream-length series read the prefixed keys only.
The trim loop logs a `WARN` for each batch of entries it quarantines, for each retired stream it deletes and for each consumer group in Redis that the contract does not declare.
One `INFO` line is logged per stored dead letter (`Dead letter stored`) and per redrive (`Dead letter redriven`, with actor and reason), and one `WARN` per expired dead letter.

## Lifecycle

Startup order: the health, metrics and gRPC ports are bound first (see `docs/arch/04-component-ownership.md`, "Port Binding Convention") and the health and metrics servers serve, then Postgres and Redis (Redis is waited for with backoff), then the outbox relay and its `LISTEN` connection, the retention sweeper (prunes processed `dead_letter_outbox` rows), the expirer, the two consumers, the trim loop (unless `STREAM_TRIM_ENABLED=false`) and the gRPC server, which serves on the port bound first.
Readiness stays false until everything runs.
Shutdown follows `pkg/lifecycle.ApplicationLifecycle`: stop intake, drain tracked goroutines (consumers, relay, expirer, trim loop), then close the gRPC server, Redis and Postgres.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `POSTGRES_HOST`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | required (`POSTGRES_USER` is `continuo_dead_letter_controller` and `POSTGRES_DB` `continuo_dead_letter` in the shipped manifests) | the component database |
| `REDIS_HOST`, `REDIS_PORT`, `REDIS_PASSWORD` | required | Redis |
| `REDIS_USERNAME` | empty | Redis login (`continuo_dead_letter_controller` in the shipped manifests in `perComponent` mode); empty signs in as the default user |
| `REDIS_ACL_MODE` | `shared` | `perComponent` makes the component refuse to start unless its login is fenced to its own keys (see `docs/arch/04-component-ownership.md`, "Credential Convention") |
| `DEAD_LETTER_GRPC_PORT` | `50055` | `DeadLetterService` |
| `DEAD_LETTER_HTTP_PORT` | `8096` | health probes |
| `METRICS_PORT` | `9464` | Prometheus |
| `LOG_LEVEL` | `info` | log level: `debug`, `info`, `warn`/`warning` or `error`, any case; any other value stops startup |
| `MAINTENANCE_ENABLED` | required | `true` or `false`, nothing else; any other value, an unset one included, stops startup. While `true`, `RedriveDeadLetters` is refused. Published on the shared ConfigMap from the chart's `maintenance.enabled` (default `false`) |
| `SHUTDOWN_GRACE` | `15s` | graceful-shutdown budget |
| `STREAM_TRIM_ENABLED` | `true` | runs the trim loop; `false` leaves streams to grow until trimmed by hand, and the component logs a warning at startup |
| `STREAM_RETENTION` | `72h` | the retention cap: a Go duration in (0, 720h). The component refuses to start with any other value, since an entry quarantined at or past the 30-day replay horizon could never be redriven |
| `DB_MAX_OPEN_CONNS`, `DB_MAX_IDLE_CONNS` | unset (pool 12/5) | pool limits; with the trim loop enabled `DB_MAX_OPEN_CONNS` must be at least 2 (the advisory lock holds one connection for the whole run while quarantining needs another), otherwise the component refuses to start |

`agent-chat` forwards `CONTINUO_DEAD_LETTER_ADDR` (default `dead-letter-controller:50055`) to the `continuo` CLI subprocess; the chart publishes the address as `deadLetterControllerGrpcAddr`.
