# Architecture

## Tables

The core's schema starts in [V001](../varde-core/src/main/resources/io/github/khopland/varde/db/V001__varde_schema.sql):
tables, indexes, constraints, a sequence and a view, with no functions. Companion modules (`varde-recurring`,
`varde-feed`, `varde-workflow`, `varde-resilience`) each add scripts of their own to the same schema, which
`SchemaMigrator` applies with the core's when the module is on the class path. Later scripts take the next free
number: `V005` adds `dedup_window`, `V006` adds `task_batch`, `V007` adds `FAIR` ordering (a `fairness_key` column and
two partial indexes on `run_queue`, and `max_concurrency_per_key` on `topic`), `V008` folds `topic_rate_limit` into
`topic.rate_limit` and moves `rate_limit_bucket` out of core into `varde-resilience` (`V009`), `V010` folds
`workflow_state` into `workflow_run.state_json` and `workflow_signal` into `workflow_event`, and `V011` folds
`feed_replay` into `feed_partition`.

| Table | Holds |
|---|---|
| `run_queue` | Every waiting, running and suspended task, payload included |
| `dead_letter` | Tasks that gave up, kept out of the hot table |
| `task_outcome` | Finished tasks that [retention](tasks.md#retention) keeps, with their payload for replay |
| `task_attempt_error` | The latest 20 errors of each task |
| `dedup_window` | Keys taken by `dedupKey(key, window)` pushes, until their window ends |
| `task_batch` | [Batches](tasks.md#batches): their counters and the `onComplete` task to push |
| `topic` | Stored topic settings and live rate-limit overrides (`rate_limit` JSONB) |
| `node` | One row per worker node, with its lease |
| `singular_shard` | Leases on the 64 shards of each `SINGULAR` or `FAIR` topic |
| `maintenance_lock` | Which node runs periodic maintenance |
| `schema_version` | Which schema scripts have run, the modules' included |

Companion module tables (only created when the module is on the class path): `rate_limit_bucket` (`varde-resilience`),
`schedule` (`varde-recurring`), `workflow_run` and `workflow_event` (`varde-workflow`), and `feed`, `feed_partition`
(live partitions and range replays), `feed_seen_key`, `feed_history`, `feed_log`, `feed_log_event` (`varde-feed`,
where `feed_log` and `feed_log_event` back `PublishedFeed` event logs).

## Engine

All queue logic is Java in [`varde-core/.../engine`](../varde-core/src/main/java/io/github/khopland/varde/engine), running
the statements in [`engine/sql`](../varde-core/src/main/resources/io/github/khopland/varde/engine/sql), one file each:

| Class | Job |
|---|---|
| `TaskPusher` | Insert, coalesce and replace |
| `TaskClaimer` | Hand ready tasks to workers |
| `TaskCompleter`, `TaskFailer` | Finish tasks, or send them to retry or dead letter |
| `NodeLeaseStore` | Heartbeats and leases |
| `HousekeepingStore`, `Housekeeper` | Promote due tasks, requeue tasks of dead nodes, prune |
| `IndexMaintenance` | Rebuild bloated indexes |
| `TopicStore`, `AdminStore`, `AdminQueries` | Topic settings and `VardeAdmin` |
| `TopicWorker`, `WakeUpBus` | Run handlers, and wake workers across nodes |

**Push.** An append is a plain `INSERT` that takes no locks, so pushes never deadlock each other or hold up completions,
however slow your transaction is. A `dedupKey(key, window)` push also claims its key in `dedup_window` with
`INSERT ... ON CONFLICT DO UPDATE ... WHERE` the window has ended, in the same statement, and inserts its task only if
the claim succeeded.

**Batches.** A batch member is a normal row with `batch_id` set, and its push also adds to its batch's `total_count`
and `pending_count` in the same statement, which fails if the batch is sealed. Every statement that finishes tasks carries
`batch_id` along, so statements run by housekeeping and admin actions update the counters themselves. When a worker
commits, it adds up each batch's counters in Java, follow-ups included, and updates them at the end of the transaction,
locking batch rows in id order. A batch whose `pending_count` reaches 0 after it is sealed moves to completed and pushes its
`onComplete` task in a single statement. That row lock makes the push happen once. Rows without `batch_id` skip all of it.

**Claim.** `FIFO` workers take ready rows with `SKIP LOCKED`. For `SINGULAR`, identifiers hash to 64 shards that nodes
lease, and a claim takes the first task of each free key. An `epoch` on each lease rejects claims that were working from
an old snapshot. `FAIR` topics use the same leases, hashing the fairness key instead of the identifier. A claim walks the
distinct keys waiting in each leased shard with a loose index scan (a recursive query that seeks from key to key, so a
key's backlog costs one index lookup however long it is), starting after a cursor that rotates between claims. It counts
each key's running tasks, takes at most `maxConcurrencyPerKey` minus that from each key, and serves the least busy keys
first. Leases serialize a shard's claims, which is what keeps the limit across nodes. A node hands each leased shard to one claim
at a time, and only until its statement returns, so these claims always commit by themselves. Only `FAIR` rows have a `fairness_key`, and the `SINGULAR` ready index skips them, so non-FAIR
topics write nothing extra.

**Run.** Handlers run on virtual threads with no database connection. Each claim increments the task's `claims` counter,
and every later change must match `(task_id, claims)`. If a node pauses, loses its lease and wakes up, its writes no longer
match and change nothing. A node that can't renew its lease also fences itself.

**Complete.** Commit hooks, follow-up pushes and the task's completion share one transaction. Without hooks or pushes, a
single statement completes the finished tasks and claims the next ones. For `SINGULAR` and `FAIR` that statement covers
topics that keep no succeeded outcomes; everywhere else the worker claims in a statement after the commit.

**Wake up.** After a commit, a node sends at most one `NOTIFY` per 10 ms, and other nodes wake the workers concerned.
Polling is only a safety net. The housekeeper sleeps until the next delayed task is due.

**Plans.** Hot statements run on generic plans, with bitmap scans and JIT turned off for that transaction only, because
statistics of a queue change faster than `ANALYZE` runs. `HotStatementPlanTest` checks the plans on a million rows.

## Correctness

- `SqlStateMachineRandomTest` runs random operations and compares every row with a small in-memory model.
- [`model/Shards.tla`](../model/README.md) is a TLA+ model of `SINGULAR` and `FAIR` claims, which checks races between
  transactions.

## Deliberate limits

- **At-least-once delivery.** A handler can run again if its node dies before the commit. Writes in `task.onCommit`
  happen once.
- **No stored results.** Write results with `task.onCommit`, or push them to the next topic. For results across steps,
  use [`varde-workflow`](workflows.md).
- **Three orderings.** There are no groups, lanes or priority classes beyond `FIFO`, `SINGULAR`, `FAIR` and a task's
  `priority`.
  Traffic control is built on `TopicExtension` instead of on more SQL.
- **Recent platforms only.** Nothing older than Java 25, Postgres 15, Spring Boot 4 or Jackson 3 is tested.
