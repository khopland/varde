# Cost and database maintenance

What Varde asks of Postgres, and how to keep it fast. See [production](production.md) for the checklist before you start.

## What it costs on Kubernetes and Azure

Most of the bill is the database and pods that wait. The number of worker pods hardly matters to Postgres, as each task wakes one
of them. This is the CPU time that Postgres 17 used at 200 tasks a second that did nothing, pushed by 4 producer-only
nodes, on a laptop. Each number is the mean of two or three runs. Compare the columns with each other, not with your server:

| Workers | 0.4, ms per second | Before, ms per second | 99% started within, before |
|---|---|---|---|
| 1 | 390 | 330 | 17 ms, 9 ms |
| 24 | 330 | 870 | 7 ms, 460 ms |

With one worker it costs a little more than before, because Postgres now picks which node to wake.

**Tasks one by one, or several at once**

The calls that carry a task cost more than what they do for it. The CPU time of Postgres in ms per second, with 12 workers:

| 10 topics together get | 200 tasks per second | 1,500 tasks per second | Half started within |
|---|---|---|---|
| Tasks pushed one by one | 370 | 570 | 5 ms, 4 ms |
| The same with a [`batchWait`](tasks.md#options) of 100 ms | 340 | 290 | 15 ms, 23 ms |
| With a `batchWait` of 1 second | 200 | 270 | 205 ms, 22 ms |
| Pushed 10 at a time with `pushAll` | 180 | 380 | 10 ms, 4 ms |

So push together what you have together, and set `batchWait` on topics whose tasks can wait. The more tasks a topic gets, the
shorter it can be: it helps once a pushing node has a few tasks of the topic in that time.

**Pods**

- Run the web tier as [producer-only](operations.md#producers-and-worker-pools). Such a pod needs no connections besides those of your own pool.
- Let the number of workers follow the queue. [KEDA](https://keda.sh/docs/latest/scalers/postgresql/), an add-on of AKS, can
  ask Postgres itself:

  ```yaml
  triggers:
    - type: postgresql
      metadata:
        # Ready and running tasks, and delayed ones that are due. Stops counting at 1,000
        query: >-
          SELECT count(*) FROM (SELECT 1 FROM varde.run_queue
          WHERE stage < 2 OR (stage = 2 AND run_at <= now()) LIMIT 1000) q
        targetQueryValue: "50"   # tasks per pod
        connectionFromEnv: DATABASE_URL
  ```

  With `minReplicaCount: 0`, nothing runs while there is nothing to do. Keep one worker if you have
  [recurring schedules](schedules.md#recurring-schedules-varde-recurring), since no other node starts those, or if a task can't wait for a pod to start.
- Set `terminationGracePeriodSeconds` to more than `varde.shutdown-drain-timeout` (30 seconds, the same as the default of
  Kubernetes), so that a pod that scales away gives back its tasks. If the pod serves HTTP too, Spring Boot first waits up to
  `spring.lifecycle.timeout-per-shutdown-phase` for open requests, another 30 seconds: add that. Tasks of a pod that is killed wait for `varde.node-lease`.
- Workers can run on spot nodes if their handlers [may run twice](guarantees.md#running-more-than-once), which they should anyway.
- A [native image](configuration.md#native-images) starts faster and needs less memory, which counts when pods come and go.

**Azure Database for PostgreSQL**

- With high availability the standby is [billed like the primary](https://learn.microsoft.com/azure/reliability/reliability-postgresql-flexible-server),
  so a size smaller saves twice. [Reserved capacity](https://learn.microsoft.com/azure/postgresql/configure-maintain/how-to-cost-optimization)
  is up to 40% cheaper for one year and 60% for three. Reserve after you have found the size.
- Connections cost memory. The built-in [PgBouncer](https://learn.microsoft.com/azure/postgresql/connectivity/concepts-pgbouncer) shares
  them between pods, but not on the Burstable tier. Connect to port 6432, set the server parameter
  `pgbouncer.max_prepared_statements` to 256, because Azure turns it off by default, and point `varde.listen-url` at port 5432.
  Without `listen-url`, no pod hears of new tasks, and [each polls 4 times a second](configuration.md#jdbc-settings).
- WAL is written to disk, copied to the standby and kept with the backups. Retaining succeeded tasks
  [adds to it](#high-volume-retention-and-maintenance), and large payloads do most of all: store the document in Blob Storage and
  push its name. `synchronousCommit(false)` on a topic [saves waiting for the disk](tasks.md#options), not WAL.

## Indexes

Varde does not rebuild its indexes. After a large backlog has drained, those on `varde.run_queue` keep their size until
Postgres reuses the space, which costs disk but hardly any speed. If `varde.index.bloat.ratio` stays high and you want
the disk back, run `REINDEX TABLE CONCURRENTLY varde.run_queue` when little else is going on.

## High-volume retention and maintenance

`varde.task_outcome` is a single unpartitioned table that stores retained finished tasks, dead letters, and active
`dedupKey` windows. By default, `Retention.succeeded()` is `Duration.ZERO` (not recorded): succeeded tasks are deleted
from `varde.run_queue` when they finish and never touch `task_outcome`. Non-success outcomes (`filtered`, `cancelled`,
`expired`, `discarded`) are kept for 7 days and dead letters until revived or discarded.

### Enabling `succeeded` retention at high throughput

When `succeeded` retention is non-zero on a high-throughput topic, every completed task incurs:

- An `INSERT` into `varde.task_outcome` (including its payload) and index updates on `task_outcome_pkey` and
  `task_outcome_topic_idx`.
- A later `DELETE` when the retention window expires. `Housekeeper` runs a sweep roughly every 30 seconds and deletes
  expired rows in batches of 5,000 per transaction using `FOR UPDATE SKIP LOCKED` on `ctid`.
- WAL for both the insert and the delete (plus full-page writes on touched pages) and autovacuum work on `task_outcome`
  and its indexes.

If a burst of retained tasks expires together, or if you shorten a topic's retention window, batch deletes can leave
empty space in the table heap and B-tree index bloat until Postgres reuses those pages or you rebuild them. Keep
`succeeded` at `0` on high-volume topics unless you specifically need `replay()` or outcome history; if you need
long-term audit history at high throughput, write to your own partitioned table or event stream from `task.onCommit(...)`.

### Monitoring bloat

- **Programmatic:** call `varde.admin().cluster().indexStats()` (`ClusterAdmin.indexStats()`), which returns
  `IndexStats(name, sizeBytes, estimatedBloat, valid)` for every index in Varde's schema.
- **Metrics:** alert or graph `varde.index.bloat.ratio` and `varde.index.size.bytes` from `varde-micrometer`.
- **Dashboard:** inspect the **Cluster** page (indexes) and the **Diagnosis** page, which also flags
  [long transactions](#long-transactions) that prevent autovacuum from reclaiming dead tuples.

### Online maintenance (`REINDEX INDEX CONCURRENTLY` and `pg_repack`)

Varde's runtime queries, admin calls, and housekeeping only acquire standard DML and row locks (`AccessShare`,
`RowShare`, `RowExclusive`)—never table-level exclusive locks or runtime DDL. Concurrent index rebuilds are therefore
safe while workers are active:

```sql
REINDEX INDEX CONCURRENTLY varde.task_outcome_topic_idx;
REINDEX TABLE CONCURRENTLY varde.task_outcome;
```

`REINDEX ... CONCURRENTLY` takes a `SHARE UPDATE EXCLUSIVE` lock and waits for active transactions to finish between
phases, so run it when no long transactions are open and preferably during off-peak hours to reduce I/O and WAL load.
Check `ClusterAdmin.indexStats()` afterwards (`valid == true`), as an interrupted concurrent reindex can leave an
invalid `_ccnew` index behind that should be dropped.

`REINDEX` only shrinks indexes; to reclaim bloated table heap pages as well without blocking queue traffic, use
`pg_repack`. `varde.task_outcome` has a `PRIMARY KEY` on `task_id`, which satisfies `pg_repack`'s requirement:

```bash
pg_repack --table varde.task_outcome
```

(Replace `varde` with your configured `varde.schema` if you use a custom schema.)

## Long transactions

A transaction that stays open keeps vacuum from removing the rows of tasks that finished after it began, whatever it does and
whichever tables it uses. A forgotten session in a SQL client is enough, and so is a long report, a dump, or a replica with
`hot_standby_feedback`. Varde goes on, but claims have to pass those rows, so tasks start later the longer it lasts. In a
[benchmark](benchmarks.md#recorded-results) with 1,000 tasks a second, 30% of them `SINGULAR`, 99% started within 0.02 seconds
before, 0.3 seconds after the transaction had been open for 5 minutes, and 2 seconds after 12 minutes. When it ended, all was as
before within half a minute.

How much it matters depends on the topic:

- `FIFO` topics hardly notice, since a claim goes on where the last one stopped.
- `SINGULAR` and `FAIR` topics notice more the fewer keys share the work, because a claim passes all finished tasks of each key it
  takes. With 1,000 `SINGULAR` tasks a second over 50,000 keys, half of them started within 0.03 seconds after 10 minutes. Over
  1,000 keys, that was 0.04 seconds after 5 minutes and 0.5 seconds after 8. Just before 10 minutes the queue began to fall
  behind, and a minute later tasks waited for more than half a minute. It caught up within 10 seconds of the transaction's end.
- Once claims on such a topic are slow, most of them leave out what is older than the oldest task that was waiting. A retry
  that becomes due, or a task whose push commits late, may then start a second or more later than usual. The order within a key
  stays as it is.

[`diagnose`](operations.md#something-is-wrong) and the dashboard's Diagnosis page list such transactions once they are 5 minutes old, with how to
end them. This finds the oldest ones by hand:

```sql
SELECT pid, usename, application_name, datname, state, now() - xact_start AS open_for, left(query, 80) AS query
FROM pg_stat_activity
WHERE (backend_xid IS NOT NULL OR backend_xmin IS NOT NULL) AND pid <> pg_backend_pid()
ORDER BY xact_start
LIMIT 5;
```

A transaction that has written something counts in any database of the server, and one that only reads in Varde's own. Two other
things hold back vacuum too, and `diagnose` knows them: a prepared transaction that nobody finished (`pg_prepared_xacts`), and the
replication slot of a standby with `hot_standby_feedback` (`xmin` in `pg_replication_slots`), even if the standby is gone.

To prevent them, set `idle_in_transaction_session_timeout` for your applications' and your own users, and on Postgres 17 or
later `transaction_timeout`. Run long reports on a replica without `hot_standby_feedback`.

## Looking with SQL

`varde.task_view` has one row per task, wherever it is stored:

```sql
SELECT id, identifier, state, failures, last_error
FROM varde.task_view
WHERE topic = 'orders' AND state IN ('dead_letter', 'scheduled')
ORDER BY id DESC
LIMIT 50;
```

`state` is `ready`, `active`, `scheduled`, `suspended`, `dead_letter`, `succeeded`, `cancelled`, `expired`, `discarded` or
`filtered`. For tasks that finished as succeeded, `last_error` holds the text from `Decision.success(detail)`. For
discarded dead letters, `discard_reason` and `discarded_by` hold the audit metadata when supplied.
