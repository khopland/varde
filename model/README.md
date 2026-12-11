# Shards.tla

A TLA+ model of Varde's `SINGULAR` claim protocol under `READ COMMITTED`, one SQL statement per step, as
implemented in `varde-core/.../engine/` (`TaskPusher`, `TaskClaimer`, `TaskCompleter`, `HousekeepingStore`, and
`AdminStore`). The single-threaded random test (`SqlStateMachineRandomTest`) checks the state machine's logic; this
model checks the races between transactions that it cannot reach.

It covers lock-free and `COALESCE` pushes (open inserts, `ON CONFLICT` waiting on row locks), the claim
(shard try-lock, a fresh snapshot after the lock, `FOR UPDATE SKIP LOCKED` on each key's head, seen keys,
commit), fail with backoff and `later`, dead letters, promotion, the two-statement fenced requeue of a
crashed node's tasks, node crashes with late (fenced) commands, and revive and discard.

| Property | Meaning |
|---|---|
| `Mutex` | At most one task per key is active or being activated |
| `ExecMutex`, `ExecHeld` | A live node's execution is the only one for its key, and nothing takes it from under the node |
| `Order` | A claim never takes a task while a task the claim saw ahead of it is still ahead of it (the `Ordering.SINGULAR` contract, modulo the documented commit-order caveat) |
| `NoLostTask` | Every task id is exactly one of queued, dead letter, settled, or an open insert |
| `Drains` (liveness) | Once pushing stops, every queued task leaves the queue and every dead letter is handled |

Admin `reprioritize` is deliberately outside the model: it is refused on `SINGULAR` topics, because the model (and
the `Order` property) treats a task's `(priority, task id)` position in its key's line as fixed once pushed. Admin
`reschedule` of a `SINGULAR` task is covered by the existing steps: a claimed task moved later is a waiting retry (it
keeps its key's place, like a backoff), and a never-claimed one is a delayed push.

## Running

```bash
curl -fsSL -o tla2tools.jar https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar
java -cp tla2tools.jar tlc2.TLC -workers auto -config Shards.cfg Shards.tla          # safety, ~8M states
java -cp tla2tools.jar tlc2.TLC -workers auto -lncheck final -config ShardsLiveness.cfg Shards.tla  # liveness, ~0.55M states
```

`.github/workflows/model.yml` runs both when the model or workflow changes, and weekly.

## Counterexamples

Each counterexample is replayed against Postgres in `TlaCounterexampleReplayTest`.

- **Priority vs. a waiting retry** (`waitingRetryOrdersByPriorityAndTaskId`). Previously, the candidate query
  (originally `_singular_candidates` in SQL, now `TaskClaimer.findSingularCandidates`) compared only `task_id` in the
  waiting-retry check, which held a higher-priority task behind a lower-priority waiting retry while letting an earlier
  lower-priority task run ahead of it (and then ran the higher-priority task ahead of the retry anyway once due).
  `TaskClaimer.findSingularCandidates` now compares `(priority DESC, task_id ASC)` consistently across ready tasks and
  waiting retries, and `run_queue_lane_wait_idx` indexes `(topic_id, identifier, priority DESC, task_id ASC)`.
