# Shards.tla

A TLA+ model of Varde's `SINGULAR` claim protocol under `READ COMMITTED`, one SQL statement per step, as
implemented in `varde-core/.../db/R__varde_functions.sql`. The single-threaded random test
(`SqlStateMachineRandomTest`) checks the functions' logic; this model checks the races between transactions
that it cannot reach.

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

## Running

```bash
curl -fsSL -o tla2tools.jar https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar
java -cp tla2tools.jar tlc2.TLC -workers auto -config Shards.cfg Shards.tla          # safety, ~12M states
java -cp tla2tools.jar tlc2.TLC -workers auto -config ShardsLiveness.cfg Shards.tla  # liveness, ~0.7M states
```

`.github/workflows/model.yml` runs both when the model or the SQL functions change, and weekly.

## Counterexamples

Each counterexample is replayed against Postgres in `TlaCounterexampleReplayTest`.

- **Priority vs. a waiting retry** (`higherPriorityTaskHeldBehindRetryDoesNotHoldBackEarlierTasks`). A
  higher-priority task pushed after a claimed task that waits to retry is held behind it, while an earlier
  lower-priority task is not, so the lower-priority task runs first. The SQL compares only `task_id` in the
  waiting-retry rule. The `Ordering` Javadoc now says priority orders the tasks that are free to run, and the
  model's `Order` property says the same.
