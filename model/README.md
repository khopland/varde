# Shards.tla

A TLA+ model of Varde's `SINGULAR` claim protocol under `READ COMMITTED`, one SQL statement per step, as
implemented in `varde-core/.../engine/` (`TaskPusher`, `TaskClaimer`, `TaskCompleter`, `TaskFailer`, `HousekeepingStore`, and
`AdminStore`). The single-threaded random test (`SqlStateMachineRandomTest`) checks the state machine's logic; this
model checks the races between transactions that it cannot reach.

It covers lock-free and `COALESCE` pushes (open inserts, `ON CONFLICT` waiting on row locks), the two
`SINGULAR` claim paths — the 1-RTT `autoCommit = true` leased-shard path (`FOR SHARE OF ss` with
snapshot-before-lock and `EvalPlanQual` epoch fencing, including fused `completeAndClaim`) and the
explicit-transaction path (`FOR UPDATE SKIP LOCKED` on `varde.singular_shard` followed by a fresh
snapshot, `FOR UPDATE SKIP LOCKED` on each key's head, and commit) — shard lease acquisition, renewal,
steal, and expiry, fail with backoff and `later`, dead letters, promotion, the two-statement fenced
requeue of a crashed node's tasks, node crashes with late (fenced) commands, and revive and discard.

With `Fair = TRUE` it models `Ordering.FAIR` with `maxConcurrencyPerKey = Cap` instead: the same leases and 1-RTT
`FOR SHARE` claims, where a claim takes up to `Cap` minus the key's running tasks from each key, and no explicit-transaction
claim (FAIR has none). `Mutex` and `ExecMutex` then allow `Cap` tasks per key, and `Order` does not apply.

| Property | Meaning |
|---|---|
| `Mutex` | At most one task per key (`Cap` under `Fair`) is active or being activated |
| `DeadLetterBlocks` | Under `LaneBlocking /= "none"`, no task for a key is active or being activated while a dead letter exists for that key |
| `SuspendedBlocks` | Under `LaneBlocking = "dead_and_suspended"`, no task for a key is active or being activated while a suspended task exists for that key |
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
java -cp tla2tools.jar tlc2.TLC -workers auto -config Shards.cfg Shards.tla          # safety, ~4.4M distinct states
java -cp tla2tools.jar tlc2.TLC -workers auto -lncheck final -config ShardsLiveness.cfg Shards.tla  # liveness, ~2.7M distinct states
java -cp tla2tools.jar tlc2.TLC -workers auto -config ShardsFair.cfg Shards.tla      # FAIR, Cap = 2, three tasks, ~33M distinct states
```

`.github/workflows/model.yml` runs all four configs (`ShardsLaneBlocking.cfg` too) when the model or workflow changes,
and weekly. `ShardsFair.cfg` has ~33M distinct states, about 10 minutes on 6 cores.

## Counterexamples

Each counterexample is replayed against Postgres in `TlaCounterexampleReplayTest` or `AutoCommitHotPathTest`.

- **1-RTT `FOR SHARE` snapshot-before-lock vs. `FOR UPDATE` on the same node**
  (`AutoCommitHotPathTest.singularOwnedForShareEpochFencesStaleSnapshotAgainstExplicitTxClaim`).
  Under `READ COMMITTED`, PostgreSQL takes the statement's MVCC snapshot before evaluating `FOR SHARE OF ss` on
  `varde.singular_shard`. When an explicit-tx `FOR UPDATE` claim (or shard lease steal) ran concurrently on the
  same node and committed before `FOR SHARE` unblocked, `EvalPlanQual` re-checked only `(node_id, lease_until)` and
  passed — allowing the 1-RTT claim to scan its stale pre-lock snapshot and activate a second task for the same key
  (`UseEpoch = FALSE` violates `Mutex` at depth 13). Adding a monotonically incremented `varde.singular_shard.epoch`
  checked in the `owned` CTE (`ss.epoch = u.epoch`) fences stale snapshots under `EvalPlanQual`.

- **Priority vs. a waiting retry** (`waitingRetryOrdersByPriorityAndTaskId`). Previously, the candidate query
  compared only `task_id` in the waiting-retry check, which held a higher-priority task behind a lower-priority
  waiting retry while letting an earlier lower-priority task run ahead of it (and then ran the higher-priority task
  ahead of the retry anyway once due).
  The claim now compares `(priority DESC, task_id ASC)` consistently across ready tasks and
  waiting retries, and `run_queue_lane_wait_idx` indexes `(topic_id, identifier, priority DESC, task_id ASC)`.
