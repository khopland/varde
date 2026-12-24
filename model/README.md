# Claims.tla

A TLA+ model of how Varde claims `SINGULAR` and `FAIR` tasks under `READ COMMITTED`, with one step for each point where
another transaction can get in between. The random test (`SqlStateMachineRandomTest`) checks the logic of the state machine
on one thread; this model checks the races it cannot reach.

It follows the statements in `varde-core/.../engine/sql`: plain and `COALESCE` pushes, the transaction that ends an attempt
and claims the next tasks (`settle.sql` or `complete.sql`, then `singular.sql` or `fair.sql`, then `lane_check.sql`), the
unique index `run_queue_lane_uq` that hands out the running slots of a key, lost answers, nodes that crash, or that lose
their lease and come back under a new id, housekeeping, and an operator who revives, discards and resumes.

Claims also take an advisory lock per key. The model leaves it out, so it shows that the lock is not needed for safety: it
sends concurrent claims to different keys, and keeps two claims from waiting for each other's slots.

| Property | Meaning |
|---|---|
| `Mutex` | A key never runs more tasks than its limit: one on `SINGULAR`, `maxConcurrencyPerKey` on `FAIR` |
| `ExecMutex`, `ExecHeld` | The same for attempts on nodes that hold their lease, and nothing takes a task from such a node |
| `DeadLetterBlocks` | With lane blocking, no task of a key runs while the key has a dead letter |
| `SuspendedBlocks` | With `ON_DEAD_LETTER_AND_SUSPENDED`, no task of a key runs while the key has a suspended task |
| `Order` | A claim never takes a task while one that it saw ahead of it is still ahead of it (`Ordering.SINGULAR`, except for the documented commit-order caveat) |
| `NoLostTask` | Every task id is exactly one of queued, dead letter, settled, or an open insert |
| `Drains` (liveness) | Once pushing stops, every queued task leaves the queue and every dead letter is handled |

Admin `reprioritize` is not in the model, because it is refused on `SINGULAR` topics. Admin `reschedule` is: a claimed task
moved later is a retry that waits and keeps its place, and one never claimed is a delayed push.

## Running

```bash
curl -fsSL -o tla2tools.jar https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar
java -cp tla2tools.jar tlc2.TLC -workers auto -config Claims.cfg Claims.tla              # SINGULAR, ~45M states
java -cp tla2tools.jar tlc2.TLC -workers auto -config ClaimsLaneBlocking.cfg Claims.tla  # ~11M states
java -cp tla2tools.jar tlc2.TLC -workers auto -config ClaimsFair.cfg Claims.tla          # ~13M states
# A node that crashes, ~1.6M states, retries, ~1.4M states, and a node that comes back, ~140,000 states
java -cp tla2tools.jar tlc2.TLC -workers auto -lncheck final -config ClaimsLiveness.cfg Claims.tla
java -cp tla2tools.jar tlc2.TLC -workers auto -lncheck final -config ClaimsLivenessRetry.cfg Claims.tla
java -cp tla2tools.jar tlc2.TLC -workers auto -lncheck final -config ClaimsLivenessRejoin.cfg Claims.tla
```

`.github/workflows/model.yml` runs all six when the model changes, and weekly.

## Counterexamples

- **A claim that started before the key was blocked.** With `LaneCheck = FALSE`, `ClaimsLaneBlocking.cfg` violates
  `DeadLetterBlocks`: a claim takes its snapshot, another task of the key is claimed, runs and becomes a dead letter, and
  then the claim takes the key's free slot. The unique index cannot see that, so `lane_check.sql` looks again with a new
  snapshot in the same transaction. `TaskStoreTest.aClaimDoesNotPassWhatBlockedTheKeyWhileItRan` replays it in Postgres.
- **A node that goes on with what it claimed before it lost its lease.** If `Commit` hands the claimed tasks to a node that is
  only alive, `alive[n]`, instead of one that still holds the lease it claimed under, `Holds(n)`, `Claims.cfg` violates
  `ExecHeld`: the answer to a claim arrives after housekeeping has given the node's tasks to others, and the node runs them
  all the same. So `TopicWorker` compares the id that a claim ran under with the node's id once the tasks are registered, and
  drops the claim if they differ.
