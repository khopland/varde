# Architecture

## Tables

The core's schema is one script,
[V001](../varde-core/src/main/resources/io/github/khopland/varde/db/V001__varde_schema.sql): tables, indexes, a sequence
and a view, with no functions. Companion modules (`varde-recurring`, `varde-feed`, `varde-workflow`, `varde-resilience`)
each add scripts of their own to the same schema, which `SchemaMigrator` applies with the core's when the module is on
the class path. A new script takes the next free number across all modules.

| Table | Holds |
|---|---|
| `run_queue` | Every waiting, running and suspended task, with its payload and latest 20 errors |
| `task_outcome` | Finished tasks that [retention](tasks.md#retention) keeps, with their payload for replay, and the dead letters |
| `task_batch` | [Batches](tasks.md#batches): their counters and the `onComplete` task to push |
| `topic` | Each topic's settings (`settings`, JSONB), live rate limit (`rate_limit`, JSONB) and the concurrency that is set while nodes run (`concurrency`, JSONB). [Aliases](tasks.md#handlers) are in `aliases`, and `merged_into` is set on a topic whose tasks the housekeeper moves to another |
| `admin_action` | [Who did what by hand](operations.md#who-did-what): one row for each call and topic. Only `VardeAdmin` writes it |
| `node` | One row per worker node, with its lease, the topics it runs, and what its running tasks last said about their progress |
| `schema_version` | Which schema scripts have run, the modules' included |

The view `task_view` shows every task, queued or finished, with its topic, node and state by name.

Companion module tables (only created when the module is on the class path): `rate_limit_bucket` (`varde-resilience`),
`schedule` (`varde-recurring`), [`workflow_run`](#workflows) (`varde-workflow`), and `feed`, `feed_seen_key`
and `feed_event` ([`varde-feed`](#feeds)).

**A row in `run_queue`** runs while `node_id` is set. Otherwise `stage` says where it waits: ready, scheduled or
suspended. On a `SINGULAR` or `FAIR` topic, `lane_key` is the key it shares with other tasks, and `lane_slot` is set
while it holds that key back. The unique index `run_queue_lane_uq` over key and slot is what keeps two tasks of a key
apart, whatever claims run at the same time.

**A row in `task_outcome`** has an `outcome` from 1 to 6, where 6 is a dead letter. Outcome 0 is no task to show: it only
keeps the `dedupKey(key, window)` of a finished task taken until the window ends.

## Engine

All queue logic is Java in [`varde-core/.../engine`](../varde-core/src/main/java/io/github/khopland/varde/engine), running
the statements in [`engine/sql`](../varde-core/src/main/resources/io/github/khopland/varde/engine/sql), one file each. A
statement may include a part it shares with others: `{{> claim/context}}` stands for `claim/context.sql`.

| Class | Job |
|---|---|
| `VardeEngine`, `EngineLifecycle` | The `Varde` of one node: registers topics, starts and stops |
| `PushPath` | Turns drafts into rows, and wakes workers |
| `TaskStore` | The statements that push, claim and finish tasks |
| `TopicWorker` | Runs one topic's handlers on this node |
| `Committer` | Shares round trips between a topic's finished tasks and its next claims |
| `FifoCursor` | Where the next claim on a `FIFO` topic starts |
| `KeyedCursor` | Which key the next claim on a `SINGULAR` or `FAIR` topic starts with, and what it leaves out when claims are slow |
| `Housekeeper` | Makes due tasks ready, takes over from dead nodes, removes what has expired |
| `NodeLease` | Heartbeats, fencing when they stop, and a new lease when they work again |
| `Debugger`, `KilledNodes` | [Longer timings](tasks.md#breakpoints) while somebody debugs the node, and an end to its lease when that somebody kills it |
| `DatabaseClock` | What time it is by the database's clock, which each heartbeat tells |
| `WakeUpBus` | Wakes workers across nodes |
| `FailureLog`, `StoredTrace`, `AttemptLog` | Log failures, shorten the stack traces that are stored, and hold what a task logs until it is known whether it fails |
| `UnhandledTopics` | Finds tasks on topics that no node handles |
| `TopicStore`, `BatchStore`, `EngineAdmin`, `ActionLog` | Topic settings, batches, `VardeAdmin` and its history |
| `Db`, `Sql` | Load, bind and run statements |

**Push.** An append is a plain `INSERT` that takes no locks, so pushes never deadlock each other or hold up completions,
however slow your transaction is. `COALESCE` and `dedupKey` are the same `INSERT` with `ON CONFLICT` on a partial unique
index that holds only the tasks that use them.

**Claim.** Every claim is one statement that locks what it takes with `SKIP LOCKED`.

- `FIFO` takes the first ready tasks. The row keeps its `stage`, so a claim changes no index. Finished tasks stay in the
  index until the next vacuum, so each worker goes on from where its last claim ended (`FifoCursor`) and only now and
  then starts over, for tasks that have turned up behind it.
- `SINGULAR` visits the waiting keys in order, going on from the last one visited, with one index lookup per key however
  long the key's backlog is. It takes the first task of each key that nothing holds back. Keys of prioritized tasks go
  first.
- `FAIR` visits a few times as many keys as it needs, counts each key's running tasks, and shares the claim out so that
  the least busy keys catch up first. With `maxConcurrencyPerKey`, running tasks take the slots 1 to that limit, so the
  unique index enforces it across nodes.

Claims on both also pass the finished tasks that no vacuum has removed. When a transaction that stays open keeps it from
that, claims soon take long. After three in a row that took Postgres 20 ms or more, a worker's claims leave out what is
older than the oldest task that was ready (`KeyedCursor`). The index alone can tell, which is many times faster than a look
at the table for each finished task. Tasks can still turn up behind that point, so one claim a second, or fewer when it
takes long, looks at all. A claim that leaves tasks out may miss a key for a while, but not the order within a key: it looks
up the first task of each key it takes.

An advisory lock per key, which a claim only tries to take, sends claims that run at the same time to different keys. It
is not needed for correctness: a claim that picked a taken slot fails on the unique index, and is tried again.

A claim reads a snapshot, so on a topic with [lane blocking](tasks.md#options) a dead letter may have blocked a
key after the claim started. `lane_check.sql` runs after the claim in the same transaction and round trip, sees the
newer state, and puts such tasks back.

**Run.** Handlers run on virtual threads with no database connection. Each claim increments the task's `claims` counter,
and every later change must match `(task_id, node_id, claims, created_at)`. If a node pauses, loses its lease and wakes up,
its writes no longer match and change nothing. A standby that takes over without the last commits gives out the ids of lost
tasks again, and lets another node repeat a lost claim; `created_at` and `node_id` tell those apart. A node that can't renew its lease also fences itself: it claims and commits nothing, but keeps
trying with every heartbeat. If its lease still holds when the database answers again, it goes on where it was. If not, it
gets a new lease under a new id, interrupts what it was still running, and works on as a new node.

**How many at once.** A worker has a few slots, each of which claims for up to `batchSize` tasks. The heartbeat reads what is set
for a topic, and for a topic with a limit for the cluster how many live nodes run it and how many of them have a lower id. From
that each node works out its own share, so nodes agree without talking to each other. A higher limit adds slots, and a slot
that a lower one leaves without room claims nothing.

**Complete.** Commit hooks, follow-up pushes and the task's completion share one transaction. If a hook or a push fails, the
task is committed as failed in another. Everything else that
finishes on a topic is collected by its `Committer`: while up to four round trips are on their way, finished tasks and
free slots gather, and the next round trip commits all of them and claims the next tasks. The busier the topic, the more
tasks share a round trip.

When the connection breaks or there is none to be had, the commit is tried again for as long as the node has its lease, at most
for the length of one. If an attempt had gone through without an answer, the next one finds the claim gone and changes nothing.

A claim that commits nothing else is not flushed to disk on a `FIFO` topic, or a `FAIR` one without a limit: if Postgres
crashes right then, the task is ready again when it comes back.

A standby that takes over may lack the last commits, and so may Postgres after a crash if it didn't flush them. Then a task can
be back that a node has finished, held by a node that no longer knows it. So when a node's `LISTEN` connection ends, or a
heartbeat finds that Postgres has started since the last one, the node compares the tasks it holds in the database with those it
runs. It puts back the ones it doesn't run.

**Batches.** A batch member is a normal row with `batch_id` set, and its push also adds to its batch's `total_count`
and `pending_count`, which fails if the batch is sealed. Every statement that finishes tasks returns their batches, and
the transaction updates each batch's counters once at the end, in id order. A batch whose `pending_count` reaches 0 after
it is sealed moves to completed and pushes its `onComplete` task in a single statement. That row lock makes the push
happen once. Rows without `batch_id` skip all of it.

**Wake up.** After a commit, a node sends at most one `NOTIFY` per 10 ms, and other nodes wake the workers concerned.
Polling is only a safety net: one statement per node looks at every idle topic (`IdlePoll`), and wakes the workers of
those that have something. The housekeeper sleeps until the next delayed task is due.

**Plans.** Hot statements run on generic plans, with bitmap scans and JIT turned off for that transaction only, because
statistics of a queue change faster than `ANALYZE` runs. `HotStatementPlanTest` checks the plans on a million rows.

## Feeds

[`varde-feed`](feeds.md) runs on the public extension points: each feed is a `SINGULAR` topic named `feed.<name>`, and the
key of its tasks is the partition to read. A task reads page after page until there is nothing left or its second is up, and
then pushes the next poll. The rest is in three tables:

- **`feed`** has a row for each feed (its pause flag and history), each partition and each replay (cursor, counters and
  failures), and each published feed (how far its events are numbered and deleted).
- **`feed_seen_key`** has the deduplication keys. Its primary key is its only index. The keeper walks that index to find
  keys that are too old.
- **`feed_event`** has the events of published feeds. An event commits without a position, and the first reader after that
  gives it the next one, so a reader that has passed a position can't miss an event that commits later.

**A page** opens a connection only when something needs one. Moving the cursor is one `UPDATE` that matches the row's
`version`, so a poll can't overwrite a seek, and what the page pushed and wrote commits with it. For a `CursorSource`
whose handler writes nothing itself, the commit isn't flushed to disk: after a crash of Postgres the cursor and the tasks
are both gone, and the page is read again.

**A page that fails** is run again in halves, each under a savepoint, until the failing entries are alone.

`FeedStatementPlanTest` checks what the hot statements read.

## Workflows

A run is one row in `workflow_run`. Its journal holds what it has done and received: the results of steps, signals, timers,
children and published state. No index holds a column that changes while a run is open, so recording a step is a HOT update
that writes no index.

Each workflow has a `SINGULAR` topic `workflow.<name>` whose tasks are messages to runs, with the run's id as the key. The
queue gives a run one message at a time, wakes it when a timer is due, and hands it over when a node dies. A message can
carry a part of the journal, such as a signal or a child's result, so sending one is a plain push that never waits for the
run's row.

| Class | Job |
|---|---|
| `Workflow` | The builder; compiles steps into `Node`s |
| `WorkflowDriver` | Handles a batch of messages: loads the runs together, with everything else that waits for them |
| `Activation` | Takes one run from where it was to where it waits, fails or finishes |
| `Strand` | The `Flow` of a plain method or of one of its branches: checks each call against the journal |
| `Batch` | Lets runs meet at batch steps |
| `Journal`, `RunRow` | A run in memory, and the format it is stored in |
| `Flusher`, `RunStore` | Write everything that waits to be written, of all runs, in one round trip |
| `RunWatcher` | Tells `await` callers that runs have finished |

**Execute.** An activation goes through the steps from the first one. A step that the journal has only gives its value
back; any other is executed and added. Before a step's code runs, all the run has done is saved, and with it go the
children it starts, the messages and tasks it sends, and the messages it has taken. A run that does not wait therefore
writes its last step and its end together, and branches that wait for their turn to save share one update.

**Plain methods.** The method runs from the top in each activation. A `Strand` has the entries that the journal had under its path
when the activation began, in the order they were made, and each call must match the next one in kind and path. A call that has
to wait leaves the method with an `Error`, which code that catches exceptions lets through; if the method swallows it, its next
call throws it again. An entry also holds the line of the call. To find what to undo, the method runs once more and stops at the
first call that is not recorded.

**Fence.** Every update of a run names the `revision` it read and adds one. An update that finds another revision fails the
whole write, so what a node writes after it has lost a run changes nothing.

A node that was frozen may still read a run after another node has taken its message over, and then the revision is right. So
a save takes messages that wait off the queue only while its node still holds the message it handles. Otherwise the other
node could finish that message, and nothing would be left to wake the run.

**Journal format.** New entries go in front of the others in the column `journal` as a chunk, so an update logs only the
bytes that are new. When they take more than 1,200 bytes, they move to the first free one of the columns `part1` to `part6`.
Postgres rewrites a value as a whole, but only when it changes, so the other parts cost nothing. When all six are in use, the
last few are merged into one. Chunks from 256 bytes on are compressed. `JournalTest` covers the format.

`WorkflowPlanTest` checks what these statements read among 80,000 runs, and `WorkflowStressTest` runs two nodes whose steps
fail at random while their runs get signals.

## Correctness

[Guarantees](guarantees.md) says what is promised. Two of the checks behind it:

- `SqlStateMachineRandomTest` runs random operations and compares every row with a small in-memory model.
- [`model/Claims.tla`](../model/README.md) is a TLA+ model of `SINGULAR` and `FAIR` claims, which checks races between
  transactions.

## Deliberate limits

- **At-least-once delivery.** A handler can run again if its node dies before the commit. Writes in `task.onCommit`
  happen once. [Guarantees](guarantees.md) lists every case.
- **No stored results.** Write results with `task.onCommit`, or push them to the next topic. For results across steps,
  use [`varde-workflow`](workflows.md).
- **Three orderings.** There are no groups, lanes or priority classes beyond `FIFO`, `SINGULAR`, `FAIR` and a task's
  `priority`.
  Traffic control is built on `TopicExtension` instead of on more SQL.
- **Recent platforms only.** Nothing older than Java 25, Postgres 15, Spring Boot 4 or Jackson 3 is tested.
