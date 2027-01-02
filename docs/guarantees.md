# Guarantees

What you can rely on, what you can't, and how each promise is checked.

## In short

| | Varde promises | Test |
|---|---|---|
| A push whose transaction committed | Is never lost, and a push that rolled back never runs | [`aPushRunsIfItsTransactionCommitsAndOnlyThen`](../varde-junit/src/test/java/io/github/khopland/varde/junit/GuaranteesTest.java) |
| A handler | Runs **at least once** for each task | [`whatADeadNodeLeftRunsOnAnother`](../varde-junit/src/test/java/io/github/khopland/varde/junit/GuaranteesTest.java) |
| What a task commits: `task.onCommit`, follow-up pushes, batch counters, its outcome, and the transaction that calls `task.complete()` | Happens **once**, all of it or nothing | [`whatATaskCommitsHappensOnceAllOfItOrNothing`](../varde-junit/src/test/java/io/github/khopland/varde/junit/GuaranteesTest.java), [`onlyTheNodeWithTheClaimFinishesATask`](../varde-core/src/test/java/io/github/khopland/varde/engine/FailoverTest.java) |
| A task that [fails for good](tasks.md#when-a-task-fails-for-good) on a topic with `onDeadLetter` | Pushes its follow-up task once, in the same transaction, also if every node that ran it died | [`aDeadLetterPushesItsFollowUpOnce`](../varde-junit/src/test/java/io/github/khopland/varde/junit/GuaranteesTest.java), [`tasksWhoseNodesKeepDyingGetTheirFollowUpsInOrder`](../varde-core/src/test/java/io/github/khopland/varde/engine/TaskStoreTest.java) |
| A [signal](long-tasks.md#wait-for-a-signal) that a task got, by what `varde.signal` returned | Is there in every later attempt, however it met with the start, the wait or a crash. It never comes after a timeout | [`aSignalThatComesWhileTheTaskRunsIsNotLost`](../varde-junit/src/test/java/io/github/khopland/varde/junit/SignalTest.java), [`aSignalThatTheHandlerHasNotLookedAtDoesNotGetLost`](../varde-junit/src/test/java/io/github/khopland/varde/junit/SignalTest.java), [`itSurvivesEveryCrash`](../varde-junit/src/test/java/io/github/khopland/varde/junit/SignalTest.java), [`aSignalThatComesAfterTheTimeoutIsRefused`](../varde-junit/src/test/java/io/github/khopland/varde/junit/SignalTest.java) |
| `SINGULAR` | One task of a key at a time, in order | [`singularRunsOneTaskOfAKeyAtATimeInOrder`](../varde-junit/src/test/java/io/github/khopland/varde/junit/GuaranteesTest.java) |
| `FAIR` with `maxConcurrencyPerKey` | At most that many tasks of a key at a time, on all nodes together | [`theLimitHoldsAcrossNodes`](../varde-junit/src/test/java/io/github/khopland/varde/junit/FairOrderingTest.java) |
| A delayed task or a retry | Never starts early | [`nothingStartsBeforeItIsDue`](../varde-junit/src/test/java/io/github/khopland/varde/junit/GuaranteesTest.java), [`aRetryIsOnTimeAfterTheClocksHaveMovedApart`](../varde-core/src/test/java/io/github/khopland/varde/engine/WrongClockTest.java) |
| A schedule | Fires once each time it is due, on one of the nodes | [`aScheduleFiresOnceEachTimeItIsDueOnOneOfTheNodes`](../varde-recurring/src/test/java/io/github/khopland/varde/recurring/VardeSchedulerTest.java) |
| A batch | Pushes its `onComplete` task once, after all its tasks have finished. If a node or the database fails just then, up to half a minute after, or the `nodeLease` (30 seconds) and a few seconds if the node was the one that does the housekeeping | [`membersFinishingConcurrentlyAfterTheSealCompleteOnce`](../varde-junit/src/test/java/io/github/khopland/varde/junit/BatchesConcurrencyTest.java), [`aBatchThatCouldNotBeCompletedIsCompletedLater`](../varde-core/src/test/java/io/github/khopland/varde/engine/NodeOutageTest.java) |

## Running more than once

A handler runs again after a failure that you let Varde retry. It can also run again without having failed:

- its node crashed, or was killed, before the task's outcome was committed
- its node could not reach the database, or stood still, for longer than `varde.node-lease`, so that another node took over.
  A [breakpoint](long-tasks.md#breakpoints) stops a node as well, which Varde allows for
- a shutdown took longer than `varde.shutdown-drain-timeout`, and the handler was interrupted
- Postgres crashed within a fraction of a second after a claim ([what is flushed](tasks.md#options))

None of these uses up an attempt of the retry policy. But a task that has lost its node 5 times, or as often as it has attempts
if that is more, becomes a dead letter: it may be what brings the nodes down. The count starts over when a
[long task](long-tasks.md#long-tasks) saves a new cursor or the result of a [step](long-tasks.md#steps-that-run-once).

**In your database**, use `task.onCommit(conn -> ...)`. It commits together with the task's outcome, and an attempt that has
lost its task can't commit. So these writes happen once. The same goes for a transaction of your own, with JPA or anything else,
that ends with [`task.complete()`](tasks.md#finish-in-your-own-transaction). A [long task](long-tasks.md#long-tasks) can commit them in parts, each together
with how far it has come.

**In other systems**, send `task.idempotencyKey()`, and have them ignore what they have already done. It stays the same however
often the task is retried or revived. To not even repeat a call whose answer was saved, use
[`task.once(...)`](long-tasks.md#steps-that-run-once).

**Two attempts can overlap.** A node that stood still doesn't know that another one has taken over its task. As soon as it finds
out, it interrupts the handler, and the attempt can't commit. But a call that it has already sent to another system goes
through, also on a `SINGULAR` topic. If the other system can refuse old writers, send it `task.claimToken()`, which is higher for
each attempt. The exception is a claim that the database lost in a crash or a failover: the attempt after it gets the same number.

## Order

- **`FIFO`** starts tasks by priority and then in the order they were pushed. They run in parallel, so they finish in any order.
- **`SINGULAR`** starts a task when the one before it with the same key has finished. A task that waits for a retry or a signal
  keeps its place. A dead letter or a suspended task lets the next one pass, unless you set `laneBlocking`. A delayed task joins the line
  when it is due.
- **Pushed first** means the lower task id. If two open transactions push for one key, the one that pushed last may commit, and
  run, first. If that matters, let both lock the same row of yours first.
- **`FAIR`** starts the tasks of one key in order, and promises no order between keys.

## Time

All times come from the database's clock, so nodes with a wrong clock do no harm. Delayed tasks start when they are due plus the
time it takes to claim them, usually some milliseconds. If a schedule was due several times while no node ran, it fires once.
And if the task from the time before still waits, the new one merges into it.

## What Varde needs from Postgres

- **Commits that last.** Varde is as durable as your database. After a failover to an asynchronous standby, or a restore from a
  backup, the last commits may be gone: tasks pushed in them are lost and tasks finished in them run again. So do tasks claimed
  in them, while their first attempt may still be running; that one can't commit. Your own tables lose the same commits, so the
  two still agree. A topic or node that was registered in them registers again by itself, and so do new settings of a topic, so nodes can
  stay up during a failover. It takes a heartbeat or two. Until then the old settings apply: a dead letter gets no follow-up if
  the failover lost the `onDeadLetter` that a deploy had just added.
  Stop all nodes before you restore a backup.
- **`synchronous_commit`** as you have it. `varde.synchronous-commit=false` gives up the last fraction of a second when
  Postgres crashes, for a higher throughput.
- **A connection pooler is fine**, also PgBouncer in transaction mode; see [JDBC settings](configuration.md#jdbc-settings).

## Versions

- **The API** is everything public outside `io.github.khopland.varde.engine`. So are the `varde.*` properties, the metrics in
  [Monitoring](monitoring.md#metrics-and-tracing-varde-micrometer) and the view `varde.task_view`.
- **Before 1.0**, a minor version may break it. The [changelog](../CHANGELOG.md) marks that as **Breaking** and says what to do.
  A patch version never does.
- **From 1.0 on**, only a major version may break it.
- **The tables** are not part of the API: read them with `varde.task_view`, change them with [`VardeAdmin`](operations.md).
- **Rolling deploys** work from one release to the next, from 0.4.0 on; see [upgrading](configuration.md#upgrading).

## How this is checked

Each promise in the table [In short](#in-short) names a test that fails when the promise is broken. On top of those:

| Check | What it finds |
|---|---|
| [`SqlStateMachineRandomTest`](../varde-junit/src/test/java/io/github/khopland/varde/engine/SqlStateMachineRandomTest.java) | Runs random operations and compares every row with a small model in memory |
| [TLA+ model](../model/README.md) | Goes through every order in which concurrent claims, crashes and lost leases can happen, for small queues |
| [Failure lab](development.md#the-failure-lab) | Kills and freezes nodes, sets their clocks, cuts their network, restarts Postgres and lets a standby take over, also with PgBouncer in between, and then counts lost and doubled tasks |
| The same with two versions | Every second node runs the last release |
| Compatibility tests | An older node on newer tables, and what changed in the API |

The model is checked every week and when it changes, the rest on every pull request or every night. The tests run on Postgres
15 to 19, and the failure lab on 17.
