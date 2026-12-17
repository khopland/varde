# Changelog

What changes in each release of Varde. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). Before 1.0, a minor version may break the API or the
schema; the release's section says what changed and what to do about it.

## [Unreleased]

### Changed

- **Breaking:** topics, feeds and workflows are now defined by handler classes instead of `*Ref` constants. Implement
  `TopicHandler<T>`, `KeyTopicHandler`, `BatchTopicHandler<T>`, `PipelineHandler<T>`, `FeedHandler<E>` or
  `WorkflowHandler<I, O>` and pass the class wherever a ref went: `varde.push(OrdersHandler.class, id, payload)`,
  `flows.start(OrderWorkflow.class, key, input)`, `feeds.of(ReleasesFeed.class)`. Payload types are still checked at
  compile time. Signals and published state are plain classes (`flow.await(Approval.class)`,
  `flow.publish(new Stage("DONE"))`). Removed: `TopicRef`, `WorkflowRef`, `SignalRef`, `StateKey`,
  `Varde.TopicRegistration`, `WorkflowRegistration`, the old `FeedSink`, `EntryWriter`, `PageWriter`, `Routing`.
- **Breaking:** names come from the class (`OrderFulfillmentHandler` is `order-fulfillment`) or from `@VardeName`. When
  migrating, set `@VardeName` to the old ref's name so queued tasks and open runs are still found.
- **Breaking:** topics, feeds and workflows are registered before `Varde.start()`, which then freezes them. Removed:
  `mountTopic`, `unmountTopic`, `VardeBinding`, `TopicFamily`, `WorkflowFamily`, `FeedHandle`, the
  `varde.topic_family_key` table (drop it if you created it from a snapshot) and the `/api/families` UI endpoints. Use
  a composite identifier or a header instead of one topic per key.
- **Breaking:** unknown topics in `varde.topics.*` and unmatched `varde.processing.include` / `exclude` patterns now
  fail in `Varde.start()` rather than in `build()`, so with `varde.auto-start=false` they surface when you start.
- **Breaking:** `varde-crypto` encrypts only topics declared with `EncryptedTopicSpec<T>`, `EncryptedTopicHandler<T>` or
  `EncryptedBatchTopicHandler<T>`. Those are `TopicSpec<byte[]>` to the rest of Varde, so pushing plaintext to one does
  not compile.
- **Breaking:** the `io.github.khopland.varde.steps` package is gone, with its `Pipeline` builder, `TaskKey`, `BatchKey`,
  `Steps` and modes. Use `PipelineHandler<T>` (see Added), where each step returns the value the next one gets.
- **Breaking:** `TaskDraft.Builder.build()` refuses options that contradict each other: `dedupKey` with `COALESCE` or
  `REPLACE`, and `suspended` with `COALESCE`. The second option used to be dropped silently. `VardeAdmin.pushRaw`
  refuses a suspended `COALESCE` too.
- **Breaking:** removed fan-in batches (`BatchDraft`, `pushBatch`, `VardeAdmin.batch`, `QueueState.HELD`),
  `NodeTaskLimit`, `Task.reportProgress`, `TopicOptions.blockLaneOnDeadLetter` and `Varde.Builder.managePartitions`. Use
  a `varde-flow` workflow for work that has to wait for many parts.
- **Breaking:** succeeded tasks no longer leave a `task_outcome` row by default (they were kept for 7 days). Set
  `Varde.Builder.defaultRetention(...)` or `TopicOptions.retention(...)` to keep them for history and replay.
- `varde-core`: `task_outcome` is a plain table pruned by housekeeping instead of daily partitions, so the engine runs
  with a database role that has no DDL rights.
- `varde-core`: less work per task and per node. Scheduling a task no longer wakes the housekeeper when its next pass
  comes early enough anyway, and nodes no longer wake for the same due time all at once. Handler deadlines over 2
  seconds share one check every 250 ms instead of a timer per batch, so they may fire that much late. A running task
  no longer keeps its encoded payload next to the decoded one. Each retention purge transaction deletes at most one
  batch in total, not one per topic and outcome, and one node at a time prunes old attempt errors.
- `varde-spring-boot-starter`: handler beans are discovered and registered after every singleton exists, so a handler
  may inject `Varde` and the services that push to it. `varde.defaults.*`, `varde.feed.defaults.*`,
  `varde.feed.feeds.<name>.*`, `varde.flow.defaults.*` and `varde.flow.workflows.<name>.*` configure options, applied
  after the handler's own `configure(...)` (the defaults before it).

### Added

- `varde-core`: pipelines. Implement `PipelineHandler<T>` and chain `check`, `then`, `fetchAll` (one lookup per batch),
  `parallel`, `batch` (one call per batch), `sendAtEnd` and `finish`. The compiler checks that each step gets what the
  one before it returned. A failing task retries alone, and `Pipeline.of(handler).handle(tasks)` runs the steps in a
  test without a database.
- `varde-core`: `BatchSender<M>`, a `BatchContext` that collects messages while a batch runs and sends those of the
  successful tasks in one call at the end. Any handler can add to it; pipelines use `sendAtEnd`. It sends before the
  commit, so at least once. `Varde.start()` fails if a pipeline uses a sender that is not registered.
- `varde-flow`: durable workflows. Implement `WorkflowHandler<I, O>` and start
  runs with `flows.start(OrderWorkflow.class, businessKey, input)` (in the caller's transaction, or on a connection
  with `flows.on(conn)`). Runs replay a journal in `varde.flow_event` on every activation, driven by a
  `SINGULAR` topic `flow.<name>` per workflow; every journal write is fenced on the run's activation
  number (`FenceLostException`). The `Flow` context has steps (`use`, `step`, `run`, `call`,
  `callVoid`), exactly-once `transact`, `now`/`uuid`/`randomLong`, durable `sleep`/`sleepUntil`,
  and `publish` for state read with `RunHandle.query`. Diverging code makes the run `STUCK` with a
  `NonDeterminismException` and dead-letters its driver task; failing activations retry with the
  workflow's `RetryPolicy` until the run fails. `KeyUniqueness` (`FOREVER`, `WHILE_OPEN`,
  `forDuration`) deduplicates starts; `RunHandle` reads status, outcome and state and polls in
  `await`. `FlowTester` (with `varde-junit`) drives runs on the test clock and replays a run after
  every journal entry with `crashAfterEachStep`.
- `varde-flow`: signals and composite waits. `flows.signal(runId, Approval.class, payload, dedupKey)` (also by
  business key, on `RunHandle`, and on `flows.on(conn)`) stores a typed payload in the
  run's inbox and wakes the run in the caller's transaction; a repeated `dedupKey` returns
  `SignalDelivery.DUPLICATE`. Workflows receive signals in arrival order with `flow.await(type)`,
  `await(type, timeout)`, `await(type, filter, timeout)` and `awaitAny(Wait...)` over
  `Wait.signal`, `Wait.signalWhere`, `Wait.timer` and `Wait.until`, returning a sealed `WaitResult`.
  A parked run now finishes its driver task and stages a delayed wake-up instead of
  `Decision.later`, so a signal is not held behind a pending timer. `RunHandle.await` is woken by
  `NOTIFY` on `<schema>_flow_done`, with a one-second polling fallback; the `LISTEN` connection opens
  on a node's first await.
- `varde-flow`: parallel branches (`flow.all`, `mapParallel`, `race`), child workflows (`startChild`, `runChild`),
  compensations (`flow.compensate`), `continueAsNew`, step options, `FlowAdmin`, and Micrometer metrics
  (`VardeFlowMetrics`).
- `varde-core`, `varde-spring-boot-starter`: auto-discovered `BatchContext` plugins (`BatchContext`
  and `BatchContextRegistration`). Registering a `BatchContextRegistration` via
  `Varde.Builder.batchContext(...)` or as a Spring `@Bean` binds shared read/write helpers to
  matching topics and runs `apply(tasks, decisions)` once per batch after decisions settle, so staged
  side effects flush only for tasks that succeeded.
- `varde-core`, `varde-resilience`, `varde-spring-boot-starter`: DB-backed live rate-limit overrides
  (`VardeAdmin.setRateLimit` / `clearRateLimit` / `rateLimits`, and
  `RateLimit.Builder.syncFromDatabase(...)`), `VardeAdmin` dry-run (`count`, `preview`) and
  `lineage(taskId)` queries, plus Spring-native admin endpoints: `VardeActuatorEndpoint`
  (`/actuator/varde`) and opt-in `VardeAdminController` (`varde.admin.enabled=true`, default
  `/varde/admin`).
- `varde-core`: `Insertion.REPLACE` (`varde.replace(...)`, `TaskDraft.Builder.replace()`) cancels any waiting tasks for
  the same topic and identifier and inserts the new one, without touching a task that is already running.
- `varde-core`: suspended tasks. `Decision.suspend(reason)`, `TaskDraft.Builder.suspended(reason)` and
  `VardeAdmin.suspend` park a task until `VardeAdmin.resumeSuspended`. Topics can start paused
  (`TopicOptions.Builder.startPaused`, `Varde.Builder.startNewTopicsPaused`), and a pause records a reason and who did
  it.
- `varde-core`: `Decision.success(detail)` stores a short text on a retained outcome, `Decision.next(topic, payload)`
  pushes a follow-up and succeeds, `varde.push(...)` inside a handler joins the running task, and
  `VardeAdmin.Selector` filters on headers.
- `varde-core`: `synchronousCommit(false)`, for the engine or one topic, trades the flush on each commit for throughput.
  The latest commits can be lost if Postgres crashes.
- `varde-core`: official Liquibase and Flyway packaging (`SchemaMigrator.FLYWAY_LOCATION`,
  `SchemaMigrator.LIQUIBASE_CHANGELOG`, `SchemaMigrator.scriptNames()`, and
  `io/github/khopland/varde/db/liquibase/varde-changelog.xml`).
- `varde-feed`: `FeedDirection` reads a feed forward, forward once, backward, or backward and then forward. Also new:
  `stopWhen`, `dedupKey` across pages, `complete`, `resetAndRestart`, `inject`, read-only peeking, sources with
  dynamic partitions (`PartitionedSource`), and opt-in `VardeFeedAdminController` endpoints in the starter.
- `varde-feed`: published feeds. Declare `interface OrderEvents extends PublishedFeed<OrderEvent>`, take it in a handler
  and call `orderEvents.append(key, event)`. Varde implements the interface: a bean with the starter, or
  `feeds.publisher(OrderEvents.class)`. The event commits with the task or transaction it is appended in (`on(conn)` in
  a workflow's `transact`, `from(task)` in a batch handler). A `FeedPublication` says where the events go: pushed to a
  `FeedSink` (`KafkaSink` in `varde-feed-kafka`) with its own position and retries, or served through a `FeedFormat`
  (`AtomFormat` and `JsonFeedFormat` in `varde-feed-web`). The starter registers `FeedPublication` beans. It opens
  no endpoints: expose the documents behind your own access checks with `PublishedFeedEndpoints`.
- `varde-ui`: a new React dashboard with task lineage, workflow and feed views.
- `varde-core`: `ExtensionContext.codecs()` and `transactionBinding()` expose the engine's codecs and
  transaction binding to companion modules, and `Task.revivedFrom()` names the dead letter a revived
  task came from.
- `varde-crypto`: `decryptingTaskHandler` hands a plain `TaskHandler` a decrypted `Task` view, and
  `sealingCodecs(subjectId, context)` encrypts other values you store under a subject's key.

### Schema

- **Breaking:** the schema changed inside `V001__varde_schema.sql` and `V001__varde_feed.sql`, with no migration from
  0.1.0 or from earlier unreleased builds: `SchemaMigrator` skips `V001` where it is already recorded, and Flyway and
  Liquibase report a changed checksum. On such a database the engine fails, for example with
  `column "paused_reason" of relation "topic" does not exist` or `column ss.epoch does not exist`. Drain the queue,
  drop Varde's schema and let this version create it again.
- New indexes: `run_queue_waiting_ident_idx`, so `REPLACE` pushes and `cancelPending` no longer scan the queue, and
  `task_outcome_topic_outcome_idx` for the retention purge. `run_queue_shard_ready_idx` now includes the identifier.
  `node_live_expires_idx` became `node_live_idx (id)`, so heartbeats are HOT updates. `run_queue`, `node` and
  `singular_shard` have their own autovacuum settings. An identifier that is too long for a Postgres index entry (about
  2,700 bytes) can now be refused on `FIFO` topics as it already was on `SINGULAR` ones.

### Fixed

- `varde-core`: a healthy node with the shortest allowed `nodeLease`, twice the heartbeat interval, fenced itself on its
  first heartbeats. It now tolerates one and a half intervals of silence, and heartbeats run at a fixed rate.
- `varde-core`: a task that had finished when `close()` began could be abandoned and run again on another node, because
  completing it was combined with a claim that is refused while draining. It is now completed on its own.
- `varde-core`: tasks pushed to a topic that another node had deleted, or whose creation had rolled back, were stored
  under an id no worker reads. The push now notices and creates the topic again.
- `varde-core`: `pushAll` with several kinds of drafts for one identifier could apply them out of order, so a `REPLACE`
  cancelled an append that came after it.
- `varde-core`: a `dedupKey` with a NUL character is refused with an `IllegalArgumentException`, like an identifier,
  instead of failing in Postgres.
- `varde-core`: shutdown. `ClaimGate` permits of tasks that were claimed but released unrun are returned. Every caller of
  `close()` waits until the engine has shut down, not only the first. A forced shutdown gives interrupted handlers two
  seconds to commit. A failed `start()` unregisters its node and can be retried cleanly.
- `varde-core`, `varde-crypto`: `ForwardingTask` hid the batch contexts of the task it wraps, so `task.context(...)` and
  `BatchSender` did not work in handlers of encrypted topics.
- `varde-core`: a task cancelled while its handler decided to retry, wait or suspend was reported as `Retried`, `Later`
  or `Suspended`; it is now `Cancelled`. Decisions on tasks the node no longer owned are reported as `LostClaim`.
- `varde-core`: nodes no longer take a `SINGULAR` shard from each other when its only ready tasks wait behind a running
  task of the same key, and worker slots no longer queue up with a connection each while one of them renews the leases.
- `varde-core`: after a node died, the housekeeper could pause for up to 30 seconds between batches when many of its
  tasks were dead-lettered or cancelled rather than requeued.
- `varde-core`: a slow task no longer blocks its topic on the node. A worker used to wait for every task it had
  claimed before committing any of them or claiming more, so with the default options one slow task left the other
  three `concurrency` places idle. The finished tasks are now committed and the free places refilled after 10 ms.
  `BatchTopicHandler` topics, pipelines and topics with a `BatchContext` still commit whole batches.
  `ClaimGate.onBatchFinished` may be called more than once per claimed batch; its counts still add up.
- `varde-core`: a large backlog made up almost entirely of one `SINGULAR` key no longer drops to about 10 tasks/s.
  Postgres overestimated the cost of a claim past `jit_above_cost` and JIT-compiled it on every execution. Claim,
  complete, fail, heartbeat and housekeeping statements now run with `jit = off`, set the same way as the other
  planner settings below.
- `varde-core`: two tasks of one `SINGULAR` key could run at the same time when a single-statement claim waited
  for a concurrent claim on the same node. Shard leases now carry an `epoch` that fences the waiting claim.
- `varde-core`: claims, completions and housekeeping no longer skip a row that another transaction updated
  between the statement's snapshot and its lock, such as a ready task merged by a `COALESCE` push.
- `varde-core`: `VardeAdmin.resumeSuspended` failed with a unique violation, and resumed nothing, when a
  suspended `COALESCE` task's key had been pushed again. The task pushed last now goes on absorbing pushes and
  the older ones run as separate tasks.
- `varde-core`: `VardeAdmin.suspend` without a reason threw a `NullPointerException`.
- `varde-core`: claims no longer stall for up to a minute under sustained load. After an autovacuum
  `ANALYZE` that saw few ready rows, Postgres could plan a claim as a bitmap scan, which re-reads every
  dead index entry since the last vacuum on each claim, or as a read-and-sort of the whole ready set.
  At 1,800 tasks/s that reached 100M index entries read per 5 s. The claim, complete, fail, heartbeat
  and housekeeping statements now run on their generic plans with bitmap scans off, set
  transaction-locally in the same round trip, so the settings never reach the application's pooled
  connections. With `preferQueryMode=simple` the settings are not applied.

## [0.1.0] - 2026-12-12

The first release. Varde is a Postgres-native durable task queue for Java 25, Postgres 17+,
Spring Boot 4 and Jackson 3.

### Added

- `varde-core`: the engine and public API. Tasks are pushed with a plain `INSERT` in the caller's
  transaction and run on virtual threads, with `FIFO` and 64-shard `SINGULAR` ordering, retries with
  backoff, dead letters, `task.onCommit(...)` for domain writes that commit with completion,
  `cancelPending`, batch-step `Pipeline`s, `TopicExtension`s with `NodeTaskLimit`, per-outcome
  retention, daily partitions, several queues in one database (`schema`), and `VardeAdmin` for
  operators.
- `varde-spring-boot-starter`: Spring Boot 4 auto-configuration under `varde.*`, `@Transactional`
  push binding, a dedicated heartbeat pool, Micrometer metrics and an Actuator health indicator.
- `varde-junit`: `VardeExtension` on an embedded Postgres, `VardeTester` (`drain`, `claimOnly`,
  `deliverTwice`, `advanceClock`, push assertions), manual processing for race-free assertions,
  `@VardeTest` for Spring Boot tests, and `TestTask` for tests without a database.
- `varde-micrometer`: task counters and timers, Observation tracing from push to execution, and
  queue-depth gauges.
- `varde-crypto`: AES-256-GCM envelope encryption of payloads, headers and identifiers, per-subject
  identifier tokens, error scrubbing, and crypto-shredding.
- `varde-recurring`: cron and fixed-rate schedules stored in `varde.schedule`.
- `varde-feed`, with `varde-feed-web`, `varde-feed-kafka`, `varde-feed-rabbitmq`, `varde-feed-sqs`
  and `varde-feed-test`: durable feed reading with Postgres-backed cursors, filtering, direct DB
  writes, task routing, replays and TCKs for custom sources.
- `varde-resilience`: `RateLimit` and `CircuitBreaker` topic extensions.
- `varde-ui`: an admin HTTP API and web dashboard for every `VardeAdmin` action.
- `varde-bom`: a BOM that aligns the module versions.

[Unreleased]: https://github.com/khopland/varde/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/khopland/varde/releases/tag/v0.1.0
