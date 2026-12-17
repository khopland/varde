# Changelog

What changes in each release of Varde. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). Before 1.0, a minor version may break the API or the
schema; the release's section says what changed and what to do about it.

## [Unreleased]

### Added

- `varde-flow`: checkpointed tasks. `VardeFlows.checkpointed((task, cp) -> ...)` wraps a task handler
  so each step's result is stored in `varde.flow_checkpoint`; retries, other nodes and revived dead
  letters resume after the last completed step, and the checkpoints are deleted in the task's success
  transaction. Steps are proxied collaborator calls (`cp.use(service).method(...)`, typed by the
  method's generic return type) or lambdas (`step`, `run`, `call`, `callVoid`), each with a
  deterministic idempotency key (`Flow.currentIdempotencyKey()`). Renamed or reordered steps
  dead-letter the task instead of replaying the wrong result; `typeAlias` keeps renamed classes
  replayable. The module registers no topics, threads or listeners for this.
- `varde-flow`: durable workflows. Register a `Workflow<I, O>` lambda under a `WorkflowRef` and start
  runs with `flows.start(ref, businessKey, input)` (in the caller's transaction, or on a connection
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
- `varde-flow`: signals and composite waits. `flows.signal(runId, ref, payload, dedupKey)` (also by
  business key, on `RunHandle`, and on `flows.on(conn)`) stores a typed `SignalRef` payload in the
  run's inbox and wakes the run in the caller's transaction; a repeated `dedupKey` returns
  `SignalDelivery.DUPLICATE`. Workflows receive signals in arrival order with `flow.await(ref)`,
  `await(ref, timeout)`, `await(ref, filter, timeout)` and `awaitAny(Wait...)` over
  `Wait.signal`, `Wait.signalWhere`, `Wait.timer` and `Wait.until`, returning a sealed `WaitResult`.
  A parked run now finishes its driver task and stages a delayed wake-up instead of
  `Decision.later`, so a signal is not held behind a pending timer. `RunHandle.await` is woken by
  `NOTIFY` on `<schema>_flow_done`, with a one-second polling fallback; the `LISTEN` connection opens
  on a node's first await.
- `varde-core`, `varde-spring-boot-starter`: auto-discovered `BatchContext` plugins (`BatchContext`
  and `BatchContextRegistration`) for `Pipeline`s. Registering a `BatchContextRegistration` via
  `Varde.Builder.batchContext(...)` or as a Spring `@Bean` binds shared read/write helpers to
  matching `Pipeline.Fragment` topics (`Varde.Builder.topicPipeline(...)` or
  `Varde.TopicRegistration.pipeline(...)`) and runs `apply(tasks, decisions)` once per batch after
  step decisions settle so staged side effects flush only for continued tasks. Standalone
  `Varde.TopicRegistration<T>` Spring beans are also auto-discovered alongside `VardeConfigurer`.
- `varde-core`, `varde-resilience`, `varde-spring-boot-starter`: DB-backed live rate-limit overrides
  (`V002__varde_rate_limit.sql`, `VardeAdmin.setRateLimit` / `clearRateLimit` / `rateLimits`, and
  `RateLimit.Builder.syncFromDatabase(...)`), `VardeAdmin` dry-run (`count`, `preview`) and
  `lineage(taskId)` queries, plus Spring-native admin endpoints: `VardeActuatorEndpoint`
  (`/actuator/varde`) and opt-in `VardeAdminController` (`varde.admin.enabled=true`, default
  `/varde/admin`).
- `varde-core`: queue semantics and pipeline polish:
  - `Insertion.REPLACE` (`TaskDraft.Builder.replace()`): atomically supersedes any waiting (`READY`/`SCHEDULED`)
    tasks for the same `(topic, identifier)` as `CANCELLED` in `task_outcome` (including fan-in batch tracking)
    and inserts the new task without touching in-flight claimed tasks.
  - `Ordering.LIFO` (`V003__varde_lifo_ordering.sql` + Liquibase changeset `varde-003-lifo-ordering`): newest-first
    claiming (`ORDER BY priority DESC, task_id DESC`) backed by partial index `run_queue_lifo_ready_idx`, with
    single-statement `autoCommit` claim and fused `completeAndClaim` support.
  - `Steps.deduplicateByIdentifier(Steps.Keep, ...)`: built-in batch step keeping either `Keep.NEWEST` or
    `Keep.OLDEST` per identifier and filtering duplicates (`Steps.latestPerIdentifier` now delegates to `Keep.NEWEST`).
  - `Pipeline` post-decision hooks (`Pipeline.Builder.afterEach` and `Pipeline.Builder.finallyStep`): run after
    step execution and `BatchContext.apply` (before `BatchContext.close`) for every task in the batch, including
    tasks that returned `FILTER`, `RETRY`, `LATER`, or `DEAD_LETTER`.
- `varde-core`, `varde-spring-boot-starter`: per-topic health thresholds (`TopicHealthThresholds`
  for `maxReadyAge`, `maxBacklog`, `maxFailureRate`, `failureWindow`, `minSampleSize`, and
  `maxIdleTime`, configurable via `TopicOptions` or `varde.topics.<name>.health.*` and surfaced in
  `VardeHealth.topicHealth()` / `VardeHealthIndicator`) and official Liquibase/Flyway schema
  packaging (`SchemaMigrator.FLYWAY_LOCATION`, `SchemaMigrator.LIQUIBASE_CHANGELOG`,
  `SchemaMigrator.scriptNames()`, and `io/github/khopland/varde/db/liquibase/varde-changelog.xml`).
- `varde-core`: `ExtensionContext.codecs()` and `transactionBinding()` expose the engine's codecs and
  transaction binding to companion modules, and `Task.revivedFrom()` names the dead letter a revived
  task came from.
- `varde-crypto`: `decryptingTaskHandler` hands a plain `TaskHandler` a decrypted `Task` view, and
  `sealingCodecs(subjectId, context)` encrypts other stored values (such as flow checkpoints) under a
  subject's key.

### Schema

- The core schema changed inside `V001__varde_schema.sql`, with no migration from 0.1.0 or from earlier
  unreleased builds: `SchemaMigrator` skips `V001` where it is already recorded, and Flyway and Liquibase report
  a changed checksum. On such a database `SINGULAR` claims fail with `column ss.epoch does not exist`. Drain the
  queue, drop Varde's schema and let this version create it again.

### Fixed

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
