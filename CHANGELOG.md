# Changelog

What changes in each release of Varde. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). Before 1.0, a minor version may break the API or the
schema; the release's section says what changed and what to do about it.

## [Unreleased]

## [0.5.0] - 2027-01-02

### Added

- `varde-tidemark`: helpers and Spring Boot 4 auto-configuration for using Varde with [Tidemark](https://github.com/khopland/tidemark)
  in the same Postgres database — `VardeFeedExtension` and page-batched `VardeFeedTasks` on `FeedContext`, `VardeTaskSink`
  and `VardeSignalSink` `TransactionalSink`s for `FeedSpec.to(...)` and published-feed relays, and `VardePublishedFeeds` for
  staging `PublishedFeed` appends onto Varde task completions via `TopicScope` or `VardePublishedFeeds.onCommit(task, feed)`.
  See [the guide](docs/tidemark.md).
- `TopicOptions.Builder.onDeadLetter(TopicRef)`: a follow-up task for each task that fails for good, pushed in the transaction that
  makes it a dead letter, whatever the reason. So an application can undo what came before, or tell someone, also when the nodes that
  ran the task kept dying. See [the guide](docs/tasks.md#when-a-task-fails-for-good). It is a stored setting, so raise
  `settingsVersion` with it. Nodes of Varde 0.4 push no follow-ups, so turn it on once they are gone if each one counts.
- `varde-spring-boot-starter`: the admin API can delete a topic, group dead letters by what went wrong, show the failed attempts
  of a task and export it, show the size of the indexes of the queue, and list, pause, resume and run schedules. Actions on dead
  letters take `errorSignature`, `deadAfter` and `deadBefore`, and reviving takes `ratePerSecond`, `burst` and `startAt`.
  `docs/admin-openapi.yaml` is now tested against the Java types of the requests and answers.
- `varde.task.commit.duration`, the time of the transaction that saves the outcome of a task, also on the Grafana dashboard.
- `varde-core`: added `RetryPolicy.Builder.giveUpAfter(Duration)` and `RetryPolicy.Builder.forever()` so builder-based
  policies can configure time-budgeted or unlimited retries without leaving the default `maxAttempts=5` cap in place.
- `varde-junit`: added `VardeAssert.isDown()` to assert `VardeHealth.Status.DOWN`.
- `varde-kotlin`: builders, drafts, `Retention`, `extendDeadline` and the clock of the tests take a `kotlin.time.Duration`, so
  `30.seconds` works. Pipelines have `suspendPrefetch`, `suspendWith`, `suspendWithEach` and `suspendDoEach` for `suspend` functions.
  `withHeader(key, value) { ... }` gives a header to every push in it.
- `varde-kotlin`: `Topic.TaskPusher.draft(...)` DSL extension for staging downstream drafts directly on a `TaskPusher`.
- `varde-ui`: the dashboard says so when something on a page could not be loaded, instead of showing "none" or old numbers.
  The rows of the tasks page open with the keyboard too.
- `varde-ui`: `GET /api/finished` and `GET /api/tasks` list the tasks of all topics.
- `varde.admin().checkDecode(scope, selector)` also checks queued and finished tasks, not just dead letters, on any node that
  knows the topic. So a small program with the classes of a new release can tell, before the deploy, which queued tasks the
  release could not read. See [the guide](docs/operations.md#check-payloads-before-a-deploy).
- `varde.admin().cluster().queuedTasks(state, afterTaskId, limit)` lists the queued tasks of all topics, the oldest first, from one
  query.
- `varde-ui`: exports of tasks are in the log `io.github.khopland.varde.ui.changes`, with who made them.
- `Decision.deadLetter(String reason)`, for when there is no exception.
- `noDelay()`, `noTtl()` and `noDebounce()` on `TaskDraft.Builder` and the drafts of a `Topic`, so that a `PushInterceptor`
  can take back what a draft asked for.
- `Varde.Builder.includeTopics(String...)` and `excludeTopics(String...)`.

### Changed

- **Breaking:** the 25 types that were nested in `VardeAdmin` are in the package `io.github.khopland.varde` itself, as
  `TaskSelector` already is: `VardeAdmin.NodeInfo` is `NodeInfo`, and so on. `VardeAdmin.Outcome` is
  now `TaskOutcome`. Change the imports; nothing else about them is different.
- **Breaking:** the settings `varde.metrics.queue-backoff-factor` and `varde.metrics.queue-max-refresh-interval` are gone, and
  `backoffFactor` and `maxRefreshInterval` of `VardeQueueMetrics.Builder` with them, as are `DEFAULT_BACKOFF_FACTOR` and
  `DEFAULT_MAX_REFRESH_INTERVAL` of `VardeQueueMetrics`. Queue gauges always do what the defaults did.
- `varde-concurrency` is [experimental](README.md#experimental-modules), with its settings and `VardeConcurrencyMetrics`: it may
  change in any release, also after 1.0.
- **Breaking:** `TransactionBinding.ActiveTransaction.rolledBackPartly()` is gone. A binding of your own, for a framework with
  savepoints, tells the actions of `afterCompletion` instead that their part of the transaction is undone. See
  [Other frameworks](docs/configuration.md#other-frameworks).
- **Breaking:** `VardeAdmin.checkDecode` takes a `SelectorScope` first, as `count`, `preview` and `query` do: the old
  `checkDecode(selector)` is `checkDecode(SelectorScope.DEAD_LETTER, selector)`. The admin API's
  `POST /topics/{topic}/dead-letters/decode-check` is now `POST /topics/{topic}/decode-check`, with a `scope` in the body, and
  checks 50 tasks unless `limit` says otherwise.
- **Breaking:** `varde-junit`: `TestTask` refuses what the engine refuses. `saveCursor`, `once`, `complete` and `onCommit` throw
  in a commit hook, `signal` throws for a signal of another topic (unless the task is on topic `test`, as one made without a topic
  is), and `once` throws for a blank step name, a step inside itself, and a type that no codec of `withCodecs` knows. Neither the
  name of a step nor a cursor may have the character 0. The result of a step is written and read back with those codecs, or
  the built-in ones for `String`, `byte[]` and the like, so a later call gets a copy of a `byte[]`.
- **Breaking:** `BatchInfo`, `AdminAction`, `Diagnostic`, `TaskEvent.Run`, `DeadLetterTask` and
  `CompletedTask` are classes and no longer records, so that they can get more fields after 1.0. The accessors are
  the same. Use their builders instead of `new`, and accessors instead of record patterns. Jackson writes the same JSON, but no
  longer reads it back into them, and a naming strategy no longer changes the names of their fields.
- **Breaking:** `code()` and `fromCode(...)` are gone from `Ordering`, `LaneBlocking`, `BatchInfo.State`,
  `PushResult.Status` and the enums of `VardeAdmin`. They were the numbers in Varde's own tables.
- **Breaking:** `Batches.pushAll` takes drafts with different payload types. A class of your own that implements `Batches` has to
  change its signature.
- **Breaking:** `varde-kotlin`: `Varde.draft`, `Varde.Pusher.draft`, `Topic.draft`, and `Topic.ConnectionPusher.draft`
  now use `TaskDraft.Builder<T>` as their DSL receiver instead of `Topic.DraftBuilder<T, R>`, fixing double-pushing (and
  self-merging) when calling `replace()`, `coalesce()`, or `coalesce(merge)` inside the block. Recompile Kotlin callers
  against this version; blocks that called `.push()` explicitly or declared lambdas typed as `Topic.DraftBuilder` must
  drop `.push()` / update their receiver type.
- **Breaking:** `varde-spring-boot-starter`: `GET /actuator/varde/{topic}` now returns
  `VardeActuatorEndpoint.RedactedTask` items under `deadLetters` without raw payloads, task headers, or exception
  messages, and the `preview` of its `dry-run` action has the same type. Use the Admin REST API or dashboard for payload and
  header inspection.
- **Breaking:** `varde-spring-boot-starter`: `VardeAdminController` now rejects non-positive `limit`, `limit > 500`
  (`> 1000` for `/tasks/{taskId}/lineage`), and `taskIds` / `pushRaw` batches exceeding `TaskSelector.MAX_LIMIT`
  (10,000) with HTTP `400 Bad Request`.
- **Breaking:** `varde-spring-boot-starter`: the admin API answers `400` to `errorContains`, `errorSignature`, `deadAfter` and
  `deadBefore` on the actions on queued tasks (`suspend`, `reschedule`, `cancel`, `run-now`, and `suspended/resume` for all but
  `errorContains`). It ignored those it did not know, and then acted on more tasks than the caller asked for. With `taskIds` it
  still ignores all filters, and acts on just those tasks.
- **Breaking:** `varde-spring-boot-starter`: `VardeAdminController.reviveDeadLetters` takes a `ReviveRequest` and returns a
  `ReviveResult`. Its answer over HTTP has `nextRunAt` beside `revived`. This matters only to code that calls or extends the
  controller.
- **Breaking:** `varde-spring-boot-starter`: `VardeDataSources` now fails fast with `IllegalStateException` when
  multiple `@VardeDataSource` beans are registered (even if one is `@Primary`) instead of silently falling back.
- **Breaking:** `varde-junit`: `VardeAssert.isDegraded()` now asserts `VardeHealth.Status.DEGRADED` specifically and no
  longer matches `VardeHealth.Status.DOWN` (use `VardeAssert.isDown()` for `DOWN`).
- `reviveWithPayload(taskId, contentType, payload)`, the admin API and the dashboard also refuse a payload that the topic's
  handler can't read on a node that has the handler but does not run it, such as a producer-only one.
- `varde-junit`: `TestTask.encoded(topic, codecs, ...)` uses the codec of the topic, and keeps the codecs for `once` and
  `signal`. Its commit hooks have the MDC and the headers of `TopicScope` from where they were registered.
  `ExtensionHarness.run` has the task in `TopicScope`, and `runBatch` retries the batch when the handler gives no decisions or
  one for another task.
- `toString()` of `ManualTask`, `DeadLetterTask`, `TaskSummary`, `TaskSelector`, `TaskEvent.Run` and `RecurringSchedule` shows
  the names of headers without their values, and nothing of the payload, so that logs don't get them. `ManualTask` and
  `DeadLetterTask` copy their payload.
- `varde-spring-boot-starter`: in `varde.mode=producer-only`, `vardeSchedulerLifecycle` no longer starts the recurring
  scheduler polling loop or prunes schedules when `varde.recurring.prune-unregistered=true` (while keeping the
  `VardeScheduler` bean available for inspection and dynamic schedule management). Deployments that previously relied
  on a `producer-only` node to fire recurring schedules must run `varde-recurring` on a worker node.

### Fixed

- A task could stay with a node that was alive but didn't run it, until the node stopped or happened to look for lost tasks. Later
  tasks of its key on a `SINGULAR` topic waited too. It took a broken connection or a failover:
  - a claim lost its connection, and Postgres committed it only after the node had looked for it, as when it waited for a lock
  - a failover lost a `task.complete()` while the handler went on
  - a claim lost its connection just as the node got a new id, or as another of its claims lost a race for a key
- One open transaction could stop much more than the task that it had locked, as `varde.signal` does:
  - If the node that ran the task died, no node made delayed tasks or retries ready, or took over from other dead nodes, until that
    transaction ended. A transaction that pushed to a batch could do the same when members of the batch expired.
  - If a node had lost track of its claim of the task, its heartbeat waited too. The node lost its lease, and what it ran was
    interrupted and ran again. After a failover that lost a topic, a push to that topic could do so as well.

  Only the locked task waits now.
- Housekeeping no longer looks up to 50 times a second for a due task that is locked, but once.
- The `onComplete` task of a batch came up to a minute late, not half a minute, if the node that does the housekeeping died right after
  the last task of the batch had finished.
- Retries and scheduled tasks no longer wait until housekeeping has cancelled the rest of a large batch whose canceller died: about 5
  seconds for each 100,000 tasks.
- A batch could complete without its `onComplete` task. It happened if the task's topic, which no running node handled, was deleted
  while the transaction that created the batch was still open. The deletion now waits for that transaction, and is then refused.
- A batch could wait for ever for tasks that were gone, if their topic was deleted while they were pushed into it from an open transaction,
  or from a producer that lost its connection just then. The deletion now waits for the push, and is then refused.
- After a failover that lost the commit in which a node had stored new [settings of a topic](docs/tasks.md#options), the old ones
  applied until a node started, and `varde.health()` said `DEGRADED`. The next heartbeat now stores them again.
- A cron schedule could fire twice for the same time, if a node that started registered it just as another node fired it.
- A cron schedule that was overdue when it was resumed in the dashboard could skip its next time. It happened if, before the scheduler
  had looked at it again, that time came and then a node started, or someone clicked **Run now** or **Resume**, or called `triggerNow`.
- `VardeAdmin.diagnose()` names the session whose transaction keeps Postgres from cleaning up, when its database user may not see
  what others do. It could name one that had only taken a snapshot since. And it no longer blames Postgres's own
  autovacuum, whose launcher it could take for a standby, while another transaction was open for long.
- A [signal](docs/long-tasks.md#wait-for-a-signal) was lost if it came before an attempt whose handler returned `Decision.waitFor`
  without calling `task.signal` first, and the task waited until the timeout. Now the handler runs again at once. If it still doesn't
  look at the signal, the attempt fails with a message that says so, and is retried as usual. A handler that looks in its own tables
  when a signal wakes it works as before.
- A dead letter that was revived with a new payload kept the signals of the old one, so the handler could take an old payment for a
  new one, or an old timeout, after which `varde.signal` no longer reached it. It now starts without any.
- A task could not commit, and became a dead letter in the end, if it replaced the last waiting task of its batch and then pushed a
  follow-up into the batch on another topic. The batch was completed in between.
- After a failover to a standby that lacked the last commits, a new batch could get the id of one that was lost, and whoever had
  opened the lost one pushed into, sealed or cancelled the new one. The ids of batches are now large numbers that don't come back.
  They still grow, and fit in the numbers of JavaScript.
- A follow-up task was lost if `task.saveCursor` had written it in the handler's transaction, and that went back to an earlier
  savepoint before it committed. Spring does so when a nested transaction (`PROPAGATION_NESTED`) rolls back. The follow-ups and
  `task.onCommit` hooks now wait again for the next save or the task's success.
- After a failover or a crash of Postgres that lost a claim, the first attempt could still save and finish a task that its node had
  claimed again, if its handler had caught the interrupt. The task then succeeded with work missing, or done twice. What the first
  attempt does with `task.saveCursor`, `task.once` and `task.complete()` is now refused, as it is when another node has the task.
- Commit hooks and follow-up tasks were done twice if the connection broke just as `task.saveCursor` was committed, and the handler
  caught the exception and went on. Such an attempt can now save no more, and its success counts as a failed attempt. The next one starts
  from what the database has. This also holds for a `@Transactional` method. A `TransactionBinding` of your own says so with the
  new `ActiveTransaction.isOutcomeUnknown()`: see [Other frameworks](docs/configuration.md#other-frameworks).
- With two Spring transaction managers, a task could stay marked as running on a healthy node and never run again. It took a
  `task.complete()` inside a transaction of the other manager, itself inside one on Varde's database that then rolled back. What
  `task.saveCursor` had written there was lost likewise, with its hooks and follow-up tasks. Varde now waits for the transaction that
  it has written in. A push from there is also announced once that one commits, and not before. This needs
  `SpringTransactionBinding.watch(...)` for a manager that is not a Spring bean.
- A cursor or `task.complete()` could be saved without its commit hooks and follow-up tasks. It took two threads of a handler that
  saved at the same time, one of which went back to a savepoint, and a hook whose exception the handler then caught.
- After a `task.complete()` that a savepoint had undone, observers and metrics counted the task as completed, and then it ran
  again. It is now a failed attempt, as after a full rollback. A step of `task.once` that a savepoint undid can run again in the
  same transaction, and a push that one undid no longer counts as pushed.
- What a `task.onCommit` hook pushed in a `task.saveCursor` was pushed twice if the handler's transaction rolled back.
- A hook or follow-up task was lost if one thread of a handler saved a cursor while the transaction in which another thread had
  saved one rolled back.
- An extension whose `onConcurrencyOverrideChanged` listener failed with a `LinkageError`, such as a missing class, ended the
  heartbeats of its node. The node then lost its lease and ran nothing until it was restarted. The failure is now logged like
  any other. The same goes for the timers of `PoolBackpressure` and `AdaptiveConcurrency`, which had stopped just as quietly, and
  for a `backpressureOn` predicate, whose `LinkageError` had replaced what the handler returned.
- With HikariCP, a node could stand still for good and still look healthy: heartbeats went on, so no other node took its tasks. It
  happened on one or two CPUs, when threads were interrupted, as by a timeout, while they gave a connection back. HikariCP then keeps
  all virtual threads from running. Varde now notices, ends it within a second or two, and logs a warning.
- A duration too long to count, such as `Duration.ofSeconds(Long.MAX_VALUE)`, means "no limit" in the options of `Varde`, topics and
  retries. As `executionTimeout` it kept a topic's tasks from running, as `shutdownDrainTimeout` it made the shutdown stop at once
  and halfway, and others kept the node from starting.
- A `Retention` of millions of days, as a way to keep finished tasks for ever, kept every topic from being purged. More days than
  the database can store are refused with a message that says so.
- `varde-core`: tasks claimed while a batch cancellation is in flight now expose `task.isCancelRequested()` immediately
  from the claim instead of waiting for the next heartbeat, and housekeeping now finishes cancelling waiting members of
  cancelled batches if the cancelling node crashed before `finishCancel()` drained them.
- `varde-core`: `NodeLease.heartbeat()` and `isFenced()` now synchronize lease-renewal and silence-fencing transitions
  atomically so a concurrent worker check cannot leave a freshly renewed node fenced or unhealthy, and
  `NodeLease.register()` retries on `23505` if a random node ID collides.
- `varde-core`: batch pushes now undo their `task_batch` increment before retrying when a topic is deleted between
  `BATCH_JOIN` and `PUSH`, preventing double-counted `total_count`/`pending_count` in both standalone and caller-owned
  transactions without adding round trips to the hot path.
- `varde-core`: `task.once(...)` now merges committed steps plus the current step atomically in Postgres, isolates
  uncommitted caller-transaction steps per thread (refusing concurrent execution of the same uncommitted step on another
  thread), and respects partial savepoint rollbacks.
- `varde-core`: capped crash-loop `lease_requeues` dead-lettering at 100 so `RetryPolicy.FOREVER` (or high
  `maxAttempts`) still dead-letters crash loops instead of overflowing `smallint`; ordered `task/copy.sql`'s batch
  rejoin updates by `batch_id`; and forced shutdown now interrupts per-task virtual threads at most once without
  double-interrupting slot-thread handlers or interrupting post-handler `ClaimContext` work.
- `varde-concurrency`: `AdaptiveConcurrency.isDefaultBackpressureCause` now recognizes transient PostgreSQL/JDBC
  SQLStates (`08*`, `40001`, `40P01`, `53200`, `53300`, `53400`, `55P03`, `57014`, `57P01`, `57P02`, `57P03`), and
  clearing a runtime `globalMax` override now stops the background cluster-refresh executor when no topic needs it.
- `varde-ui`: the tasks page and the overview ask the server once for the tasks of all topics, not once for each topic.
- Hooks given to `task.onCommit` have the MDC, the trace and the headers of `TopicScope` from where they were registered. Their
  logs and statements belonged to no trace.
- What `TopicScope.capture()` captured without headers runs without headers. It had those of the thread that ran it.
- The alert `VardeDeadLetters` also sees the first dead letters of a new topic. It missed them if there was no sample of the
  topic from 15 minutes before.
- A schema script that has to wait for a table gives up after two seconds (twice the server's `deadlock_timeout`) and tries again
  after a second, for a minute and a half. Pushes and claims that came after it waited behind it, for as long as the other
  transaction took. Only one node tries at a time.
- Retries and scheduled tasks no longer wait until housekeeping has purged everything there is to purge.
- `deadLetterGroups()` no longer sorts all dead letters: 0.1 instead of 0.7 seconds for a million. The sample of a group is the
  task that was pushed last, not the one that died last.
- The error for the settings of a producer-only topic no longer advises an option that topics don't have.
- `varde-ratelimit`: deleting topic `mail` no longer refills the bucket of a topic such as `eu:mail`.
- With Jackson, a `TopicRef<String>` reads tasks that were pushed as plain text before the application had Jackson. They
  became dead letters.
- `varde-core`: topic realignment after an `ordering` or `replaceable` change now locks rows before computing updated
  columns directly from the locked row instead of a self-join, preventing `READ COMMITTED` races from corrupting `stage`
  or `lane_slot`, preserving `lane_slot` on running `SINGULAR` tasks and paced revived dead letters without colliding on
  `run_queue_lane_uq` when `lane_key` changes, and paging follow-up housekeeping sweeps in bounded `SKIP LOCKED` batches.
- `varde-core`: `FifoCursor` no longer gets permanently stuck in a lower-priority band after claiming a negative-priority
  task, and now tracks sustained higher-priority bursts without rescanning from the front of the index.
- `varde-core`: deduplicated pushes now retry unresolved keys atomically when a conflicting active task finishes between
  insert and resolution, instead of returning `taskId = 0` or failing with a spurious deleted-topic error. Multi-key
  deduplicated `pushAll` batches now run in an explicit transaction so retries cannot commit a partial batch.
- `varde-spring-boot-starter`: lowered `VardeLifecycle`, `vardeSchedulerLifecycle`, and `vardeUiLifecycle` phases below
  Spring Boot 4's web server startup and graceful shutdown phases, so Varde starts before HTTP traffic is accepted and
  stays open while in-flight HTTP requests drain.
- `varde-spring-boot-starter`: setting `varde.metrics.queue-gauges-enabled=false` now disables only `VardeQueueMetrics`
  and leaves `VardeRateLimitMetrics` and `VardeConcurrencyMetrics` active; setting `varde.enabled=false` now also
  suppresses `VardeConcurrencyAutoConfiguration` and its metric binders.
- `varde-spring-boot-starter` & `varde-ui`: embedded `VardeUi` now rewrites asset URLs and `varde-base-path` for
  non-empty `server.servlet.context-path` (with HTML escaping and protocol-relative prefix rejection), injects Spring
  Security `<meta name="_csrf">` / `<meta name="_csrf_header">` tokens (with `Cache-Control: no-store` and GraalVM
  native-image reflection hints) and handles default session CSRF, `csrf.spa()`, and cookie CSRF cleanly in the
  dashboard client, validates `Origin` and `Sec-Fetch-Site` on embedded `POST` mutations (respecting forwarded servlet
  scheme/host/port), hardens CSP (`base-uri 'self'; form-action 'self'; object-src 'none'`), and sanitizes control
  characters and Unicode line separators in `io.github.khopland.varde.ui.changes` audit logs.
- `varde-spring-boot-starter`: `VardeHeartbeatPoolAutoConfiguration` now backs off when a custom `Varde` bean is
  defined and preserves Hikari pool lifecycle/timeout/validation/metrics settings (defaulting transaction isolation to
  `TRANSACTION_READ_COMMITTED`); `VardeHealthAutoConfiguration` honors `@ConditionalOnEnabledHealthIndicator("varde")`;
  `VardeAdminAutoConfiguration` honors Spring Boot 4's `management.endpoint.varde.access=none` and
  `management.endpoints.access.default=none`; `VardeAutoConfiguration.resolveTimings` uses relaxed binding; and
  `VardeInfoContributor` reports `ratelimit` and `pipeline` in `modules`.
- `varde-micrometer`: `varde.heartbeat.duration` timers are now registered lazily on the first heartbeat instead of in the
  observer constructor, preventing `VardeNoHeartbeats` from alerting permanently on `producer-only` nodes while keeping
  both `alive="true"` and `alive="false"` registered on worker nodes from the first heartbeat.
- `varde-ratelimit`: `RateLimit.diagnostics()` now reports locally projected token estimates (`~N/M tokens`, or `unknown`
  when Postgres is unreachable or no snapshot has been observed) instead of querying Postgres on every health check.
- `varde-pipeline`: `PipelineRuntime.concurrently(...)` now captures and propagates `TopicScope`, SLF4J MDC, and
  observer context into virtual threads spawned by `parallel(...)`, `withEachConcurrent(...)`, and `doEachConcurrent(...)`.
- `varde-kotlin`: `Task.once` now supports nullable result types (`R?`) and `Unit` side-effect-only actions (without
  requiring a `PayloadCodec<Unit>`), and `TypeRef<T>` permits `@Nullable` type arguments.

### Schema

- `V006__varde_batch_cancelled_idx.sql` (`varde-core`, `needs = 1`): adds partial index `task_batch_cancelled_idx` on
  `varde.task_batch (batch_id) WHERE state = 3` so housekeeping finds cancelled batches without scanning completed ones.
  Compatible with 0.4.0 nodes running side by side.

## [0.4.0] - 2026-12-31

Varde is a task queue and nothing else now. Workflows and most add-ons are gone, and the feeds are a library of their own.
What is left has one way to name a topic, waits for signals, finishes tasks in your own transaction, and costs the
database much less when many nodes run.

**Upgrading from 0.3 takes work.** Varde 0.4 can't read the tables of 0.3 and refuses to start on them (`VRD-E105`), and
most code that names a topic changes:

1. Let 0.3 finish its tasks, and its workflow runs if you have any. Then move the tables of feeds that you want to keep,
   and drop the schema or give 0.4 another one. [Upgrading](docs/configuration.md#upgrading) has the steps, also for
   Flyway and Liquibase.
2. Change the code as the table says. The sections below have the rest, marked **Breaking**.

| 0.3 | 0.4 |
|---|---|
| `interface OrdersTopic extends TopicSpec<Order>`, `@VardeName("orders")` | `static final TopicRef<Order> ORDERS = TopicRef.of("orders", Order.class)` |
| `varde.push(OrdersHandler.class, id, order)`, and all else that took a class | `varde.push(ORDERS, id, order)` |
| A handler is named after its class | It implements `TopicRef<Order> topic()` |
| `KeyTopicSpec`, `KeyTopicHandler` | `TopicRef.keyOnly("recalculate")`, `TopicHandler<Void>` |
| `TopicHandlers.of(...)`, `TopicHandler.forTopic(...)`, `@VardeTask` methods | `builder.topic(ORDERS, task -> ...)`, in Spring in a `VardeConfigurer` bean |
| `new RetryPolicy(...)`, `new TopicOptions(...)` and other records | Their builders and factory methods |
| `VardeAdmin.Selector` | `TaskSelector` |
| `BatchContext`, `BatchSender` | `ClaimContext`, `ClaimSender`, in `varde.extension` |
| `Pipeline`, `PipelineHandler` in `varde-core` | The same in the module `varde-pipeline`, package `varde.pipeline` |
| `varde-resilience` | `varde-ratelimit`, with only `RateLimit` |
| `admin.topic(...).setRateLimit(...)` | `RateLimitAdmin.of(varde).set(...)` |
| `varde.processing.enabled=false`, `.include`, `.exclude` | `varde.mode=producer-only`, `varde.worker.include-topics`, `.exclude-topics` |
| `varde.mdc-headers` | `varde.headers.propagate` and `varde.headers.mdc`, with `TopicScope.callWithHeader(...)` where work comes in |
| `varde.ui.bearer-token`, `varde.ui.viewer-token` | Your application's own login, with a `VardeUiUserResolver` |

A 0.3 topic without `@VardeName` was named after its class, such as `order-fulfillment` for `OrderFulfillmentHandler`. Use
the same name in its `TopicRef` if your `varde.topics.*` properties, dashboards or alerts go by it.

### Added

**Tasks**

- A task can wait for a signal, such as a payment or an approval. `Decision.waitFor(signal, timeout)` puts it aside,
  `varde.signal(signal, identifier, value)` gets it going again, in your own transaction, and `task.signal(signal)` tells
  the handler whether the signal has come, has not, or never will because the timeout has passed. A signal that comes
  first is kept. The topic has to be `replaceable`. Metrics count such an attempt with the outcome `waiting`. See [wait
  for a signal](docs/long-tasks.md#wait-for-a-signal).
- `task.complete()` finishes the task in the transaction that the handler has open, such as that of a `@Transactional`
  method. So what a handler writes with JPA happens once, together with the task's outcome, hooks and follow-up tasks. See
  [finish in your own transaction](docs/tasks.md#finish-in-your-own-transaction).
- `task.once("charge", String.class, () -> ...)` saves the result of a call with the task, so that a retry or a revive
  doesn't make the call again. See [steps that run once](docs/long-tasks.md#steps-that-run-once).
- A long task can go on where it stopped. `task.saveCursor(...)` saves how far it has come, in one transaction with the
  `task.onCommit` hooks and follow-up tasks staged so far, or in the transaction that is open. The next attempt finds it
  with `task.cursor()`. `task.isShuttingDown()` tells a handler that its node stops, so that another node can go on. See
  [long tasks](docs/long-tasks.md#long-tasks).
- `draft.debounce(quietPeriod, maxWait)` runs a task once a burst of pushes for its identifier has gone quiet, and after
  `maxWait` at the latest. See [pushing](docs/tasks.md#pushing).
- `varde.coalesce(topic, id, payload, merge)` and `draft.coalesce(merge)` merge the payload with that of the task that
  waits, rather than replace it. See [pushing](docs/tasks.md#pushing).
- Headers that follow the work: `HeaderKey` gives a header a type, and those named in
  `Varde.Builder.propagateHeaders(...)` or `varde.headers.propagate` go from a task to its follow-up tasks. They can be in
  the MDC too (`varde.headers.mdc`). `TopicScope.callWithHeader(...)` sets one where work comes in. See [headers that
  follow the work](docs/tasks.md#headers-that-follow-the-work).
- `TopicScope.capture()` gives the threads of a handler its task, MDC and trace, for a `StructuredTaskScope` or an
  executor. See [several threads in one handler](docs/long-tasks.md#several-threads-in-one-handler).
- Batches can have a key of your own, unique among those that are open or sealed: `key(...)`, `openOrGet()`,
  `findByKey(...)` and `cancelByKey(...)`, also at `/varde/admin/batches/by-key/{key}`. See
  [batches](docs/tasks.md#batches).
- `Task.requirePayload()` returns the payload, or throws if there is none. `Varde.draft(topic, ...)` is short for
  `varde.topic(topic).draft(...)`, and `varde.on(connection)` has `push`, `replace`, `coalesce` and `draft` too.
- A breakpoint no longer loses the task. It also stopped the heartbeats, so after 30 seconds the handler was interrupted
  and the task started over. When a debugger started the JVM, the lease is now five minutes and handlers have a day. What
  you have set yourself still applies, and `varde.debugging=false` turns it off. See
  [breakpoints](docs/long-tasks.md#breakpoints).

**Less load on the database**

- New topic option `batchWait` (`batch-wait` in Spring), off by default: how long a task may wait for others, so that one
  call to the database handles more of them. A task with a `priority` above 0 doesn't wait. With 12 workers and a wait of
  a second, Postgres used about half the CPU. See [tasks that can wait](docs/tasks.md#options).
- `varde-concurrency`, a new module. `AdaptiveConcurrency` runs fewer tasks at once while the service they call is
  overloaded, and more when it copes. `PoolBackpressure` holds back tasks before they use up the connection pool that they
  share with your web requests. Both are off until you turn them on (`varde.concurrency.*`, `varde.pool-backpressure.*`),
  and have meters. See [adaptive concurrency](docs/concurrency.md).
- A guide to [what it costs on Kubernetes and Azure](docs/database.md#what-it-costs-on-kubernetes-and-azure), and one to
  [high-volume retention](docs/database.md#high-volume-retention-and-maintenance).

**Operations**

- Change how many tasks of a topic run at once without a deploy, on each node, on all nodes together, or for each claim:
  `admin.topic(...).setConcurrency(s -> s.perNode(40).globalMax(120).batchSize(20))`, the dashboard's Topics page,
  `/varde/admin/concurrency/{topic}` and the Actuator actions `concurrency` and `clear-concurrency`. Running nodes follow
  within a heartbeat. See [change the concurrency](docs/operations.md#change-the-concurrency).
- Dead letters are grouped by cause: `TopicAdmin.deadLetterGroups(...)`, `TaskSelector.Builder.errorSignature(...)`, and
  **Failure Groups** on the dashboard's Tasks page. `ReviveOptions.atRate(...)` revives them slowly. See [dead letters by
  cause](docs/operations.md#dead-letters-by-cause-and-reviving-them-slowly).
- `VardeAdmin.exportTask(id)`, or **Export repro** in the dashboard, writes a task with its payload, headers, saved steps
  and errors as JSON, and `TestTask.fromExport(...)` or `VardeTester.seedExport(...)` runs it again in a test.
  `ExportOptions` leaves out what must not leave production. See [a task from
  production](docs/testing.md#a-task-from-production).
- Errors in the set-up, payloads that can't be read, `health()` and `diagnose()` have a stable code, such as `VRD-E201`,
  show what differs, and say how to fix it. See [diagnostic codes](docs/operations.md#diagnostic-codes).
- The [Admin HTTP API](docs/admin-api.md) has a reference and an OpenAPI 3.1 specification.
- `/actuator/varde` also has the schema, the mode, totals, the dashboard's address and schedules, and `/actuator/info`
  tells which version, topics and modules run.
- **Run now** on the dashboard's Schedules page pushes a schedule's task at once.

**Schedules**

- `Task.scheduledFor()` is the time in its schedule that a task is for, also when it runs late, is retried or is revived.
  See [recurring schedules](docs/schedules.md#recurring-schedules-varde-recurring).
- `CronExpression.nextAfter(ZonedDateTime)`, and a guide to [schedules that users
  set](docs/schedules.md#dynamic-and-per-tenant-schedules).

**Spring, Kotlin and other frameworks**

- `VardeCommitHooks.jdbcClient(...)` and the bean `VardeCommitTransaction` let Spring JDBC and Spring Data JDBC write in
  the transaction that completes a task. `VardeCommitTransaction` refuses JPA, which would write in a transaction of its
  own. See [follow-up tasks](docs/tasks.md#follow-up-tasks) and [JPA](docs/tasks.md#spring-data-jpa-and-hibernate).
- With Spring Boot DevTools, nodes stop and start fast (`varde.devtools.fast-lifecycle`), and the dashboard is on and logs
  its address.
- IDEs suggest values for the `varde.*` properties, and say what replaces those that are gone.
- `VardeUi` runs the dashboard inside any HTTP framework. See [the dashboard](docs/dashboard.md#dashboard-varde-ui).
- Varde without Spring got easier, such as in Quarkus. The jars bring the GraalVM metadata for what Varde itself needs,
  Varde knows the connection pool Agroal as it knows HikariCP, and the guide has a `TransactionBinding` for JTA. See
  [other frameworks](docs/configuration.md#other-frameworks).
- `SchemaMigrator.scripts(schema)` and the Liquibase property `varde.schema` install Varde's tables in a schema of another
  name with Flyway or Liquibase. See [schema migration](docs/configuration.md#schema-migration).
- `ExtensionContext.poolUsage()` tells an extension how busy the connection pool is, and `TopicScope.afterCompletion(...)`
  tells a commit hook how its transaction ended.

**Tests (`varde-junit`)**

- `VardeTester.assertSurvivesEveryCrash` runs a task once for each place where its node could die, and names the ones that
  it does not survive. `withChaos` runs a test with duplicates, lost leases, late starts and JDBC errors, and prints the
  seed that repeats them. See [crashes](docs/testing.md#crashes) and [chaos](docs/testing.md#chaos).
- `VardeAssertions.assertThat(...)` has AssertJ assertions for topics, tasks, batches, lineage, `TestTask` and `Decision`,
  which show the state of the queue when they fail. See [AssertJ assertions](docs/testing.md#fluent-assertj-assertions).
- `TestTask.run(handler)` runs a handler as the engine does, so that `Decision.next(...)` works. `TestTask` also has
  `withCursor`, `withOnce`, `withSignal`, `withTimedOut`, `withScheduledFor`, `requestShutdown` and `isCompleted`.

### Changed

- **A new task wakes one node instead of all.** With 24 workers and 200 tasks a second, Postgres used 62% less CPU; with
  one worker it used about 15% more. A node that has no room passes the task on. If the node was just killed, another one
  finds the task a second or two later.
- One node, the leader, makes due tasks ready, takes over from nodes that died and cleans up. Before, every node did so at
  the same moment. The others look a second or two later, so nothing depends on the leader.
- `FIFO` topics take about 25% fewer buffers and 22% fewer round trips to drain, and a task that ends no longer looks for
  the next one if its node knows that there is none.
- `listeningPollInterval` is 15 seconds by default instead of 2. It is how long a task may wait that no node was told of,
  such as one that you insert with plain SQL.
- A producer-only node has no heartbeat pool any more, which held two connections, and asks for the time once a minute
  instead of every 5 seconds.
- **Breaking:** under Spring, one node asks the database for the queue and index gauges, and those of the others are `NaN`
  instead of the same values once more. `max`, as in the dashboard and alerts that come with Varde, passes over them;
  `sum` and `avg` do not. `varde.metrics.queue-gauges-leader-only=false` brings back the old way. The gauges of indexes
  are refreshed every 5 minutes instead of every 10 seconds (`varde.metrics.index-refresh-interval`).
- **Breaking:** `TopicRef<T>` is the only way to name a topic. `TopicSpec`, `KeyTopicSpec`, `KeyHandler`,
  `KeyTopicHandler`, `TopicHandlers`, `@VardeName`, `@VardeTask`, `SpecResolver` and every method that took a topic's
  class are gone, as are the overloads that took a `Topic` on `Task` and `VardeTester`. `TopicHandler` and
  `BatchTopicHandler` are no longer functional interfaces, since they have a method `topic()`.
- **Breaking:** `TopicOptions`, `TaskDraft`, `RetryPolicy`, `Retention`, `VardeHealth`, `Diagnosis.Finding`,
  `RecurringSchedule`, and `ManualTask`, `QueuedTask`, `AttemptError`, `TopicInfo`, `TopicQueueSnapshot`, `TaskSummary`
  and `NodeInfo` of `VardeAdmin` are classes and no longer records, so that they can grow. Accessors, factory methods and
  JSON are the same. Use a builder or a factory method instead of `new`, and accessors instead of record patterns.
- **Breaking:** pipelines moved to the module `varde-pipeline`, and `BatchContext`, `BatchContextRegistration` and
  `BatchSender` became `ClaimContext`, `ClaimContextRegistration` and `ClaimSender` in
  `io.github.khopland.varde.extension`. So `Varde.Builder.batchContext(...)` and `TopicExtension.batchContext(...)` are
  called `claimContext(...)`.
- **Breaking:** `varde-resilience` is called `varde-ratelimit` (package `io.github.khopland.varde.ratelimit`), and limits
  that are set while nodes run have moved from `VardeAdmin` to its `RateLimitAdmin`. The meters are
  `varde.rate_limit.deferred` and `varde.rate_limit.permits`, from `VardeRateLimitMetrics`. The Actuator endpoint no
  longer sets or clears rate limits: use `/varde/admin/rate-limits/{topic}` or the dashboard. `VardeAdmin.history()` no
  longer has them.
- **Breaking:** in a Spring MVC application, the dashboard is part of it, at `/varde` (`varde.ui.path`), and no longer on
  port 8085. Your application's own login protects it. Without DevTools, it refuses to start unless there is a
  `VardeUiUserResolver` bean or Spring Security. `varde.ui.standalone=true` keeps the server of its own, and applications
  without Spring MVC still have that. See [the dashboard](docs/dashboard.md#dashboard-varde-ui).
- **Breaking:** `varde-kotlin` is written anew for `TopicRef`: `topicRef<Order>("orders")` and `signalRef`, `suspend`
  handlers, and builders for the engine, options, drafts, pipelines and tests. See [Kotlin](docs/kotlin.md).
- **Breaking:** `Decision.WaitFor` and `TaskEvent.Waiting` are new, so a `switch` over `Decision` or `TaskEvent` without a
  `default` needs a case for them. Classes of your own that implement `Varde`, `Varde.Pusher` or the admin interfaces have
  more methods to implement.
- **Breaking:** `TopicQueueSnapshot.oldestReadyAt` and the meter `varde.queue.oldest.ready.seconds` count from when a task
  became due, and not from when it was pushed. A task that had been delayed for a day looked like a backlog of a day once
  it was due.
- **Breaking:** `TopicQueueSnapshot.failing` and `oldestFailingAt`, and the meters `varde.queue.failing` and
  `varde.queue.oldest.failing.seconds`, leave out dead letters, which have a count of their own. The alert
  `VardeTasksKeepFailing` stayed on for as long as a topic had an old dead letter.
- **Breaking:** mistakes that were silently ignored now fail:
  - `task.push(...)` and `task.onCommit(...)` throw in a thread that is still running when its handler has returned. Wait
    for the threads of a handler before it returns.
  - `task.onCommit(...)` throws inside a commit hook, also in a `TestTask`. Such a hook never ran.
  - A `BatchHandler`, or a step that a pipeline adds with `with(...)`, that returns a decision for a task that is not in
    the batch fails the batch.
  - `VardeTester.drain` throws if there is no such topic.
- The schema is checked for Postgres 15 or later (`VRD-E102`) and for the rights to create it (`VRD-E106`).
- Nodes and topics have random ids: `node 1483920577` rather than `node 12`. `ClusterAdmin.nodes()` and the dashboard
  still list the newest nodes first.
- [`examples/shop`](examples/shop) was a workflow and is now three topics.

### Removed

- **Breaking:** `varde-workflow`, and all that the other modules had for it: `VardeWorkflow*`, `varde.workflow.*`
  properties and meters, the dashboard's Flows page and `/varde/admin/flows`. Nothing goes on with runs that are under way
  when you upgrade. Instead, let each step be a task that [pushes the next one](docs/tasks.md#follow-up-tasks), use
  [`task.once`](docs/long-tasks.md#steps-that-run-once) in a handler that calls a few systems, and [wait for
  signals](docs/long-tasks.md#wait-for-a-signal). For long processes with many steps, use a workflow engine; see [the
  comparison](docs/comparison.md).
- **Breaking:** the feeds, which are a library of their own now, [Tidemark](https://github.com/khopland/tidemark), with or
  without Varde. Gone are `varde-feed`, `varde-feed-web`, `-kafka`, `-rabbitmq`, `-sqs` and `-test`, and all that the
  other modules had for them.
  - Tidemark can go on with the feeds you have, with their positions and events, if you [move their
    tables](docs/configuration.md#upgrading) first. It has web and Kafka sources, but not those for RabbitMQ and SQS, and
    nothing yet for Spring, Micrometer or the dashboard. Its guide says [what to
    change](https://github.com/khopland/tidemark/blob/main/docs/feeds.md#coming-from-varde).
  - Tasks and feeds still commit together, through the JDBC connection. See [Tidemark with
    Varde](https://github.com/khopland/tidemark/blob/main/docs/feeds.md#with-varde).
- **Breaking:** `CircuitBreaker`, `PrioritizingTaskLimiter` and `DeadLetterGuard` of `varde-resilience`, with their
  meters. All three were built on `TopicExtension`, so you can take over their code or write [your
  own](docs/extensions.md).
- **Breaking:** `DeadLetterAutoRevive` and `varde.*.dead-letter-auto-revive.*`. Give the topic a `RetryPolicy` with more
  attempts or a longer delay, or revive its dead letters when the cause is fixed.
- **Breaking:** `TopicHealthPolicy`, `varde.defaults.health.*`, `varde.topics.<name>.health.*`, and the `IssueKind`s that
  came from them. Use alerts on the metrics instead, such as those in [`monitoring`](monitoring/prometheus-alerts.yml).
  `maxTotalQueueSize` stays.
- **Breaking:** `varde-opentelemetry`. `varde-micrometer` traces with `ObservationVardeObserver`, which Micrometer Tracing
  can send to OpenTelemetry.
- **Breaking:** the properties `varde.processing.*`, `varde.mdc-headers`, `varde.ui.bearer-token` and
  `varde.ui.viewer-token`, and `Varde.Builder.processingEnabled(...)` and `VardeObserver.mdc(...)`. The table above says
  what to use.
- **Breaking:** `VardeAdmin.ActiveTaskInfo`; `activeTasks(...)` returns `QueuedTask`s. In the starter, the request types
  inside `VardeAdminController` are gone, and `VardeProperties.TopicOverride` is `VardeTopicProperties`.
- **Breaking:** `VardeTester.wipeTables`. Run a `TRUNCATE` of your own.

### Fixed

- A failover to an asynchronous standby no longer mixes up nodes or topics that were registered just before it. Their ids
  came from a sequence, which went back too, so two nodes could go on under one id, and tasks could run in the handler of
  another topic.
- A task whose commit did not take, for example after a failover, always runs again. It could stay marked as running until
  the node stopped or lost its lease.
- `FAIR` topics: a steady stream of prioritized tasks no longer keeps all other keys from their turn.
- A delayed task that a producer-only node pushed, or that its dashboard rescheduled, ran up to half a minute late.
- A node that stops still tells the other nodes about what it pushed last. Those tasks could wait for the next poll.
- A node whose shutdown is interrupted still gives up its lease at once.
- A `PushInterceptor` for a topic that something was pushed to before `start()` gets the topic's options.
- `TopicAdmin.delete()` could report too few deleted tasks when another node started at the same moment. The count is now
  right for a topic with up to 5,000 finished tasks.
- After a failed look for new tasks, a node keeps its pause of a second before the next one.
- `varde-recurring`: with Spring, the scheduler starts only when all schedules are registered and those without a bean are
  pruned, so a schedule that the new release lacks doesn't fire once more. While the database is away, it logs one
  warning, and not one a second.
- `varde-ui`:
  - A bulk action also keeps to the identifier typed in the search field. It took every task of the topic and state.
  - **Edit & revive** no longer changes large numbers in a payload, such as ids with 17 digits, and refuses payloads that
    are not text, which it would have damaged.
  - The overview's charts show the queue since the page was opened. They mixed the topics' latest snapshots. With all
    topics chosen, the Tasks page lists the latest failures first.
  - A topic with a rate limit in code says "From code" rather than "Unlimited", and deleting a topic asks first.
  - Links with a number as topic or identifier work, a rate limit over too long a period is refused with a reason, and
    errors are logged with their cause.
  - The Schedules page says so when it shows only the first 500.
- `varde-junit`: the embedded Postgres is always the test run's own. When another run beside it took the same port first,
  both used one server, and the tests lost it as soon as the other run was done.
- `varde-junit`: `drain` and `awaitIdle` no longer time out where a look at the database takes more than 10 ms, such as
  without a connection pool, and `awaitIdle` waits until everything that runs is committed.

### Schema

- `V001__varde_schema.sql` (core) and `V005__varde_ratelimit.sql` are new, and can't run on the tables of 0.3.
  `V002__varde_recurring.sql` is as it was, and those of feeds and workflows are gone.
- `varde.topic` has a column `concurrency`, `varde.task_batch` a key, and dead letters an `error_signature`. Limits that
  are set while nodes run are in `varde.rate_limit_override`.
- From 0.4.0 on, a release works with the tables of the release before it, and the two can run side by side.

## [0.3.0] - 2026-12-25

The core's schema and engine are rewritten: 7 tables instead of 11, about half the code, and much less work per task. So
are the feed modules: 3 tables instead of 6, a bit over half the code, and pages that are read many times faster.
**Varde 0.3 cannot read the tables of an older version** and refuses to start on them. Let the old version finish its
tasks first, then drop the schema or give this version another schema name. See
[configuration](docs/configuration.md#schema-migration).

`varde-workflow` is rewritten too: one table instead of four, half the code, and a fraction of the database work per run. Its
API is smaller, and the sections below say what replaces what is gone.

### Added

- Cron expressions take names of months and days (`0 7 * * MON-FRI`) and `@hourly`, `@daily`, `@midnight`, `@weekly`,
  `@monthly`, `@yearly` and `@annually`. The error for one with seconds in front, or with `?`, says what to write instead.
- `TestTask.withBatchSummary(...)`, `withBatchId(...)` and `withRevivedFrom(...)`, to test a batch's `onComplete` handler
  and handlers of revived tasks without a database.
- `POST /varde/admin/topics/{topic}/reschedule` takes `taskIds`, `createdAfter` and `createdBefore`, like the other actions.
- `VardeTester.assertIdempotent(topic, identifier, payload, check)` pushes a task, crashes it just before its first commit,
  delivers it again with the same `idempotencyKey`, and then runs your check of its effects, which fails if the handler or
  its `onCommit` hooks did something twice. `runWithSimulatedCrashBeforeCommit(...)` does the same without the check. See
  [testing](docs/testing.md#crashes).
- `@VardeTask(Topic.class)` makes a method of a Spring bean the handler of a topic, taking the payload, the `Task`, both or
  neither, and `@VardeScheduled(cron = ..., fixedRate = ...)` runs a method on a `varde-recurring` schedule, on a topic
  `scheduled.<name>` of its own. Both go through the bean's proxy and work in a native image. See
  [tasks](https://github.com/khopland/varde/blob/v0.3.0/docs/tasks.md#methods-as-handlers).
- `varde-opentelemetry` (experimental): `OpenTelemetryVardeObserver` traces pushes, tasks, batches and pipeline steps with
  nothing but `opentelemetry-api`, with the `messaging.*` attributes, and carries the W3C trace context from the push to the
  task. A task without one in its `system_meta` continues a `traceparent` header. The starter registers it when there is an
  `OpenTelemetry` bean, unless `varde.opentelemetry.enabled=false`. See
  [operations](https://github.com/khopland/varde/blob/v0.3.0/docs/operations.md#tracing-with-opentelemetry-varde-opentelemetry).
- `varde-kotlin` (experimental): `varde.push<OrdersHandler>(id, payload)` and other reified pushes, builders for handlers,
  pipelines and workflows, and `suspend` handlers that run on the task's virtual thread. See [Kotlin](https://github.com/khopland/varde/blob/v0.3.0/docs/kotlin.md).
- `PayloadCodec.decode(byte[] bytes, String contentType)` and `PayloadCodecs.codecFor(String topic, TypeRef<?> type)`
  default methods, letting codecs inspect the persisted `content_type` (for format evolution, compression, or envelope
  encryption) and select codecs per topic.
- `VardeUiConfigurer` callback bean in `varde-spring-boot-starter` for customizing the auto-configured
  `VardeUiServer.Builder` (such as registering a custom `authorizer`).
- `TopicExtension` ergonomics: `TaskInterceptor.Invocation.proceed(Task<?>)` and
  `BatchInterceptor.Invocation.proceed(List<? extends Task<?>>)` let interceptors pass a decorated `Task` (such as a
  `ForwardingTask`) to downstream interceptors and handlers while enforcing task identity; `TopicExtension.observer()`
  and `TopicExtension.batchContext(topic, options)` let an extension contribute a `VardeObserver` and per-topic
  `BatchContextRegistration` without separate registration; and `ExtensionHarness.push(...)` adds DB-free unit testing
  for `PushInterceptor`s. See [extensions](docs/extensions.md).
- `TaskDraft.Builder.dedupKey(key, window)` deduplicates pushes of a key for a time window, even after the first task
  has finished: at most one task per key and window is enqueued, and a dropped push returns `DEDUPLICATED` with the id of
  the task that took the window. Works with `push`, `pushAll` and `varde.on(conn)`; a push that rolls back leaves the key
  free. See [tasks](docs/tasks.md#pushing).
- Fan-in batches: `varde.batches()` (and `varde.on(conn).batches()`) creates a batch with an `onComplete` task, members
  join with `TaskDraft.Builder.batch(id)` over as many pushes and transactions as needed, and `seal(id)` lets it
  complete. The `onComplete` task is pushed exactly once when every member has finished, and reads the counts in
  `Task.batchSummary()`. Follow-ups pushed by members join their batch, revived dead letters rejoin it, and
  `pushAll(name, drafts, onComplete)` does it all in one transaction. `get` and `cancel` manage a batch, and
  `VardeAdmin.batches()`, `/varde/admin/batches` and the dashboard list them. Finished batches are kept for
  `Varde.Builder.batchRetention` (`varde.batch-retention`, 30 days). Pushes without a batch are unchanged. See
  [tasks](docs/tasks.md#batches).
- `Ordering.FAIR` shares a topic's workers fairly between fairness keys, such as tenants, so one key's backlog of
  thousands no longer holds back a key with a single task. A task's key is its identifier, or the one set with
  `TaskDraft.Builder.fairnessKey(key)`. `TopicOptions.Builder.maxConcurrencyPerKey(n)`
  (`varde.topics.<name>.max-concurrency-per-key`) caps how many tasks of one key run at once across all nodes. It is a
  stored setting, guarded by `settingsVersion` like the others. See [tasks](docs/tasks.md#fair-ordering).
- `VardeObserver.onRejoin(lostNodeId, nodeId)` and the counter `varde.node.rejoins` tell when a node lost its lease and came
  back under a new id.
- A node checks the schema when it starts. It refuses to start if a script has not run, instead of failing on the first
  statement that needs it, or if a newer version of Varde has changed the tables in a way that this one can't deal with. From
  0.3.0 on, `varde.schema_version` says so, so that a release and the one before it can run side by side. See
  [configuration](docs/configuration.md#upgrading).
- `VardeAdmin.diagnose()` says what is wrong with the queue and what to do about it: topics that stand still and why, a
  transaction that keeps Postgres from cleaning up, a connection pool that is too small, settings that differ between nodes,
  notifications that don't arrive, and what it could not check. So do `GET /varde/admin/diagnose` and the dashboard's new
  Diagnosis page. See [operations](docs/operations.md#something-is-wrong).
- `VardeAdmin.history()` tells who did what by hand to a task, a topic or a batch, when, and to how many tasks. `VardeAdmin.by(name)`
  says who it is; the dashboard, `/varde/admin` and `/actuator/varde` give the name of whoever is signed in. So do
  `GET /varde/admin/history` and the dashboard's panel for a task and its Topics page. Kept for
  `Varde.Builder.adminHistoryRetention` (`varde.admin-history-retention`, 30 days). See
  [operations](docs/operations.md#who-did-what).
- `VardeAdmin.explain(taskId)` says why a task does not run: no node handles its topic, the topic is paused, another task of
  its key runs or blocks the key, a rate limit holds it back, and so on. So do `GET /varde/admin/tasks/{id}/explain` and the
  dashboard. See [operations](docs/operations.md#why-doesnt-this-task-run).
- `varde-ui`: the dashboard can tell its users apart. `VardeUiServer.Builder.users(request -> UiUser)` says who a request is
  from, and whether they may change things and see payloads. In Spring, `varde.ui.viewer-token` is a second token that only
  looks and sees no payloads. Each change is logged with the user's name, which pauses, discards and rate limits keep too. See
  [operations](docs/dashboard.md#who-may-do-what).
- A Grafana dashboard and Prometheus alerts for the meters of `varde-micrometer`, in `monitoring/`. See
  [operations](docs/monitoring.md#metrics-and-tracing-varde-micrometer).
- Releases come with a CycloneDX list of each artifact's dependencies and an attestation of the commit and workflow that built
  them. See [SECURITY.md](SECURITY.md#checking-a-release).
- `Varde.Builder.listenUrl(url)` and `varde.listen-url` give the `LISTEN` connection a URL of its own, for data sources that go
  through PgBouncer. See [configuration](docs/configuration.md#jdbc-settings).
- `UnreadablePayloadException` is what a payload that can't be decoded fails with, for use in a `RetryPolicy`.
- `PublishedFeed.appendAll(events, key)` stores many events with one statement.
- `varde-feed-web`: `EntryDecoder.json(type)` reads the records of a log as JSON, and `HttpOption.header(name, supplier)`
  works for every web source.
- `varde-feed-web`: `HttpOption.transport(HttpTransport)` lets a web source send its requests with any HTTP client, such as
  one that signs them or gets tokens by itself. `varde-spring-boot-starter` has `RestClientTransport` for Spring's
  `RestClient`. See [feeds](https://github.com/khopland/varde/blob/v0.3.0/docs/feeds.md#using-your-own-http-client).
- `FeedClient.partition(name)` narrows every action to one partition, and `peek` takes any `Position`.
- `WorkflowAdmin.details(runId)` returns a run with its journal, signals and state.
- `ChildOptions`, `StartOptions` and `WorkflowAdmin.RunQuery` are changed one part at a time:
  `StartOptions.defaults().delay(Duration.ofMinutes(5))`.
- The benchmark scenario `workflow` measures runs per second and database work per run for typical workflows, and
  `old-transaction` what a long-running transaction elsewhere in the database does to the queue.
- The builders from `Topic.draft(...)` take every option of `TaskDraft.Builder`, now also `batch`, `fairnessKey`,
  `dedupKey(key, window)` and `payload`.
- `examples/shop`, a Spring Boot application to run and break: orders as workflows, with the dashboard, Prometheus and
  Grafana, started by one command.
- Three small examples: `examples/fair-queue` shares workers between customers, `examples/import` imports a file as a batch
  with a task at the end, and `examples/plain-java` uses Varde without Spring.
- The Spring Boot starter registers the payloads of your handlers, workflows and feeds for GraalVM native images, and every night
  an image is built and tried. See [configuration](docs/configuration.md#native-images) for what is left to register.
- Guides to move from [db-scheduler](docs/from-db-scheduler.md), [JobRunr](docs/from-jobrunr.md) and
  [Quartz](docs/from-quartz.md).
- Failed tasks are logged without any code of yours: a warning for each failed attempt, and an error with the stack trace for
  each task that becomes a dead letter. When many fail in the same way, a node logs ten of them and then only how many more
  there were, once a minute. The lines contain the task's identifier and the exception's message. If you log failures yourself,
  turn them off with the level of the logger `io.github.khopland.varde.failures`. See [operations](docs/monitoring.md#logging).
- The latest attempt of a task that has failed more than once, or became a dead letter, keeps a short stack trace:
  `AttemptError.trace()`, also in the admin API and the dashboard. Tasks that fail once and then succeed cost no more than
  before.
- Tasks that wait on a topic that no running node handles, as after a handler was renamed, are reported: a node warns about
  them when it starts and while it runs, and after a minute `health()` is `DEGRADED` with `IssueKind.NO_HANDLER`.
- A node logs what it runs when it has started: its version, id and schema, and each topic with its ordering, concurrency,
  attempts, dead letters and whether it is paused.
- Mistakes in the set-up throw a `VardeSetupException` that says what is wrong and what to do: settings that differ from the
  stored ones, options or a pattern for a topic that isn't there, two handlers for one topic (it names both), a lambda that
  doesn't say which topic it is for, or a database that can't be reached. Spring Boot shows the two parts in place of a stack
  trace, and also says why there is no `Varde` bean when `varde.enabled` is `false` or there is no `DataSource`.
- `TopicOptions.Builder.executionTimeout(duration)` (`varde.topics.<name>.execution-timeout`) is a hard limit on one handler
  execution, which `task.extendDeadline(...)` can't move past. Past it, the handler is interrupted and the attempt fails with a
  `TaskTimeoutException` that the topic's retry policy handles like any other failure. A passed `batchDeadline` now fails with
  a `TaskTimeoutException` too, which is a `VardeException` as before. See [tasks](docs/long-tasks.md#timeouts-and-progress).
- `task.reportProgress(percent, detail)` says how far a running task has come. It is kept in memory and sent with the node's
  heartbeat, so it writes nothing per call or per task. `ActiveTaskInfo.progress()` and `QueuedTask.progress()`,
  `/varde/admin/topics/{topic}/active` and the dashboard's running tasks show it. `TestTask` keeps it for `progress()`. See
  [tasks](docs/long-tasks.md#timeouts-and-progress).
- `varde-resilience`: `DeadLetterGuard` pauses a topic when `threshold` of its tasks become dead letters within a sliding
  `window`, with a reason that says so, in the history under the guard's name. See
  [tasks](https://github.com/khopland/varde/blob/v0.3.0/docs/tasks.md#rate-limits-circuit-breakers-and-priority-pools-varde-resilience).
- `VardeAdmin.reviveWithPayload(taskId, contentType, bytes)` revives a dead letter with a payload given as it is stored, and
  `checkDecode(selector)` tells which dead letters' payloads the handler can still read, changing nothing. So do
  `POST /varde/admin/dead-letters/{taskId}/revive-with-payload`, `POST /varde/admin/topics/{topic}/dead-letters/decode-check`,
  and the dashboard's **Edit & revive** (for users who may change things and see payloads) and **Check payloads**. See
  [operations](docs/operations.md#fix-a-dead-letters-payload).
- Workflow steps can change while runs are under way: `patched("change-id", steps)` runs the new steps in runs that get there
  with the new code, and nothing, or the old steps of `patched(id, steps, before)`, in runs that had already gone past. The run's
  journal keeps the choice. See [workflows](https://github.com/khopland/varde/blob/v0.3.0/docs/workflows.md#changing-a-workflow-while-runs-are-under-way).
- Tests can check new workflow code against runs that are in production: `WorkflowAdmin.snapshot(runId)` or the dashboard gives
  a run's input and journal as text, and `WorkflowTester.replay(snapshot)` or `Workflow.runner(handler).replay(snapshot, codecs)`
  goes through it with the new code, without executing a step. `ReplayResult.assertCompatible()` fails if the code cannot read
  what the run stored, lacks a step the run has done, or would do a step before one the run has already done.
  `WorkflowAdmin.replay(runId)` does the same with the code of the node.
- `WorkflowAdmin.signal(runId, signalName, payload, dedupKey)` sends a signal by its name, with a payload that the codec of its
  class reads, and `signalNames(workflow)` lists those a workflow waits for.
- The dashboard's workflow page shows a run's steps on a timeline and in its graph, with the step where the run goes on or
  failed, and opens a step to show what it read and stored and the error it ended with. Operators can send a signal with a JSON
  payload and a deduplication key, reset an ended or stuck run to a step, and download a run's snapshot. The page warns when the
  code of the node does not fit the run. See [operations](https://github.com/khopland/varde/blob/v0.3.0/docs/operations.md#workflow-runs).
- **Producer-only nodes**, for a web tier whose tasks a separate worker deployment runs: `Varde.Builder.producerOnly()`, or
  `varde.mode=producer-only` with the starter. Such a node pushes tasks, manages batches and serves `VardeAdmin`, but starts
  no workers, opens no `LISTEN` connection, writes no row in `varde.node` and does no housekeeping. `VardeHealth.producerOnly()`
  says so, and topics that no node handles are listed in its `topicIssues` without making it `DEGRADED`, so readiness probes of
  the web tier don't fail while the workers are down. It no longer warns at start about such topics, and `diagnose()`,
  `explain()` and the start-up log say that the node is producer-only. See [operations](docs/operations.md#producers-and-worker-pools).
- **Worker pools for some topics:** `varde.worker.include-topics` and `varde.worker.exclude-topics` let deployments of the
  same code run different topics, such as `reports.*` on nodes for heavy work. `VardeAdmin.NodeInfo.topics()`,
  `/varde/admin/nodes` and the dashboard's Cluster page list which topics each node runs. `explain()` says when a node's
  include and exclude topics leave the topic out, and `diagnose()`, `explain()` and the warning about topics without a handler
  mention them. The start-up log lists such topics apart from those that the node has no handler for. See
  [operations](docs/operations.md#producers-and-worker-pools).

### Changed

- **Breaking:** `varde-recurring`: a day field that starts with `*`, such as `*/2`, no longer counts as a restriction when
  the other day field is set, as in Vixie cron. `0 0 */2 * 1` fires on Mondays that are odd days of the month. Before, it
  fired on every Monday and on every odd day.
- **Breaking:** `varde-spring-boot-starter`: two schedules with the same name, whether `RecurringSchedule` beans or
  `@VardeScheduled` methods, fail the start. Before, the last one silently replaced the others.
- **Breaking:** `VardeAdmin.ActiveTaskInfo` and `VardeAdmin.QueuedTask` have a last component, `progress`, so code that
  constructs them needs one more argument.
- **Breaking:** `task.idempotencyKey()` also contains when the task was pushed, because ids start over in a new or restored
  database: another system that still knew `orders:1` would have ignored a new task. A dead letter now keeps its key when it is
  revived, also automatically, so that a payment that did go through is not made twice.
- **A node that loses its lease comes back by itself.** After an outage of the database, or a pause, of about the length of
  `nodeLease` (30 seconds), a node used to stop for good, so an application needed a restart. Now it renews the lease if no
  other node has taken over, or else gets a new one under a new node id. Handlers that still run a task it has lost are
  interrupted. See [operations](docs/monitoring.md#health).
- `Varde.start()` works after `close()`, so a Spring context that is stopped and started again runs tasks, feeds, schedules
  and workflows again. `VardeScheduler.start()` does too.
- **Breaking:** a task whose payload can't be decoded is no longer a dead letter at once. In the first hour after its push it is
  put back without using up an attempt, so that a rolling deploy can push payloads that the old nodes can't read, and after
  that it fails like after any other exception. Use `deadLetterAt(UnreadablePayloadException.class)` in the topic's retry
  policy for how it was. See [tasks](docs/tasks.md#decisions).
- **Breaking:** when clocks go back, a cron schedule whose minute or hour starts with `*`, such as `*/10 * * * *`, fires in
  the repeated hour too. It used to stop for an hour. Schedules at a fixed time still fire once.
- **Breaking:** `Varde.Builder.maxDbInFlight` is no more than the size of a smaller HikariCP pool unless you set it, and
  `VardeProperties.getMaxDbInFlight()` is null then. It used to be 16, also with a pool of 10, and workers then waited for
  connections until they timed out.
- `varde-junit`: a test gets its database in about half the time.
- `varde-junit`: `VardeExtension.simulateLeaseLoss()` returns once the node is back under a new id. It used to leave the node
  stopped.
- A topic's finished tasks and its next claims share round trips to the database: what finishes while a few are on
  their way goes with the next one. Claims on `FIFO` topics no longer write an index entry, `SINGULAR` and `FAIR` claims
  no longer lease shards, and the retries, dead letters and successes of a batch share a statement.
- `SINGULAR` and `FAIR` topics visit their waiting keys in key order, keys of prioritized tasks first, instead of shard by
  shard. A `FAIR` claim picks the least busy keys among those it visits.
- `FIFO` workers go on from where their last claim ended. When a topic is busy, a task that turns up earlier in line, such
  as one that is due for a retry, may wait up to about 100 ms longer.
- A claim alone is no longer flushed to disk on `FIFO` topics and on `FAIR` ones without `maxConcurrencyPerKey`. After a
  Postgres crash, a task that was just claimed may start again while its first run is still going. See
  [tasks](docs/tasks.md#options).
- Lowered the minimum supported Postgres version from 17 to **Postgres 15+**, with CI verifying core behavior,
  randomized state-machine tests, workflows, feeds and hot-statement query plans against Postgres 15, 16, 17, 18 and 19.
  Java 25, Spring Boot 4 and Jackson 3 remain required.
- `varde-workflow` and the `varde-feed` modules are now marked experimental: their API and behaviour may change in any
  release, also after 1.0. Their public types have `@ApiStatus.Experimental`, so IntelliJ IDEA points out where you use them,
  which adds `org.jetbrains:annotations` to their dependencies. See the [README](https://github.com/khopland/varde/blob/v0.3.0/README.md#experimental-modules).
- Reprioritizing now changes tasks on `FAIR` topics as it does on `FIFO` ones. Only `SINGULAR` topics are
  refused.
- Changing a topic's ordering moves its queued tasks to the new ordering's lanes in the upgrading node's transaction,
  instead of leaving housekeeping to repair them.
- A commit hook, a push or a `BatchContext` whose task lost its claim fails that task alone; the rest of its batch commits.
  `BatchContext.afterCommit` no longer lists such a task.
- **Breaking:** the mistakes in the set-up listed above threw an `IllegalArgumentException`, or for a settings conflict an
  exception with the SQL state `P0412`. Catch `VardeSetupException` instead.
- **Breaking:** `VardeAdmin.AttemptError` has a new last component, `trace`.
- Finished tasks past their retention are deleted about every 30 seconds.
- **Breaking:** a topic's default `concurrency` is 16 instead of 4, so a topic that does not set it handles up to four times
  as many tasks at once on each node: 16 for a task handler, 16 batches of 10 for a batch handler or pipeline. Set
  `varde.defaults.concurrency: 4`, or `defaultTopicOptions(o -> o.concurrency(4))`, to keep the old limit. See
  [tasks](docs/tasks.md#options).
- Workflow runs that are active at the same time share round trips to the database, and so do starts, signals and lookups. A
  run takes all signals and child results that wait for it at once, branches of a run save their steps together, and a run
  that does not wait writes its last step and its end together. Results are stored compressed. See
  [architecture](https://github.com/khopland/varde/blob/v0.3.0/docs/architecture.md#workflows).
- `step` and `doStep` run at the same time for the runs of a batch, as `stepConcurrent` did.
- Cancelling a workflow run sends it a message, so `cancel` never waits for a step that is running. The run is `CANCELLED`
  once it has handled the message and undone its steps; a cancel that comes during the last step is too late.
- A workflow step that returns after its `timeout` counts as completed. In a `race`, the completed steps of the other
  branches are undone only if the run fails.
- `forEachParallel` and `mapParallel` without `.concurrency(n)` start all items, and items that only wait do not hold others
  back.
- `WorkflowAdmin.retryFromFailure` runs steps again that were undone, and `resetToStep` also takes the path of a step in a
  branch or loop.
- A node looks for missed tasks on all of its idle topics with one statement, instead of one per topic. A node with 50 idle
  topics runs 1.4 transactions per second instead of 31, and 4.4 instead of 196 when it can't use `LISTEN`, as behind PgBouncer.
- An idle node uses less CPU: the connection that listens for work of other nodes no longer wakes up ten times a second.
- A feed reads a partition page after page until it has caught up, for up to a second at a time, instead of one page per
  poll task, and the tasks a page pushes go to Postgres together.
- A page with an entry that fails, on a feed that can reject it, is run again in halves until the failing entries are alone.
  The handler may therefore be called more than once for good entries of that page. What it writes on `ctx.connection()`
  and what it pushes still commit once.
- A feed that reads a `CursorSource` no longer waits for its commits to reach the disk, unless the handler asks for
  `ctx.connection()`. After a Postgres crash, a page that was just read may be read again, and what it pushed is pushed
  again; before, both were kept.
- **Breaking:** a feed's default `pageSize` is 500 instead of 100, since larger pages are read up to twice as fast, and more
  than that over a network. A handler gets five times as many entries in one transaction. Set
  `varde.feed.defaults.page-size: 100`, or `defaultFeedOptions(o -> o.pageSize(100))`, to keep the old size, as you must if
  the API behind an `HttpApiSource` refuses to give 500 entries.
- A sink of a published feed gets an event as soon as it has committed, instead of 100 ms later. Many events in a row are
  still sent together, about every 100 ms, and so are those appended in a task or on a connection of yours.
- `skipFailing` and `PoisonPolicy.DEAD_LETTER` also work in replays.
- The admin API and the dashboard show the latest 100 actions of a feed's history, and replays for 30 days after they
  ended. `last polled` is updated at most once a minute while a partition has nothing new.
- `varde-feed-kafka`: a node keeps a consumer for each partition it reads, up to `maxIdleConsumers` (8), and records that
  Kafka has sent beyond a page are kept for the next one. A read of a partition that is caught up takes one fetch, and one
  backward takes at least 1,000 records in a fetch.
- `varde-feed-rabbitmq`: when many messages wait, a consumer takes them, instead of one request for each message.
- `varde-feed-web`: `HttpApiSource` and the other web sources give up on an answer after 30 seconds unless told otherwise.
  `AtomArchiveSource` follows a document's `prev-archive` link before its `next` link. `PublishedFeedSource` and
  `HttpApiSource` ask for fewer entries when an answer is larger than `HttpOption.maxSize`, instead of failing. A header
  from `HttpOption.header` replaces the one a source sends by itself, such as `Accept`, instead of being sent next to it.
- **Breaking:** a source is made with `of(...)` on its class and changed with methods that return a new one, instead of
  builders and facades. Web sources take `HttpOption`s:

  | Before | Now |
  |---|---|
  | `SqlFeeds.table(...)`, `JdbcFeedSource.builder(...)` | `JdbcFeedSource.table(...)` |
  | `WebFeeds.atom`, `rss`, `jsonFeed`, `feed`, `WebFeedSource.builder` | `WebFeedSource.of(address, options...)` |
  | `WebFeeds.atomArchive(address)` | `AtomArchiveSource.of(address, options...)` |
  | `WebFeeds.publishedFeed(address, type)` | `PublishedFeedSource.of(address, type, options...)` |
  | `WebFeeds.ndjson(path, type)` and the other logs | `LogSource.of(ByteLog.file(path), Framing.LINES, EntryDecoder.json(type))` |
  | `HttpByteLog.builder(address)` | `ByteLog.http(address, options...)` |
  | `SseSource.builder`, `HttpApiSource.builder` | `SseSource.of`, `HttpApiSource.of` |
  | `.header(...)`, `.maxDocumentSize(n)`, `.maxResponseSize(n)`, `.maxEventSize(n)` on a builder | `HttpOption.header(...)`, `HttpOption.maxSize(n)` |
  | `KafkaFeeds`, `RabbitFeeds`, `SqsFeeds` | `KafkaSource.strings` or `of`, `RabbitMqSource.of`, `SqsSource.of`; decode with `.map(...)` |
- **Breaking:** `varde-feed-rabbitmq` and `varde-feed-sqs` no longer depend on Jackson. Entries are the client's own
  `GetResponse` and `Message`; `RabbitMessage` is gone.
- **Breaking:** `FeedPublication` is a record that is built up without a callback:
  `FeedPublication.of(OrderEvents.class).to("kafka", sink).serve(path, format)`. Give it to
  `VardeFeeds.Builder.publish(publication)`; `publish(type, configure)` is gone.
- **Breaking:** the mapper of `AtomFormat` and `JsonFeedFormat` returns the item to write, such as
  `(event, item) -> item.title(event.value().title())`, and `FeedItem.Builder` is gone.
- **Breaking:** feeds are operated through `FeedClient` alone, from `feeds.of(type)`, `feeds.sink(type, sink)` or
  `feeds.feed(name)`. `FeedAdmin` keeps `feed(name)`, `statuses()`, `databaseNow()` and `withQueryTimeout(timeout)`.
  `seekToTime`, `resetToBeginning`, `resetToLatest`, `peekBeginning`, `peekCurrent`, `peekLatest` and `peekAt` are
  `seek(Position)` and `peek(Position, max)`, with `Position.BEGINNING`, `LATEST`, `CURRENT`, `at(time)` or
  `cursor(text)`. `resetAndRestart` is `reset`.
- **Breaking:** `FeedObserver.onPollCompleted` takes one `Poll` instead of separate arguments.
- **Breaking:** `ctx.draft(...)` in a feed handler is gone, and so are the methods that took a `Topic`. Push what needs more
  options with `ctx.add(TaskDraft.builder(Handler.class, id).payload(p).dedupKey(key).build())`.
- **Breaking:** `PartitionedSource.of(partitions, codec, sourceOf)` replaces `dynamic` and `dynamicKeys`. It has no listeners;
  override `FeedHandler.onReset(partition)` to hear of resets. Several addresses in one web, log or HTTP source are now
  partitions of a `PartitionedSource`.
- **Breaking:** `varde-feed-web`: `Framing` is an enum of `LINES` and `JSON_SEQ`; length-prefixed records are gone. So is
  `failOnGap()` of `WebFeedSource`: throw from the `onGap` handler instead.
- **Breaking:** `LiveBridge.of(source, buffer, waitTime, takeoverAfter)` replaces its builder, and `FeedOptions` has no
  `with...` methods or `DEFAULT_` constants: use `FeedOptions.builder()`.
- **Breaking:** in `/varde/admin/feeds`, each action is at `/{feed}/{action}` and `/{feed}/partitions/{partition}/{action}`.
  `POST .../seek` takes a time as well as a cursor, so `/seek-time` is gone, and so are `GET /{feed}/partitions` (the
  feed's own status has them) and `includeFinished`.
- **Breaking:** `varde.feed.start-new-feeds-paused` is gone. Use `varde.feed.defaults.start-paused`. `VardeFeedProperties`
  and `VardeFeedProperties.FeedOverride` are now records.
- **Breaking:** `REPLACE` and `REPLACE_WAITING` pushes need the topic to be stored as `replaceable`, also when another
  service pushes them.
- **Breaking:** `VardeAdmin` is split up. `admin.topic(...)` has what concerns one topic, `admin.tasks(...)` what can be done to
  tasks, by ids or a `Selector`, `admin.cluster()` what can be read about every topic and node, `admin.batches()` the new
  [batches](docs/tasks.md#batches), and `VardeAdmin` the rest. What the methods do is unchanged. See
  [operations](docs/operations.md#vardeadmin).

  | Before | Now |
  |---|---|
  | `reviveDeadLetters(ids)`, `discardDeadLetters(ids)`, `resumeSuspended(ids)` | `tasks(ids).revive()`, `.discard()`, `.resume()` |
  | `cancel(ids)`, `runNow(ids)`, `suspend(reason, ids)` | `tasks(ids).cancel()`, `.runNow()`, `.suspend(reason)` |
  | `reschedule(runAt, ids)`, `reprioritize(priority, ids)` | `tasks(ids).reschedule(runAt)`, `.reprioritize(priority)` |
  | The same with a `Selector` | `tasks(selector).revive()` and so on |
  | The same with a topic and ids | `topic(topic).tasks(ids).revive()` and so on |
  | `stats(topic)`, `pause(topic)`, `resume(topic)`, `pushRaw(topic, task)` | `topic(topic).stats()`, `.pause()`, `.resume()`, `.pushRaw(task)` |
  | `deadLetters`, `queuedTasks`, `activeTasks`, `outcomes`, `recentOutcomes`, `outcomeCounts` of a topic | the same methods on `topic(topic)` |
  | `suspendedTasks(topic, after, limit)` | `topic(topic).queuedTasks(QueueState.SUSPENDED, after, limit)` |
  | `setRateLimit(topic, ...)`, `clearRateLimit(topic)`, `rateLimit(topic)` | `topic(topic).setRateLimit(...)`, `.clearRateLimit()`, `.rateLimit()` |
  | `deleteTopic(topic)` | `topic(topic).delete()` |
  | `topics()`, `nodes()`, `queueSnapshots()`, `rateLimits()`, `indexStats()`, `outcomeCounts(from, to)` of every topic | the same methods on `cluster()` |

- **Breaking:** `SchemaMigrator` is now in the package `io.github.khopland.varde`, and `script` takes the schema's name.
  Nothing in `io.github.khopland.varde.engine` is part of the API any more.
- **Breaking:** `SpecResolver` is now in the package `io.github.khopland.varde.extension`, alongside the other extension SPI types.
- Deleting a topic is refused when a batch that has not completed would push its `onComplete` task to it, or while another
  running node handles it.
- **Breaking:** `Insertion.SUPERSEDE` is now `Insertion.REPLACE_WAITING`, also in the admin HTTP API, and the `supersede`,
  `supersedeAll` and `supersedeKeys` methods are gone. Replace `varde.supersede(Topic.class, id, payload)` with
  `varde.topic(Topic.class).draft(id, payload).insertion(Insertion.REPLACE_WAITING).push()`, and
  `TaskDraft.Builder.supersede()` with `.insertion(Insertion.REPLACE_WAITING)`. What it does is unchanged.
- **Breaking:** setting a rate limit now requires the topic to exist in `varde.topic` (throwing
  `IllegalArgumentException` for unknown topics), because live rate-limit overrides are stored in
  `varde.topic.rate_limit`.
- **Breaking:** `attemptErrors` are stored with the task, so those of a succeeded task are gone unless its topic keeps
  succeeded tasks.
- **Breaking:** `TaskDraft`, `RetryPolicy`, `TopicHandlers` and `BatchContextRegistration` are records.
  `TaskDraft.toString()` leaves out the payload and the headers. A draft with a blank identifier is refused by `build()`
  or the push, not already by the builder.
- **Breaking:** the `varde-workflow` builder:
  - `Workflow.forSpec(...)` returns a `Workflow.Builder`, and `returns(...)` or `build()` a `Workflow`, which is a
    `WorkflowHandler`.
  - `when(name, condition, then, otherwise)` replaces `when(...).otherwise(...)`.
  - `where`, `timeout` and `onTimeout` go after `await` instead of in a lambda, and `where` takes the signal's type:
    `.await("approval", Approval.class).where(Approval.class, filter).timeout(d)`. `awaitAny` takes its waits one by one,
    not as a list.
  - `.concurrency(n)` after a loop replaces the overloads with a number.
  - `awaitChild(name, startChild)` takes no class; it knows what the child returns.
  - Two results of one type need a `Workflow.Key`, also in `register`, `probe` and `require`, which no longer take a
    `String`. A list, map or other type with parameters needs one as well, instead of a raw `List.class`.
- **Breaking:** the rest of `varde-workflow`:
  - `VardeWorkflows.workflow(...)` and its `WorkflowClient` are gone. Pass the workflow's class to `VardeWorkflows` instead.
    To start a run when a task completes, use `task.onCommit(conn -> workflows.on(conn).start(...))`.
  - `VardeWorkflows.of(...)`, `Builder.handlers(...)` and `WorkflowHandlers.of(...)` take handlers one by one, not as a
    collection. `VardeWorkflows` has no `close()`, and `Varde.builder(ds).configure(workflows)` replaces its own
    `configure(builder)`.
  - `WorkflowAdmin.details(runId)` replaces `journal`, `signals`, `state` and `payloads`, and `statusCounts()` returns the
    counts of every workflow. `RunInfo` has a `revision` instead of an `activation`, and no `parentStepPath`. `JournalEntry`
    has no `ordinal`, `attempt` or `generation`.
  - `WorkflowFailedException` has `runId()` and `outcome()` instead of `status()`, `error()` and `reason()`.
  - `StartOptions`, `ChildOptions` and `RunQuery` have no builders.
  - The admin endpoints for a run's journal, signals and state have no `generation` and `limit`, and `GET /flows/counts`
    returns the counts by workflow and status.
  - The dashboard shows workflows only if its server has them: `VardeUiServer.Builder.workflows(workflows)`, which the
    starter sets.
  - Only the journal of a run's current generation is kept, so `continueAsNew` drops the one before.
- `varde-micrometer`: spans are named after what they do, such as `push orders`, `process orders` and the name of a step,
  instead of `varde.push`, `varde.task` and `varde.step`, and have OpenTelemetry's `messaging.*` attributes. The names and tags
  of meters are unchanged.
- **Breaking:** `VardeHealth` and `VardeAdmin.NodeInfo` have a new component each, `producerOnly` and `topics`, so code that
  constructs them, as a test might, has to pass it.
- **Breaking:** `varde-resilience`: `RateLimit` always keeps its token buckets in Postgres (`varde.rate_limit_bucket`), so
  all nodes together share one rate and burst instead of multiplying by the number of nodes. Removed
  `RateLimit.Builder.acrossNodes()` and `RateLimit.isAcrossNodes()`. A `shared()` limit always needs a `name(...)` so two
  shared limits do not collide on the same bucket.
- `varde-resilience`: `RateLimit` puts far less load on Postgres. A node asks once whether a bucket is empty instead of once
  per worker, no statement waits for the disk, and giving tokens back no longer wakes every node. With 200 tasks a second and
  a backlog, the bucket is read less than a tenth as often. After a crash of Postgres, a few tokens may be spent twice.
- `varde-resilience`: with a rate over 20 a second, workers that wait for a `RateLimit` claim the tokens of about 50 ms
  together, instead of claiming a backlog one task at a time.
- **Breaking:** `varde-resilience`: tasks that were running before a `CircuitBreaker` changed state no longer count. A slow
  success from before the outage used to close the circuit, even one that an operator had opened with `forceOpen`.
- **Breaking:** `varde-micrometer`: `VardeResilienceMetrics` takes the `DeadLetterGuard`s as well, for the new counter
  `varde.resilience.dead_letter_guard.trips`. The starter passes them by itself.

### Deprecated

- `varde.processing.enabled`, `varde.processing.include` and `varde.processing.exclude`. They still work; use `varde.mode`,
  `varde.worker.include-topics` and `varde.worker.exclude-topics`.

### Removed

- **Breaking:** `VardeObserver` has one callback for what happens to tasks, `onEvent(TaskEvent)`. `onPush`, `onClaim`,
  `onComplete`, `onRetry`, `onDeadLetter`, `onLater`, `onSuspend` and `onFiltered` are gone: switch over the event
  instead. So is `captureSystemMeta`: return `PushScope.of(map)` from `openPushScope`.
- **Breaking:** the shorter constructors of the `TaskEvent` records, and those of `TopicOptions`, `TopicHealthPolicy`,
  `VardeAdmin.Selector` and `VardeAdmin.RateLimitOverride` that left out a component. Use the builders where there are any.
- **Breaking:** the `Pipeline.Context` methods that took a type and a `String` qualifier. Use a `Pipeline.Context.Key`:
  `ctx.register(task, Key.of("payer", Part.class), part)`.
- **Breaking:** `Topic.ConnectionDraftBuilder` and `Topic.TaskDraftBuilder`. Every `draft(...)` returns a
  `Topic.DraftBuilder<T, R>`, where `R` is what a push returns.
- **Breaking:** Varde no longer rebuilds its own indexes. `Varde.Builder.reindexInterval`, `reindexBloatThreshold` and
  `maintenanceDataSource`, and `varde.reindex-interval` and `varde.reindex-bloat-threshold`, are gone.
  `VardeAdmin.cluster().indexStats()` and the index gauges stay, and [operations](docs/database.md#indexes) says how to
  rebuild an index yourself.
- **Breaking:** in `varde-workflow`: `stepConcurrent` and `doStepConcurrent` (use `step` and `doStep`), `StepOptions`,
  `StepFailedException`, `ChildHandle`, `RunHandle.outputType()` and `WorkflowOptions.toBuilder()`.
- **Breaking:** `varde-resilience`: `CircuitBreaker.reset`. `forceClose` does the same, but returns false if the circuit was
  closed already, also when it forgets some failures.

### Fixed

- `/varde/admin/topics/{topic}/...`: an empty list of `taskIds` changes nothing. Before, it was taken for no list, and the
  action ran on up to 100 of the topic's tasks. `reschedule` ignored `taskIds` altogether and moved up to 100 tasks, and
  `decode-check` now answers `400 Bad Request` to them.
- The dashboard's API: reviving, discarding and checking the dead letters of a topic heeds all the filters that its preview
  does, such as `errorContains`. Before, it heeded only `identifier`.
- The dashboard: resuming a fixed-rate schedule whose last firing had failed keeps it on its grid, as
  `VardeScheduler.resume` does.
- `varde-spring-boot-starter`: `@VardeTask` and `@VardeScheduled` methods of lazy beans run, also with
  `spring.main.lazy-initialization=true`. Before, they were silently left out. An unusable `cron` or `fixedRate` in
  `@VardeScheduled` fails the start with an error that names the method.
- `CircuitBreaker.forceOpen(...)` holds for the time it was given. Before, a task that was already running closed the
  circuit when it succeeded.
- `varde-recurring`: `*/30 2 25 10 *` and other expressions whose next regular time is after another change of the clock
  also fire in the hour that the clock shows twice.
- `varde-workflow`: a run whose `awaitAny` step got a signal that the step no longer waits for in a new release becomes
  `STUCK` with an error that says so. Before, it failed with `NoSuchElementException` until its retries ran out.
- `varde-kotlin`: a step after `returns { }` in `workflow { }` fails. Before, it was silently left out.
- `VardeTester.drain(...)` fails at once, and says why, when no running node handles a topic that has tasks. Before, it
  waited until its timeout.
- `VardeTester.awaitIdle()` waits for a task that a worker claims while it looks. Before, it could return while that task
  was still running.
- `varde-opentelemetry`: the status of a span whose exception has no message names the exception instead of saying `null`.
- An application with a `PublishedFeed` keeps its other metrics. With the starter, the feed made Spring create the meter registry
  too early, so metrics of the JVM and the connection pool, common tags and meter filters were all missing.
- An application with a feed starts as a native image. It stopped with "must override onEntry", whatever its handler had.
- Projects that use `varde-junit` test on Postgres 17, as its guide says. They got Postgres 14, which Varde does not support,
  and none at all on Linux on ARM. [Testing](docs/testing.md) shows how to choose another version.
- A workflow run that waits with a timeout goes on when its signal, child result or cancellation comes. It used to notice
  only when the timeout was due.
- A signal or child result that comes just as a workflow run starts to wait no longer leaves it waiting forever.
- `KeyUniqueness.forDuration` holds after the run has finished.
- An exception in the function of a workflow's `returns`, items, child input or signal filter fails or retries that run
  alone, not its whole batch over and over.
- A workflow step whose `onError` returns `continueWorkflow()` is recorded and does not run again.
- `mapParallel` keeps the results it has when a run is retried, and loop items that run at the same time no longer mix up
  their values.
- A child step in a workflow that uses `continueAsNew` starts a new child in each round.
- Expired workflow runs are all deleted. Each node deleted at most 1,000 per `runPruneInterval`, an hour by default, so the
  table grew without end when more than that finished.
- If the deletion of a topic was interrupted, the rest of its finished tasks stayed in the database for good, whatever their
  retention. The next node that starts now deletes them.
- A commit hook or follow-up push that fails is a failed attempt. The task used to run again every few seconds without end: it
  used up no attempts, never became a dead letter, and only a log line told of it. Now the topic's `retryPolicy` applies, and
  the hook's own exception is kept with the task.
- `VardeObserver.onEvent` hears of a push once it has committed. A follow-up push was reported before the commit of its task, so
  it counted twice when that commit was tried again, and once when it was rolled back.
- `varde-core`: nodes that share some topics and start at the same time could deadlock, and one of them failed to start.
- `varde-core`: until Postgres had analyzed a table with many new rows, each step of removing old batches, or the finished
  tasks of a topic that was deleted, could read all that were left. They now read just the rows that they remove.
- `varde-core`: a node noticed only by chance that a firewall or NAT had silently dropped its `LISTEN` connection, and until
  then started tasks from other nodes up to `listeningPollInterval` late. It now checks a connection that has been silent
  for 30 seconds, which also keeps it from being dropped as idle.
- Behind PgBouncer in transaction mode, a node took it for granted that it heard of tasks that other nodes push, which it never
  did. Those tasks waited for a second on average. A node now checks that notifications arrive. If not, it logs a warning and
  polls at the shorter `pollInterval`.
- A node that lost its `LISTEN` connection because Postgres restarted could take one from the pool instead, and keep it until
  the node was restarted. That happened if Postgres was still starting up when the node came back.
- After a failover to a standby that lacked the last commits, a node that still ran a task from one of them could finish another
  task in its place. The standby gives out the ids of the lost tasks again, and Varde took the new task for the old one. See
  [guarantees](docs/guarantees.md#what-varde-needs-from-postgres).
- A task could stay marked as running until its node stopped. That happened if a node lived through such a failover, or through a
  crash of Postgres with `synchronousCommit` off, and the commit that finished the task was among the lost ones. The node now
  finds these tasks within a few heartbeats, and they run again.
- A node with a wrong clock did harm in some places, although the guide said otherwise. A workflow's `sleep` or timeout was too
  short or too long by as much as the clock of the node that started it was off. With a clock an hour ahead, a new task whose
  payload the node couldn't read used up attempts at once, instead of waiting for a node that can read it. When a clock was
  set, a retry could be up to half a minute late, and rate limits and open circuit breakers lasted longer or shorter. The
  metric `varde.queue.wait` and the time of the last heartbeat were off as well. Now `ExtensionContext.clock()` and everything
  in the engine follow the database's clock.
- A transaction that stayed open for long, anywhere in the database, could bring the queue almost to a halt. It keeps vacuum
  from removing finished tasks. If a vacuum then came by while no task was waiting, Postgres took the queue for empty and read
  all of its primary key for each task that finished. Postgres 15 and 16 also read all of a topic for each push with
  `Insertion.REPLACE`. The statements of the queue, of workflows and of published feeds no longer leave it that choice. See
  [operations](docs/database.md#long-transactions).
- Tasks on `SINGULAR` and `FAIR` topics start sooner behind such a transaction. Their claims looked at every finished task of the
  topic that vacuum could not remove. Once that takes long, most claims now leave those out. A retry that becomes due then, or a
  task whose push commits late, may wait a second or more longer. With 50,000 keys and 1,000 `SINGULAR` tasks a second, half
  of them started within 31 ms after 10 minutes, down from 296 ms. A topic whose tasks share few keys gains for a while, but
  still falls behind in the end.
- The dashboard draws the steps of a workflow as a chain instead of a star.
- The dashboard showed an attempt as having taken 0 ms, though its duration isn't stored, and called a task's identifier its
  deduplication key.
- The dashboard shows how much of each index is estimated to be bloat. Its table sizes and ratios were wrong. It no longer
  shows a highest number of attempts, which it doesn't know and made up.
- `varde-feed`: until Postgres had analyzed a table with many new rows, each page read from a published feed could read and
  sort all events after its position, and each clean-up of old events or deduplication keys all that were left. A
  transaction that stays open could cause the same. They now always read just the rows they need.
- `varde-feed`: the document of a published feed, and `latest`, showed old events as the newest when more than 1,000 had
  been appended since they were last read. A feed without sinks that got more events than that a minute never reached the
  end of its retention.
- `varde-feed`: a source that doesn't answer, such as a Kafka cluster that is down, held up the feed health indicator, the
  feed gauges and `FeedAdmin.statuses()` for up to 30 seconds for each of its partitions. They now wait at most 5 seconds
  for the lags, and show those they didn't get as unknown.
- `varde-feed-kafka`: a backward read that timed out after some of its records skipped the rest of them. It now fails and is
  tried again.
- An `Error`, such as a missing class, in a `RetentionPurgeCallback`, a feed source's `partitions()` or a
  `SchedulerObserver` stopped housekeeping, the search for new partitions or the schedules of that node until it was
  restarted, while its health was still `UP`. It is now handled like an exception, and they go on.
- Running out of memory once, in a handler or anywhere else, stopped the worker, the heartbeats or the housekeeping that it hit
  until a restart. They now go on.
- `FeedClient.reset()` for a whole feed left partitions paused that had been paused on their own, or had stopped after an error,
  though it said that it resumes them.
- A feed handler that throws an `Error` shows as failing, with its message, and counts towards `poisonPolicy` and
  `maxConsecutiveFailures`. The entry used to be tried over and over without a trace in the feed's status.
- An observer of feeds, schedules or workflows that throws no longer disturbs what it observes, as was already so for
  `VardeObserver`. A `FeedObserver` made each poll fail and wait for its retry, and a `SchedulerObserver` made `triggerNow`
  throw though the task had been pushed.
- `varde-spring-boot-starter`: a push from an `afterCommit` callback of a Spring transaction was lost without an error if the
  connection pool has auto-commit off, and otherwise waited for the next poll, unless something had been pushed earlier in the
  same transaction. It now commits by itself and wakes a worker. If you create the transaction manager yourself and it isn't a
  bean, call `SpringTransactionBinding.watch(transactionManager)`. See [tasks](docs/tasks.md#pushing).
- A handler that a shutdown interrupts, because it still runs after `shutdownDrainTimeout`, no longer uses up an attempt. A
  deploy could make a dead letter of a long task that had failed before, or whose topic allows only one attempt. It is now
  ready for another node at once, whatever exception the interrupt turned into.
- `varde-feed`: a poll that a shutdown interrupts no longer counts as a failure of the feed. With `maxConsecutiveFailures`
  or `stopOnError`, a deploy could pause a healthy partition until someone resumed it. With `PoisonPolicy.DEAD_LETTER` or
  `skipFailing()`, it could reject healthy entries. The next node now reads the page again.
- A task whose handler finishes while the database is out of reach is committed when the database is back, as long as the node
  has its lease. After an outage of a few seconds, such tasks used to run again. See
  [tasks](docs/long-tasks.md#shutdowns-and-outages).
- `varde-feed-web`: a server that began its answer and then went silent held up its feed without end, and `Varde.start()` too.
  The timeout now covers the whole answer instead of only its start, so a large document that takes more than 30 seconds
  to download needs a longer `HttpOption.timeout`.
- `varde-feed-web`: a `PublishedFeedSource` with a `pageSize` over 1,000 failed each time. It now asks for 1,000 events at a time.
- The dashboard could not set a rate limit of a whole number, not even the 25 per second it suggests: browsers accepted only
  0.1, 0.6, 1.1 and so on.
- `varde-resilience`: topics with the same priority in a `PrioritizingTaskLimiter` take turns. The one that ran could take back
  each permit that it let go of, so another topic with the same priority, which is the default, waited until its whole
  backlog was done.
- `varde-resilience`: a worker that waits for a `PrioritizingTaskLimiter` keeps its place when another worker of its topic gets
  permits. Topics with a lower priority could take them until it asked again.
- `varde-resilience`: tasks that finish while a `CircuitBreaker` probes no longer let another probe through, and a node that
  stops during a probe and starts again claims the topic's tasks again. It never did if the probe ignored the interrupt.
- `varde-resilience`: `CircuitBreaker.Builder.failureWhen` gets a `TaskTimeoutException` for a handler that ran for too long,
  as a `RetryPolicy` does, and not an `InterruptedException`. A task that was asked to stop is no longer a failure.
- `varde-resilience`: a `DeadLetterGuard` whose `onTrip` listener throws no longer reports that it could not pause the topic,
  nor pauses it again at the next dead letter after it was resumed.

### Schema

- **Breaking (direct SQL consumers):** `V001__varde_schema.sql` is new and is the core's only script. It creates
  `run_queue`, `task_outcome`, `task_batch`, `topic`, `node`, `admin_action` and `schema_version`:
  - Dead letters are rows in `task_outcome` with outcome 6, attempt errors are in the `errors` column of a task's own row,
    and dedup windows in its `dedup_until`. `dead_letter`, `task_attempt_error`, `singular_shard`, `maintenance_lock` and
    `topic_rate_limit` are gone.
  - `run_queue.state` is gone: a task runs while `node_id` is set, and `stage` says where it waits otherwise. Read
    `varde.task_view`, which still has a `state` by name.
  - A topic's options are in `topic.settings` (`jsonb`), and its live rate limit in `topic.rate_limit` (`jsonb`).
  - `node.topics` lists the topics that a node runs, and `node.progress` what its running tasks last reported.
- `V005__varde_resilience.sql` (`varde-resilience`) owns `varde.rate_limit_bucket`, so core-only installs do not create it. Its
  column `last_granted` is gone.
- **Breaking (direct SQL consumers):** `V003__varde_feed.sql` (`varde-feed`) is new and creates `feed`, `feed_seen_key` and
  `feed_event`. Partitions, replays and published feeds are rows of `feed`, and its `history` column has what was in
  `feed_history`. `feed_partition`, `feed_replay`, `feed_log` and `feed_log_event` are gone.
- **Breaking (direct SQL consumers):** `V004__varde_workflow.sql` is new and creates the only table of `varde-workflow`,
  `workflow_run`. `workflow_event`, `workflow_signal` and `workflow_state` are gone: what a run has done, received and
  published is in its row, in a format that SQL cannot read. Use `WorkflowAdmin` or the dashboard.

## [0.2.0] - 2026-12-20

A breaking release. Topics and feeds are defined by handler classes, `varde-workflow` replaces `varde-flow`, and one
`varde.migrate-schema` creates the tables of every module. There is no schema migration from 0.1.0: drain the queue, drop
Varde's schema and let this version create it again (see **Schema**). Succeeded tasks no longer keep a `task_outcome` row
by default.

### Changed

- **Breaking:** `varde.migrate-schema` (or `Varde.Builder.migrateSchema`) now creates the tables of every Varde module
  on the class path, and the modules no longer migrate themselves. Removed: the `varde.feed.migrate-schema`,
  `varde.workflow.migrate-schema` and `varde.recurring.migrate-schema` properties, `migrateSchema` on
  `VardeFeeds.Builder` and `VardeWorkflows.Builder`, the `migrateSchema` argument of the `VardeScheduler` constructors,
  and `FLYWAY_LOCATION`, `LIQUIBASE_CHANGELOG`, `scriptNames()`, `script(...)` and `migrate(...)` on `VardeFeeds`,
  `VardeWorkflows` and `VardeScheduler`. Use the ones on `SchemaMigrator`. `ExtensionContext.migrateSchema()` is gone
  too, so your own extension contexts no longer implement it. If you run Flyway, replace the module
  instances and their history tables with the one location; with Liquibase, include only the core's changelog.
- **Breaking:** `varde-workflow` replaces `varde-flow` with a batch-capable durable pipeline API mirroring `Pipeline` in
  `varde-core` (`Workflow.forSpec(...)`, `WorkflowHandler<I, O>`, `WorkflowHandlers.of(...)`, `Workflow.Context`,
  `Workflow.Run`, `stepBatch`, `transactBatch`, `prefetch`, `stepConcurrent`, `sleep`, `await`, `when`/`otherwise`,
  `parallel`, `forEachParallel`, `race`, `child`, `.compensate(...)`, `VardeWorkflows`, `WorkflowAdmin.resetToStep`,
  `WorkflowAdmin.stepGraph`, `WorkflowTester`). Tables are now `varde.workflow_run`, `varde.workflow_event` (keyed by
  named `step_path` + `ordinal`), `varde.workflow_signal`, and `varde.workflow_state`; Spring properties moved to
  `varde.workflow.*` (with new `batch-size` and `step-concurrency` options) and Micrometer meters to `varde.workflow.*`.
- `varde-recurring`: `VardeScheduler.pause(name)`, `resume(name)`, and `delete(name)` now return `boolean` indicating
  whether a schedule was modified (source-compatible; callers compiled against the old `void` signatures must recompile).
- **Breaking:** `varde-micrometer`: `VardeFeedMetrics.refresh()` and `VardeFlowMetrics.refresh()` are now
  `refreshNow()`, as on `VardeQueueMetrics`. Rename the calls.
- **Breaking:** `varde-spring-boot-starter`: the feed admin endpoints (`/varde/admin/feeds`) answer an unknown feed with
  `404 Not Found` instead of `400`, and feeds that are not running (before startup or after shutdown) with
  `409 Conflict` instead of `500`, as the task and workflow endpoints do. Unknown feeds throw the new
  `UnknownFeedException`, an `IllegalArgumentException`.
- **Breaking:** `varde-core`: `VardeAdmin.Selector` rejects inverted ranges (`createdAfter` after `createdBefore`, the
  same for `dead` and `completed`, and `afterTaskId >= beforeTaskId` when `beforeTaskId` is set) with
  `IllegalArgumentException` instead of matching nothing. `VardeAdmin` has a new abstract `replay(long)`, so your own
  implementations of the interface must add it.
- `varde-core`: `VardeAdmin.setRateLimit` rejects a period longer than `RateLimitOverride.MAX_PER` (about 292 years),
  which `RateLimit` would ignore as malformed when syncing. `stats`, `deadLetters(topic, limit)` and
  `recentOutcomes(topic, limit)` reject a `null` topic, the last two a `limit` below 1, and the actions on task ids a
  `null` array, all before touching the database.
- `varde-core`: `VardeAdmin.deleteTopic` also deletes the topic's `varde.topic_rate_limit` override and its
  cluster-wide `varde.rate_limit_bucket` rows, so a later topic of the same name starts without them.
- `varde-resilience`: `RateLimit.Builder.name` and `CircuitBreaker.Builder.name` reject a blank name, as
  `PrioritizingTaskLimiter.Builder.name` does, and `CircuitBreaker.state(String)` rejects `null`.
- `varde-recurring`: `VardeScheduler.pause`, `resume` and `delete` reject a `null` name.
- `varde-spring-boot-starter`: the feed and workflow gauges take `varde.metrics.queue-query-timeout`,
  `queue-backoff-factor` and `queue-max-refresh-interval`, as the queue gauges do. The admin endpoints run each query
  with a 10-second timeout (`varde.admin.query-timeout`). `VardeUiAutoConfiguration` now runs after
  `VardeFlowAutoConfiguration`.

- **Breaking:** `varde-feed`: the operator actions moved from `VardeFeeds` to `FeedAdmin`, from `feeds.admin()`, as
  they are on `varde.admin()` and `flows.admin()`. Replace `feeds.pause(name)`, `feeds.seek(...)`,
  `feeds.status(name)` and the rest with `feeds.admin().pause(name)` and so on; `feeds.of(Feed.class)` still returns a
  client bound to one feed. `FeedAdmin.withQueryTimeout(Duration)` limits how long each statement may run.
- `varde-junit`: `VardeTester` is `AutoCloseable`. `close()` removes its push capture listener and its `failNext`
  injector from each engine, so testers made one after another on the same engine no longer pile up listeners.
  `VardeExtension` closes its tester after each test.
- `varde-micrometer`: `VardeFeedMetrics` reads partition status with the same 5-second query timeout as the queue and
  workflow metrics. The dashboard's feed actions use its admin query timeout too.
- `varde-feed`: `FeedAdmin` takes peek, seek and replay requests as an operator gives them
  (`peek(feed, partition, from, cursor, max, backward)`, `seek(feed, partition, cursor, time, position)`,
  `replay(feed, partition, fromCursor, toCursor, fromTime, toTime)`). The starter's feed admin endpoints and the
  dashboard both use them, so they check requests the same way: blank values count as absent in both.
- `varde-ui`: the dashboard server no longer serves six endpoints the dashboard never called:
  `GET /api/topics/{topic}/outcome-counts`, `POST /api/outcomes/{id}/replay`, `POST /api/tasks/{id}/reschedule`,
  `POST /api/tasks/{id}/reprioritize`, `POST /api/topics/{topic}/tasks/run-now` and
  `POST /api/topics/{topic}/outcomes/replay`. `VardeAdmin` still has these actions, and the starter's admin endpoints
  still offer run-now and reschedule by topic. The dashboard drops the columns it always showed as empty or zero: done
  and oldest-ready counts, node capacity and a schedule's last task.

- **Breaking:** `varde-resilience`: `RateLimit.Builder.acrossNodes()` now uses a shared Postgres token bucket in
  `varde.rate_limit_bucket` instead of dividing the rate evenly (`1/N`) across every live node in `varde.node`.
  Active workers share burst capacity and unused tokens regardless of how many idle nodes exist in the cluster.
  Removed `RateLimit.Builder.acrossNodes(Duration)` and `RateLimit.liveNodes()`.
- `varde-micrometer`, `varde-spring-boot-starter`: `VardeQueueMetrics` now refreshes queue, feed, and workflow gauges on
  a daemon background scheduler with a query timeout (`5s` default) and adaptive backoff (`max(refreshInterval,
  lastDuration * backoffFactor)`, plus exponential backoff on errors up to `maxRefreshInterval`) instead of querying
  Postgres synchronously on the Micrometer scrape thread. Implementers using it without Spring should close it on
  shutdown (`AutoCloseable`).
- **Breaking:** `REPLACE` pushes (`Insertion.REPLACE` / `varde.replace(...)`) now clear `READY`, `SCHEDULED`,
  `SUSPENDED`, and `dead_letter` tasks for the same identifier (recording cleared dead letters as `CANCELLED` with
  `last_error` preserved), and need the topic declared with `TopicOptions.builder().replaceable(true)` (Spring:
  `varde.topics.<name>.replaceable=true`). Use `Insertion.SUPERSEDE` (`varde.supersede(...)`) when only `READY` and
  `SCHEDULED` tasks should be cleared. On a topic this node owns without `replaceable(true)`, `REPLACE` and `SUPERSEDE`
  pushes fail with `IllegalArgumentException`. A replaceable topic indexes its waiting (`READY`, `SCHEDULED`,
  `SUSPENDED`) tasks by key; other topics skip that index, so plain pushes write one index entry and about 80 bytes of
  WAL less per task. `cancelPending` works on every topic and scans the topic's waiting tasks on one that isn't
  replaceable.
- **Breaking:** `varde-feed`: `FeedDirection.BACKWARD` now reads continuously, scanning newest-to-oldest from the new
  feed head down to the previous high-water mark on every poll (using a 3-point cursor `lower`/`current`/`upper`). Use
  `FeedDirection.BACKWARD_ONCE` for a single backward pass that marks the partition complete.
- **Breaking:** topics and feeds are now defined by handler classes instead of `*Ref` constants. Implement
  `TopicHandler<T>`, `KeyTopicHandler`, `BatchTopicHandler<T>`, `PipelineHandler<T>` or `FeedHandler<E>` and pass the
  class wherever a ref went: `varde.push(OrdersHandler.class, id, payload)`, `feeds.of(ReleasesFeed.class)`. Payload
  types are still checked at compile time. Removed: `TopicRef`, `Varde.TopicRegistration`, `EntryWriter`, `PageWriter`,
  `Routing`.
- **Breaking:** names come from the class (`OrderFulfillmentHandler` is `order-fulfillment`) or from `@VardeName`. When
  migrating, set `@VardeName` to the old ref's name.
- **Breaking:** topics and feeds are registered before `Varde.start()`, which then freezes them.
- **Breaking:** unknown topics in `varde.topics.*` and unmatched `varde.processing.include` / `exclude` patterns now
  fail in `Varde.start()` rather than in `build()`, so with `varde.auto-start=false` they surface when you start.
- **Breaking:** removed the `varde-crypto` module (`VardeCrypto`, `PostgresKeyStore`, `EncryptedTopicHandler`,
  `EncryptedBatchTopicHandler`, `VardeCryptoAutoConfiguration`, `VardeTopicHandlerRegistrar` and `varde.crypto.*`).
  Keep personal data out of task payloads by passing domain IDs, or supply your own encrypting `PayloadCodecs`.
- **Breaking:** the `io.github.khopland.varde.steps` package is gone, with its old `Pipeline` builder, `TaskKey`,
  `BatchKey`, `Steps` and modes. Use `PipelineHandler<T>` with `Pipeline.Builder<T>` or `Pipeline.forTopic(...)` (see
  Added).
- **Breaking:** `TaskDraft.Builder.build()` refuses options that contradict each other: `dedupKey` with `COALESCE` or
  `REPLACE`, and `suspended` with `COALESCE`. A `dedupKey` with `COALESCE` used to be dropped silently.
- **Breaking:** removed fan-in batches (`BatchDraft`, `pushBatch`, `VardeAdmin.batch`, `QueueState.HELD`),
  `NodeTaskLimit`, `Task.reportProgress`, `TopicOptions.blockLaneOnDeadLetter` and `Varde.Builder.managePartitions`. Use
  a `varde-flow` workflow for work that has to wait for many parts.
- **Breaking:** succeeded tasks no longer leave a `task_outcome` row by default (they were kept for 7 days). Set
  `Varde.Builder.defaultRetention(...)` or `TopicOptions.retention(...)` to keep them for history and replay.
- **Breaking:** `varde-spring-boot-starter` no longer brings in `varde-micrometer`. Add it yourself to keep the metrics
  and tracing.
- **Breaking:** `varde-ui` refuses to start on every interface (`0.0.0.0` or `::`) unless `varde.ui.allowed-hosts`, or
  `VardeUiServer.Builder.allowedHosts`, names the hosts it is opened at. Before, it started and then refused nearly every
  request.
- **Breaking:** `varde-feed-sqs`: a rejected message is deleted, as `PoisonPolicy` and `skipFailing` promise. It used to
  be left to come back after its visibility timeout. `leaveRejectedToRedrive()` restores that for queues with a redrive
  policy.
- **Breaking:** `varde-feed-web`: links to older entries are followed only on the feed's own origin, unless you set
  `followOtherOrigins()`. A source with headers refuses an `HttpClient` that follows redirects, which would send them
  anywhere; sources follow redirects themselves.
- **Breaking:** `varde-feed`: the keys of `FeedHandler.dedupKey` are forgotten 90 days after they were last seen
  instead of never. Set `FeedOptions.dedupRetention`, or `dedup-retention` in `varde.feed.*`, for longer.
- `varde-core`: scheduled `REINDEX INDEX CONCURRENTLY` on `run_queue` now requires an index to be at least 64 MiB
  (up from 8 MiB) with a default bloat threshold of 0.7 (up from 0.3), and rebuilds at most one bloated index per
  scheduled pass (largest first). Previously, steady-state queue indexes of ~8–20 MiB with few live rows looked
  ~100% bloated and were rebuilt back-to-back, causing multi-second latency spikes under sustained load.
- `varde-core`: invalid settings are refused when they are set instead of causing trouble later: a blank node name, a
  negative drain timeout, retry delay or `Decision.later` delay, a `NaN` or infinite retry multiplier or jitter, and
  null header keys or values.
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
- `varde-ui`: the result of a workflow action on the Flows page shows as a toast rather than a banner. The task
  drawer no longer has an empty Checkpoints tab.
- `varde-ui`: pausing or resuming a feed from the dashboard goes through `VardeFeeds` when the feed is registered on
  the node serving the dashboard, so resuming also seeds the feed's partitions and polls at once. Feeds it does not
  know are still paused and resumed in SQL.
- `Topic.TaskPusher` methods (`topic.from(task)`) return `@Nullable Void` instead of `void`. Source code compiles
  unchanged; code compiled against the old signatures must be recompiled.
- **Breaking:** removed the telescoping convenience constructors of `TopicOptions`, `VardeHealth`, `FeedOptions` and the
  `VardeAdmin` records `TopicQueueSnapshot`, `TaskSummary`, `TopicInfo`, `QueuedTask`, `CompletedTask` and
  `TopicStats`. Build `TopicOptions` and `FeedOptions` with their builders, and pass every component to the records:
  `new TopicStats(ready, active, scheduled, deadLetter, 0)` where the 4-argument form was used.
- **Breaking:** the `VardeAdmin` methods that threw `UnsupportedOperationException` or ignored some of their arguments by
  default (`withQueryTimeout`, the topic-scoped `reviveDeadLetters`, `discardDeadLetters`, `runNow` and `cancel`, the
  audited `discardDeadLetters` and `pause`, `suspend`, `resumeSuspended`, `pushRaw`, `setRateLimit`, `clearRateLimit`,
  `rateLimits`, `query(scope, selector, descending)` and `resolveTaskId`) are abstract. Only code that implements
  `VardeAdmin` itself is affected.
- **Breaking:** `varde-feed`: `FeedHealthOnError` and `FeedHealthOnPause` are one enum, `FeedHealthAction`, with the same
  values (`DOWN`, `DEGRADED`, `IGNORE`). `FeedOptions.healthOnError` and `healthOnPause` take it; the Spring properties
  keep their names and values.
- **Breaking:** `varde-resilience`: `PrioritizingTaskLimiter.Builder` selects topics like `RateLimit` and
  `CircuitBreaker`: `topics(Class...)`, `topicNames(String...)` (was `topics(String...)`) and `appliesTo(BiPredicate)`
  (was `matching`). In all three builders `topics` and `topicNames` reject an empty list and blank names.
- **Breaking:** `varde-feed`: a `ReverseCursorSource` implements `readBackward(partition, cursor, stopAfter, max)`; the
  3-argument `readBackward` is a default that calls it with no `stopAfter`. A source that implemented only the 3-argument
  method must implement the 4-argument one, which now has no fallback for `Bounded` sources.
- **Breaking:** `varde-spring-boot-starter`: each module binds its own properties class: `VardeFeedProperties`
  (`varde.feed`), `VardeFlowProperties` (`varde.flow`), `VardeUiProperties` (`varde.ui`), `VardeRecurringProperties`
  (`varde.recurring`), `VardeAdminProperties` (`varde.admin`) and `VardeMetricsProperties` (`varde.metrics`).
  `VardeProperties` no longer has `getFeed()`, `getFlow()`, `getUi()`, `getRecurring()`, `getAdmin()` or
  `getMetrics()`; inject the new class instead. Property keys are unchanged. The feed's `poison-policy`, `dedup-scope`,
  `health-on-error` and `health-on-pause` bind to their enums, so an unknown value fails at startup.
- **Breaking:** `varde-spring-boot-starter`: the health, metrics and observation auto-configurations are three classes,
  `VardeHealthAutoConfiguration`, `VardeMetricsAutoConfiguration` and `VardeObservabilityAutoConfiguration`. Removed:
  `VardeFeedHealthAutoConfiguration`, `VardeFlowHealthAutoConfiguration`, `VardeQueueMetricsAutoConfiguration`,
  `VardeFeedMetricsAutoConfiguration`, `VardeFlowMetricsAutoConfiguration`, `VardeMicrometerAutoConfiguration`,
  `VardeObservationAutoConfiguration`, `VardeFeedMicrometerAutoConfiguration` and
  `VardeFeedObservationAutoConfiguration`. Update `spring.autoconfigure.exclude` entries that named them.
- The `varde-feed-parent` pom is no longer published: the `varde-feed*` modules inherit from `varde-parent` directly.
  Their artifact ids are unchanged.

### Added

- `varde-flow`, `varde-micrometer`, `varde-spring-boot-starter`: `FlowObserver` SPI (`VardeFlows.Builder.observer(...)`),
  automatic SLF4J MDC (`varde.flow`, `varde.runId`) during workflow activations, `MicrometerFlowObserver`
  (`varde.flow.activations`, `varde.flow.activation.duration`, `varde.flow.steps`, `varde.flow.step.duration`), and
  `ObservationFlowObserver` (`varde.flow.activation` and `varde.flow.step` Micrometer Observations), auto-configured by
  `VardeObservabilityAutoConfiguration`.
- `varde-flow`: `VardeFlows.TxClient` parity with `VardeFlows` — added `startOrSignal(...)`,
  `signal(workflow, businessKey, ...)`, and `cancel(workflow, businessKey, ...)` overloads for caller-managed JDBC
  transactions.
- `varde-recurring`, `varde-micrometer`, `varde-spring-boot-starter`: `VardeScheduler.list()`, `find(name)`,
  `triggerNow(name)` (returns `ScheduleInfo`), `SchedulerObserver` SPI, and `MicrometerSchedulerObserver`
  (`varde.recurring.fires`, `varde.recurring.fire.duration`, `varde.recurring.fire.failures`), auto-configured by
  `VardeObservabilityAutoConfiguration`.
- `varde-resilience`, `varde-micrometer`, `varde-spring-boot-starter`: `CircuitBreaker` manual controls (`reset`,
  `forceOpen`, `forceClose`), `states()`, and `StateChangeListener` (`Builder.onStateChange`,
  `addStateChangeListener`); `RateLimit.deferredCount()` / `gatedTopics()`; `PrioritizingTaskLimiter.waitingTopicCount()`
  / `deferredCount()`; and `VardeResilienceMetrics` (`varde.resilience.circuit_breaker.*`,
  `varde.resilience.rate_limit.*`, `varde.resilience.limiter.*`), auto-bound by `VardeMetricsAutoConfiguration`.
- `varde-core`: one schema migration for every module. `SchemaMigrator` applies the scripts of `varde-recurring`,
  `varde-feed` and `varde-workflow` with the core's when they are on the class path, and so do
  `SchemaMigrator.FLYWAY_LOCATION` (one Flyway location and history table) and `SchemaMigrator.LIQUIBASE_CHANGELOG`
  (one changelog). Also new: `SchemaMigrator.migrate(DataSource, String)`. See [Schema migration](docs/configuration.md#schema-migration).
- `varde-core`: `VardeAdmin.replay(long taskId)`, without `completedAt`; topic-class overloads of
  `reviveDeadLetters`, `discardDeadLetters`, `runNow`, `cancel`, `suspend` and `resumeSuspended` on task ids;
  `suspend(Selector)` without a reason; and `completedAfter` / `completedBefore` on `Selector.Builder`.
- `varde-micrometer`: `VardeFeedMetrics.builder(feeds)` and `VardeFlowMetrics.builder(flows)` with `refreshInterval`,
  `queryTimeout`, `backoffFactor` and `maxRefreshInterval`, plus `lastRefreshDuration()`, `nextRefreshDelay()` and
  public meter-name constants, as on `VardeQueueMetrics`.
- `varde-resilience`: `RateLimit.available` and `RateLimit.hasOverride` take a `TopicSpec` class.
- `varde-spring-boot-starter`: `varde.admin.query-timeout`, `varde.ui.request-timeout` and
  `varde.ui.max-concurrent-requests`; `VardeFeedConfigurer` and `VardeFlowConfigurer` beans adjust the
  `VardeFeeds.Builder` and `VardeFlows.Builder` before they are built.
- `varde-core`, `varde-spring-boot-starter`: transactional retention purge callbacks via `RetentionPurgeCallback`
  (`Varde.Builder.retentionPurgeCallback(...)` globally or per topic, or Spring `RetentionPurgeCallback` beans).
  Callbacks run on the exact JDBC connection and transaction that deletes expired `varde.task_outcome` or
  `varde.dead_letter` rows (`PurgeBatch` with `topic`, `target`, `outcome`, `taskIds`, `cutoff`), rolling back the
  whole batch if a callback fails.
- `varde-core`, `varde-spring-boot-starter`: queue-size health checks via `TopicHealthPolicy.maxQueueSize` (per-topic,
  `varde.defaults.health.max-queue-size` / `varde.topics.<name>.health.max-queue-size`) and
  `Varde.Builder.maxTotalQueueSize` (global across all topics, `varde.health.max-total-queue-size`), reporting
  `IssueKind.QUEUE_SIZE` and `IssueKind.TOTAL_QUEUE_SIZE`.
- `varde-feed`, `varde-spring-boot-starter`: paused-feed health reporting via `FeedHealthOnPause` (`IGNORE`,
  `DEGRADED`, `DOWN`) and `FeedOptions.pauseGracePeriod` (`varde.feed.defaults.health-on-pause`,
  `varde.feed.defaults.pause-grace-period`, and `varde.feed.feeds.<name>.*`). `VardeFeedHealthIndicator` surfaces
  degraded paused feeds as `UP` with `degraded: true` and down paused feeds as `DOWN`.
- `varde-feed`, `varde-feed-web`, `varde-feed-kafka`, `varde-micrometer`, `varde-ui`, `varde-spring-boot-starter`:
  - `ReverseCursorSource` support on `SqlFeeds` (`JdbcFeedSource`), `FeedLogSource` (published feeds), and `KafkaFeeds`,
    so `BACKWARD` and `BACKWARD_THEN_FORWARD` work out of the box on database tables, published feeds, and Kafka topics.
  - RFC 5005 sequential archive Atom reader (`WebFeeds.atomArchive(...)` / `AtomArchiveSource`) with forward/backward
    walking, `SeeksToLatest`, and `Bounded` replay.
  - Sequence-paged HTTP published feed format (`SequenceJsonFormat`) and matching client (`WebFeeds.publishedFeed(...)` /
    `PublishedFeedSource`) with forward/backward paging, bounds, time seek, and lag.
  - Per-request dynamic headers on web sources (`header(name, supplier)` and `headers(supplier)`), keeping the
    same-origin redirect rule for rotating tokens.
  - Composable source transforms (`CursorSource.map(...)` and `AckSource.map(...)`, preserving source capabilities) and
    batch-aware `FeedHandler.filterPage(List<E>)`.
  - Crash-safe run-scoped deduplication (`DedupScope.RUN`), persisted per backward pass in `varde.feed_run_dedup` inside
    each page commit transaction and cleared when the pass completes or resets, so restarts mid-scan do not re-emit
    older entries for keys already processed in that pass.
  - Continuous backward feed reading (`FeedDirection.BACKWARD`) and one-shot backward reading
    (`FeedDirection.BACKWARD_ONCE`), backed by a 3-point reverse cursor (`lower`/`current`/`upper`) and
    `ReverseCursorSource.fetchBackwardBetween(upper, lower, limit)` so each poll scans newest-to-oldest down to the
    previous high-water mark.
  - Per-entry savepoint poison handling on `CursorSource` feeds (`PoisonPolicy.DEAD_LETTER`, `skipFailing`, and
    `FeedHandler.onDeadLetter`).
  - Per-feed health and stop policies (`FeedHealthOnError.DOWN` / `DEGRADED` / `IGNORE`, `healthGracePeriod`,
    `maxConsecutiveFailures`, `FeedHandler.stopOnError`, and per-feed `retryPolicy`), configurable via `FeedOptions` and
    `varde.feed.defaults.*` / `varde.feed.feeds.<name>.*`.
  - `FeedObserver` SPI with `MicrometerFeedObserver` (`varde.feed.poll.duration`, `varde.feed.polls`,
    `varde.feed.entries.*`), `ObservationFeedObserver` (`varde.feed.poll` Micrometer Observations), and automatic SLF4J
    MDC (`varde.feed`, `varde.partition`, `varde.replay`) during feed and replay polls.
  - Full feed admin parity in `VardeFeedAdminController` (start/cancel replay, skip failing, feed-wide time seek) and
    `varde-ui` (`VardeUiServer.Builder.feeds(VardeFeeds)` plus per-partition pause/resume, poll now, peek, seek, replay,
    skip failing, dedup clear, reset, and complete in the dashboard).
- `varde-core`, `varde-spring-boot-starter`: head-of-line blocking for `SINGULAR` topics via `LaneBlocking` (`NONE`,
  `ON_DEAD_LETTER`, `ON_DEAD_LETTER_AND_SUSPENDED`), configurable through `TopicOptions.Builder.laneBlocking(...)` and
  `varde.defaults.lane-blocking` / `varde.topics.<name>.lane-blocking` (stored in `varde.topic` and versioned by
  `settingsVersion`). Paired with `Insertion.REPLACE` clearing `READY`/`SCHEDULED`/`SUSPENDED` and `dead_letter` tasks
  to unblock a key, and `Insertion.SUPERSEDE` (`Varde.supersede(...)`, `TopicClient.supersede(...)`) clearing only
  `READY` and `SCHEDULED` tasks.
- `varde-core`, `varde-spring-boot-starter`: optional per-topic SLA health checks via `TopicHealthPolicy`
  (`maxFailureRate`, `maxIdleTime`, `failureWindow`, `minSamples`) on `TopicOptions` and `varde.defaults.health.*` /
  `varde.topics.<name>.health.*`. Breaches mark `VardeHealth` as `DEGRADED`, populate `VardeHealth.topicIssues()`, and
  surface `topicIssues` on `VardeHealthIndicator`.
- `varde-resilience`: `PrioritizingTaskLimiter`, a shared node-wide worker permit pool across topics that hands freed
  permits to higher-priority topics first and supports reserved capacity tiers (`reserve(minPriority, permits)`) so
  batch or backfill topics cannot starve interactive ones on the same pod.
- `varde-core`: `BatchContext.afterCommit(succeeded)` runs after a batch's completion transaction commits and before
  `close()`, for best-effort post-commit side effects like cache invalidation or notifications. Runtime exceptions are
  logged without rolling back the commit or skipping remaining contexts.
- `varde-core`, `varde-spring-boot-starter`: audited dead-letter dismissal. `VardeAdmin.discardDeadLetters` overloads
  and `POST /varde/admin/topics/{topic}/dead-letters/discard` accept optional `reason` and `discardedBy` fields, stored
  in `task_outcome.system_meta` and exposed on `CompletedTask`, `TaskSummary`, and `varde.task_view`.
- `varde-core`, `varde-spring-boot-starter`: per-topic `DeadLetterAutoRevive` policy
  (`TopicOptions.Builder.deadLetterAutoRevive(...)`, Spring `varde.defaults.dead-letter-auto-revive.*` and
  `varde.topics.<name>.dead-letter-auto-revive.*`). Housekeeping revives due dead letters automatically after the
  configured delay up to `maxRevives` (or forever), skips paused topics, and resets the counter on manual revive.
- `varde-core`, `varde-spring-boot-starter`: `VardeAdmin.rateLimit(topic)` and HTTP `ETag`, `If-Match`, and
  `If-None-Match` support on `/varde/admin/rate-limits/{topic}` (`GET` returns `ETag` and `304 Not Modified`; `PUT` and
  `DELETE` return `412 Precondition Failed` on header mismatch while preserving `409 Conflict` for `expectedRevision`).
- `varde-bench`: `report --out=<file.html> <bundle>...` renders bundles as one self-contained HTML page with inline SVG
  charts, the commit and each run's environment fingerprint. `docs/benchmark-report.html` is generated with it.
- `varde-bench`: `--batch-size` and `--concurrency` set how load and `cost` runs claim (16 and 64 by default).
- `varde-bench`: `--handler-ms` makes each load-run handler call sleep, standing in for I/O.
- `varde-bench`: `--handler=batch` runs load and `cost` runs on a `BatchHandler`, one call per claimed batch.
- `varde-core`, `varde-micrometer`: pipelines. Implement `PipelineHandler<T>` or build one inline with
  `Pipeline.forTopic(MyTopic.class)` and chain `withEach`, `doEach`, `withEachConcurrent`, `doEachConcurrent`,
  `stepConcurrency`, `with`, `prefetch`, `deduplicate`, `deduplicateBy`, `skipIf`, `parallel`, `onCommit`,
  `onCommitBatch`, `sameKey`, `push`, `sendAtEnd`, `context`, `requireContext`, and `apply` (step names are optional).
  Every step receives a per-batch `Pipeline.Context` with
  `register`, `require`, and `probe` for batch-wide and per-task values (by type, by `(type, qualifier)`, or via
  `Pipeline.Context.Key`) as well as registered `BatchContext`s. Steps open
  `VardeObserver.openStepScope(topic, stepName)` (MDC `varde.step`, `varde.pipeline.step.duration`, and `varde.step`
  observations in `varde-micrometer`), attribute non-success `TaskEvent.Outcome`s via `step()`, and prefix persisted
  retry and dead-letter errors with `[step:<name>] `. A failing task retries alone, and
  `Pipeline.of(handler).handle(tasks)` runs the steps (including pipeline-local contexts) in a test without a database.
- `varde-core`, `varde-spring-boot-starter`: `TopicHandler.forTopic(...)`, `KeyTopicHandler.forTopic(...)` (backed by
  `KeyHandler`), and `BatchTopicHandler.forTopic(...)` bind a `TopicSpec` interface and `configure(opts -> ...)` inline
  without a dedicated handler class. `TopicHandlers.of(...)` groups related handlers for `Varde.Builder.handlers(...)`,
  `Varde.register(...)`, or a single Spring `@Bean` factory method.
- `varde-core`: `BatchSender<M>`, a `BatchContext` that collects messages while a batch runs and sends those of the
  successful tasks in one call at the end. Any handler can add to it; pipelines use `sendAtEnd`. It sends before the
  commit, so at least once. `Varde.start()` fails if a pipeline uses a sender that is not registered.
- `varde-flow`: durable workflows, a new module. Implement `WorkflowHandler<I, O>` and start a run with
  `flows.start(OrderWorkflow.class, businessKey, input)`, in the caller's transaction if there is one. Completed steps
  are journaled in Postgres and not repeated after a crash. Workflows have steps, exactly-once `transact`, durable
  sleeps, typed signals with timeouts, parallel branches, child workflows, compensations, `continueAsNew` and published
  state. `FlowAdmin` operates runs, `FlowTester` drives them on a test clock and replays them after every step, and
  `VardeFlowMetrics` reports them. See [docs/workflows.md](https://github.com/khopland/varde/blob/v0.3.0/docs/workflows.md).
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
- `varde-ui`: `allowedHosts` lets the dashboard be opened at other names than the host it listens on, as behind a proxy,
  and `requestTimeout` limits how long a request may take. In Spring, `varde.ui.allowed-hosts`.
- `varde-core`, `varde-flow`: `VardeAdmin.withQueryTimeout` and `FlowAdmin.withQueryTimeout` limit how long each
  statement may run. `FlowAdmin` has `cancel`, and `journal`, `signals`, `state` and `children` take a limit.
- `varde-feed`: `JdbcFeedSource.Builder.lagTimeout`, `KafkaSource.Builder.maxIdleConsumers`, deserializer suppliers for
  Kafka sources, and size limits for HTTP API responses and server-sent events.
- `varde-core`: `ExtensionContext.codecs()` and `transactionBinding()` expose the engine's codecs and
  transaction binding to companion modules, and `Task.revivedFrom()` names the dead letter a revived
  task came from.
- `varde-spring-boot-starter`: the jar includes configuration metadata, so editors complete and describe the `varde.*`
  properties.
- Every library jar declares an `Automatic-Module-Name`.
- `varde-ui`: suspended tasks. Topics and the overview count them, tasks can be filtered on them, and tasks can be
  suspended and resumed one at a time (`POST /api/tasks/{id}/suspend`, `/resume`) or in bulk
  (`POST /api/topics/{topic}/tasks/suspend`, `/resume`). `/api/topics` rows have a `suspended` count.
- `varde-spring-boot-starter`: with `varde.admin.enabled=true` and `varde-flow`, `VardeFlowAdminController` mounts
  `/varde/admin/flows` to list and inspect runs and to cancel, terminate, revive, retry, rerun and reset them. A
  `vardeFlow` health indicator is `DOWN` while runs are `STUCK` or `COMPENSATION_FAILED`.
- `varde-junit`: `TestTask.encoded(...)` round-trips a test payload through a `PayloadCodec` or `PayloadCodecs` so
  serialization issues surface in unit tests without a database.
- `varde-spring-boot-starter`: `@VardeTest` provides a `FlowTester` bean, and its reset also deletes workflow runs and
  feed state. `VardeTester.addAfterResetHook` and `wipeTables`, and `VardeFeeds.resetForTests`, support this.

### Schema

- **Breaking:** the schema changed inside `V001__varde_schema.sql` and `V001__varde_feed.sql`, with no migration from
  0.1.0 or from earlier unreleased builds: `SchemaMigrator` skips `V001` where it is already recorded, and Flyway and
  Liquibase report a changed checksum. On such a database the engine fails, for example with
  `column "paused_reason" of relation "topic" does not exist` or `column ss.epoch does not exist`. Drain the queue,
  drop Varde's schema and let this version create it again.
- **Breaking:** the module scripts moved into the core's directory and are numbered after it:
  `V002__varde_recurring.sql`, `V003__varde_feed.sql` and `V004__varde_workflow.sql` in
  `io/github/khopland/varde/db/`. Each records its version in `varde.schema_version`.
- **Breaking:** `varde.feed_run_seen_key` is gone. Run-scoped deduplication keys (`DedupScope.RUN`) are rows of
  `varde.feed_seen_key` with the new `run_scoped` column set, which is part of the primary key.
- `varde.topic.id` and `topic_id` columns widened from `smallint` to `int`.
- New columns `topic.replaceable` and `run_queue.replaceable`.
- New indexes: `run_queue_waiting_ident_idx` on the waiting tasks of replaceable topics, so `REPLACE` pushes and
  `cancelPending` there no longer scan the queue, and `task_outcome_topic_outcome_idx` for the retention purge. `run_queue_shard_ready_idx` now includes the identifier.
  `node_live_expires_idx` became `node_live_idx (id)`, so heartbeats are HOT updates. `run_queue`, `node` and
  `singular_shard` have their own autovacuum settings. An identifier that is too long for a Postgres index entry (about
  2,700 bytes) can now be refused on `FIFO` topics as it already was on `SINGULAR` ones.

### Fixed

- `varde-core`: `setRateLimit(..., expectedRevision = 0)` from two admins at once no longer lets the second overwrite
  the first's new override; the second now fails with `RateLimitConflictException` (`409` from the admin API).
- **Breaking:** `varde-spring-boot-starter`: `POST /varde/admin/flows/runs/{runId}/reset` requires `upToSeq`. A body
  of `{}` or a misspelled field used to read as `0` and drop the run's whole journal; it is now a `400 Bad Request`.
- `varde-flow`: `FlowTester.runToEnd` moves the clock for the timers and retry backoffs of child runs (at any depth)
  that the run waits on, instead of failing as if the run waited for a signal, and reports a `COMPENSATION_FAILED` run
  as such.
- `varde-recurring`: `CronExpression` implements `equals`, `hashCode` and `toString`, so two `RecurringSchedule`s with
  the same cron expression are equal. Expressions that select the same times are equal (`0 0 * * 0` and `0 0 * * 7`).
- `varde-ui`: peeking a feed whose entries Jackson can't serialize shows them with `toString()` instead of failing
  with a `500`. Filtering tasks by Done or Canceled asks the server for those outcomes, so they show even when the
  latest outcomes are all of another kind.
- `varde-spring-boot-starter`: GraalVM native images register reflection for the admin API's discard-dead-letters,
  seek-by-time and replay request bodies and for the dashboard's JSON records.
- `varde-spring-boot-starter`: the `vardeFeed` health indicator limits each query to 5 seconds and reports
  `degraded: true` while another feed is `DOWN`.
- `varde-micrometer`: `varde.feed.cursor.age.seconds` is measured against the database's clock (with the engine's
  clock offset) at the last refresh rather than the JVM's, and declares its base unit as seconds. New
  `FeedAdmin.databaseNow()` reads that clock.

- `varde-micrometer`: `VardeFeedMetrics` and `VardeFlowMetrics` no longer query Postgres on the Micrometer scrape
  thread. Like `VardeQueueMetrics`, they refresh on a daemon thread with adaptive backoff (the flow counts with a 5 s
  query timeout), and are now `AutoCloseable`: close them on shutdown when you use them without Spring. A
  `refreshInterval` under one second is raised to one second; call `refresh()` to read the latest state at once.
- `varde-feed`, `varde-recurring`: a failure to restore a connection's auto-commit no longer hides the exception
  that ended the transaction.
- `varde-resilience`: an `acrossNodes()` rate limit used before start or after close now records the deferred topic
  rather than the shared bucket's key in its local fallback bucket.
- `varde-junit`: `VardeTester.drain` wakes the workers of every engine it tests, not only the first, while waiting
  for claimable work.
- `varde-bench`: the per-sample `completedPerSec` in `series.jsonl` was always 0 once succeeded outcomes stopped being
  recorded, because it counted `task_outcome` inserts. It now counts the workers' executions.
- `varde-spring-boot-starter`: the dashboard got no `VardeFlows`, so its workflow actions were missing. The starter now
  passes the bean, and the AOT hints cover the flow admin types.
- `varde-core`, `varde-resilience`: `setRateLimit` and `clearRateLimit` only woke workers on the node they were called on,
  and not those a rate limit had already deferred, which waited out the old limit. They now wake deferred workers on
  every node, and a `RateLimit` with `syncFromDatabase` defers no longer than one sync interval.

- `varde-core`: a healthy node with the shortest allowed `nodeLease`, twice the heartbeat interval, fenced itself on its
  first heartbeats. It now tolerates one and a half intervals of silence, and heartbeats run at a fixed rate.
- `varde-core`: a task that had finished when `close()` began could be abandoned and run again on another node, because
  completing it was combined with a claim that is refused while draining. It is now completed on its own.
- `varde-core`: tasks pushed to a topic that another node had deleted, or whose creation had rolled back, were stored
  under an id no worker reads. The push now notices and creates the topic again.
- `varde-core`: `pushAll` with several kinds of drafts for one identifier could apply them out of order.
- `varde-core`: a `dedupKey` with a NUL character is refused with an `IllegalArgumentException`, like an identifier,
  instead of failing in Postgres.
- `varde-core`: shutdown. `ClaimGate` permits of tasks that were claimed but released unrun are returned. Every caller of
  `close()` waits until the engine has shut down, not only the first. A forced shutdown gives interrupted handlers two
  seconds to commit. A failed `start()` unregisters its node and can be retried cleanly.
- `varde-core`: a task cancelled while its handler decided to retry or wait was reported as `Retried` or `Later`; it is
  now `Cancelled`. Decisions on tasks the node no longer owned are reported as `LostClaim`.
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
- `varde-core`: claims no longer stall for up to a minute under sustained load. After an autovacuum
  `ANALYZE` that saw few ready rows, Postgres could plan a claim as a bitmap scan, which re-reads every
  dead index entry since the last vacuum on each claim, or as a read-and-sort of the whole ready set.
  At 1,800 tasks/s that reached 100M index entries read per 5 s. The claim, complete, fail, heartbeat
  and housekeeping statements now run on their generic plans with bitmap scans off, set
  transaction-locally in the same round trip, so the settings never reach the application's pooled
  connections. With `preferQueryMode=simple` the settings are not applied.
- `varde-feed`: a seek, or a reset to a position, of a `BACKWARD_THEN_FORWARD` feed that was still scanning backward went
  on backward from there. It now reads forward; `resetAndRestart` starts the scan over.
- `varde-feed`: replays. One whose poll could not be pushed, or was cancelled later, was left running forever. Replays
  now wait while their feed or partition is paused.
- `varde-feed`: `skipFailing` credit is spent in the same transaction as the skip, and one delivery's pushes are no
  longer announced before they are committed.
- `varde-feed`: a `LiveSource` no longer writes its cursor on every empty poll, unsubscribes from partitions that are no
  longer read even if the node reads no others, and can be opened again after a failed start. `PartitionedSource` closes
  a child source only when its last read has ended.
- `varde-feed`: a database table source accepts a schema together with an alias, starts below negative keys, and gives up
  counting its lag after 5 seconds.
- `varde-feed-web`: configured headers, such as `Authorization`, are not sent to another host that a feed redirects or links
  to. Responses, events and the work of one poll are bounded, and `file:` links and redirects from HTTPS to HTTP are
  refused.
- `varde-feed-kafka`: at most 8 idle consumers are kept, a consumer is no longer leaked when giving it back fails, it
  fetches no more records than the page takes, and closing one no longer closes the deserializers of the rest.
- `varde-feed-rabbitmq`: acknowledging a message received before a reconnect could acknowledge another one. It is now
  refused, and the message comes again.
- `varde-feed-sqs`: one failed batch no longer keeps the others from being acknowledged, and messages received before a
  failed call in the same read are given back at once.
- `varde-ui`: pausing or resuming a feed in the dashboard changed only a flag, so a poll under way could commit over it and
  a resume waited for the next one. It now does what `VardeFeeds.pause` and `resume` do, in one transaction.
- `varde-ui`: requests to an IPv6 address are accepted, and requests have limits on their time, their queries, the rows
  they return and their body.
- `varde-ui`: workflow counts include workflows without a handler on the node, the first run is no longer missing from
  `/api/flows/runs`, paging goes past 500 runs, and the buttons on a run are those that apply to its state. A bad
  `completedAt` gives HTTP 400 and a business key in use HTTP 409.
- `varde-spring-boot-starter`: a push joins the `@Transactional` transaction when Varde and the transaction manager see
  the same database through different `DataSource` wrappers, such as `LazyConnectionDataSourceProxy`. A push made while
  Varde's after-commit work runs gets a transaction of its own instead of using the one that just committed.
- `varde-spring-boot-starter`: `varde.enabled=false` also turns off the feed and heartbeat pool
  auto-configurations.
- `varde-micrometer`: cancelled tasks are counted, as `outcome=cancelled`, and the push observation covers the insert
  and its transaction, so a rollback marks it as failed.
- `varde-resilience`: a half-open `CircuitBreaker` no longer stops claiming for good when its probe ends without an
  outcome, for example because the payload could not be decoded or the task was released. An `Error` from a handler
  now counts as a failure.
- `varde-resilience`: `RateLimit` wakes deferred tasks and topics when a claim gives tokens back, `available(name)` no
  longer adds a bucket for an unknown name, slow recounts no longer run back to back, and one malformed override row no
  longer blocks the others. A `per` beyond about 292 years is refused.
- `varde-recurring`: resuming a paused schedule continues at its next regular time instead of firing at once for the
  time it was paused. This also goes for resuming it in the dashboard.
- `varde-recurring`: nodes no longer poll every 50 ms while another node fires the due schedules, a fixed rate keeps its
  phase after a failed fire, and each pass needs fewer round trips. The `schedule` table gets a `phase_at`
  column: `migrate()`, which the starter runs by default, adds it to a 0.1.0 table.
- `varde-recurring`: cron expressions accept `7/step` for the day of week, and a date that never comes, such as
  `0 0 31 2 *`, is refused when the expression is parsed.
- `varde-recurring`: `VardeScheduler.fireDueOnce()` waits for a fire already running in the same scheduler instead of
  skipping the schedules it holds.
- `varde-bom`: importing the BOM no longer pins the versions of third-party libraries, only Varde's own modules.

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

[Unreleased]: https://github.com/khopland/varde/compare/v0.5.0...HEAD
[0.5.0]: https://github.com/khopland/varde/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/khopland/varde/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/khopland/varde/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/khopland/varde/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/khopland/varde/releases/tag/v0.1.0
