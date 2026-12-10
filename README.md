# Varde

A Postgres-native durable task queue for **Java 25 LTS**, **Postgres 17+**, **Spring Boot 4**, and **Jackson 3**.

## Architecture

- **Single protocol in `VOLATILE` PL/pgSQL (`varde._*`):** All scheduling, retry backoff, fencing, deduplication, and coalescing rules live once in Postgres — shared by JVM workers and the thin public [SQL API](#sql-api) (`varde.push`, CDC triggers, and the `register_node` / `heartbeat` / `claim` / `complete` / `fail` / `housekeep` worker protocol).
- **Vertical + horizontal table split:**
  - `varde.run_queue`: narrow hot scheduling rows with minimal partial indexes (zero planner GUC hacks).
  - `varde.task_body`: write-once partitioned `bytea` payload/headers store — never rewritten on claim, retry, or completion, joined via partition-pruned `(created_at, id)`.
  - `varde.dead_letter`: cold dead-lettered tasks isolated from `run_queue` heap and autovacuum.
  - `varde.task_outcome`: partitioned metadata-only completion log (replays join `task_body`).
- **Lock-free `push()` + 64-way sharded `SINGULAR` claiming:** Application `@Transactional` pushes are plain `INSERT`s — zero `40P01` push deadlocks and zero stalled completions behind slow user transactions.
- **Virtual threads + strict fencing:** Handlers run on Java 25 virtual threads holding no DB connection; every active-task mutation is fenced by `(task_id, claims)`; `task.onCommit(conn -> ...)` commits domain writes atomically with task completion.
- **Runtime hygiene:** Dedicated 2-connection Hikari heartbeat pool, single post-commit debounced `NOTIFY` (with `originNodeId` self-echo filtering), event-driven `next_wake_at` housekeeping, and `manage-partitions=false` for DML-only DB roles.

## Quick Start (Spring Boot 4)

Import `varde-bom` and add `varde-spring-boot-starter` (see [examples/quickstart](examples/quickstart)):

```java
// 1. Define a typed topic
public static final TopicRef<OrderPlaced> ORDERS = TopicRef.of("orders", OrderPlaced.class);

// 2. Push atomically inside your existing @Transactional service method
@Transactional
public void placeOrder(OrderPlaced order) {
    jdbc.update("INSERT INTO orders (id, status) VALUES (?, 'PENDING')", order.orderId());
    varde.push(TaskDraft.of(ORDERS, order.orderId(), order));
}

// 3. Register a virtual-thread handler with atomic domain completion via onCommit(...)
@Bean
VardeConfigurer vardeTopics() {
    return builder -> builder.topic(ORDERS, TopicOptions.builder()
        .ordering(Ordering.SINGULAR)
        .concurrency(4)
        .batchSize(10)
        .build(), task -> {
            // External calls happen with NO DB connection held
            task.onCommit(conn -> markOrderFulfilled(conn, task.payload().orderId()));
            return Decision.success();
        });
}
```

`concurrency` caps how many handlers of a topic run at once on a node. `batchSize` caps how many tasks one claim
takes; a claimed batch runs in parallel and never exceeds `concurrency`. For a `BatchHandler`, `concurrency` is the
number of batches in flight. Pushes through `varde.on(connection)` on a non-auto-commit connection wake workers only
after you call `afterCommit()` on the returned pusher; otherwise they wait for the next poll.

Idle workers elect a single poller per topic (rather than polling from every concurrency slot) and poll every
`pollInterval` (250 ms) only while the node's `LISTEN` connection is down. While it is up, pushes, completions, admin
actions, and housekeeping on any node wake workers directly, so an idle topic re-polls only once every
`listeningPollInterval` (2 s, never shorter than `pollInterval`) as a safety net. Topics fed mainly by SQL pushes or
CDC triggers, which do not notify, should set `listeningPollInterval` to their `pollInterval`.

A handler can enqueue follow-up work with `task.push(...)` / `task.pushAll(...)` / `task.coalesce(...)`. The drafts
are staged in memory and inserted inside the task's completion transaction only when it returns
`Decision.success()`, so a retry, dead letter, or lost claim never leaves orphaned children. Each child records
`parentId` and `rootId` lineage (also available as `task.parentId()` / `task.rootId()`). Ready children wake workers
on every node as soon as the completion commits, and delayed children wake the housekeeper.

```java
builder.topic(ORDERS, options, task -> {
    task.onCommit(conn -> markOrderPaid(conn, task.payload().orderId()));
    task.push(TaskDraft.of(SHIPMENTS, task.identifier(), new Ship(task.payload().orderId())));
    task.coalesce(CUSTOMER_STATS, task.payload().customerId(), null);
    return Decision.success();
});
```

Topic settings persisted in `varde.topic` (ordering, dead-letter lane blocking, group cap, retry policy, and retention)
are guarded by `TopicOptions.Builder.settingsVersion(int)` (default `0`). Bump `settingsVersion` when changing stored
settings: newer nodes upgrade the row, conflicting nodes at the same version fail startup fast, and older nodes
restarting during a rolling deploy leave the row intact while reporting `DEGRADED` in `health()` with every differing
field. Producer-only services can register `builder.producerTopic(ORDERS)` (without `TopicOptions`) to stay non-owning
and never overwrite consumer settings or report config drift.

## Batch Steps

A `Pipeline` splits a batch handler into typed sub-steps that share state for one batch through
identity-keyed handles (`TaskKey<V>` / `BatchKey<V>`), restricted scoped views (`TaskSupplement` /
`BatchSupplement`), and build-time dependency graph validation. It compiles into a plain
`BatchHandler`:

```java
static final TaskKey<Customer>      CUSTOMER = TaskKey.of("customer");
static final TaskKey<Score>         SCORE    = TaskKey.of("score");
static final BatchKey<ExchangeRates> RATES   = BatchKey.of("exchange-rates");

static final EachStep<OrderPlaced> VALIDATE = Steps.requireEach(CUSTOMER, (task, customer) ->
    customer.active() ? Decision.success() : Decision.filtered("customer inactive"));

builder.topicBatch(ORDERS, options, Pipeline.<OrderPlaced>builder()
    .provideBatchBy(CUSTOMER, t -> t.payload().customerId(), customers::fetchAll,
        Decision.filtered("no customer"))              // one fetch per batch; missing tasks filtered
    .provideBatch(RATES, _ -> ratesClient.today())
    .withEach(VALIDATE)                                // a task stopped here skips what follows
    .parallel(p -> p
        .provideEach(SCORE, CUSTOMER, (t, c) -> scorer.score(t.payload(), c))
        .withEach(AUDIT))
    .requireEach(CUSTOMER, SCORE, RATES, (task, customer, score, rates) -> {
        task.onCommit(conn -> save(conn, customer, score, rates));
        return Decision.success();
    })
    .build());                                         // validates key order, duplicates & parallel races
```

- **Typed, identity-keyed handles (`TaskKey<V>`, `BatchKey<V>`):** Scope is encoded in the key type
  and equality is object identity (`==`), so generic types like `TaskKey<List<Line>>` need no
  `TypeRef` and unrelated steps can never collide.
- **Total providers (`onMissing`):** `provideBatch` / `provideBatchBy` require an explicit decision
  for missing entries, so every active task downstream has a guaranteed non-null value. Use
  `TaskKey<Optional<V>>` only when absence is a valid downstream state.
- **Build-time DAG validation + restricted runtime views:** `Pipeline.Builder.build()` rejects
  missing providers, misordered steps, duplicate providers, and parallel read-write / write-write
  races with `PipelineValidationException`. Imperative steps using `TaskSupplement` or
  `BatchSupplement` declare `.requires(...)` / `.provides(...)` / `.caches(...)` and receive a view
  restricted strictly to those keys. Runtime contract violations (`SupplementException`) propagate
  in `Pipeline.run(...)` tests and dead-letter immediately in `Pipeline.handle(...)` (never retried).
- **Parallelism & single-flight caching:** `withEach` runs once per task on a virtual thread each
  (`Mode.SEQUENTIAL` for batch order). `parallel(...)` branches merge decisions with
  `Decision.merge` (most severe wins). Shared lazy caches declared with `.caches(KEY)` use
  single-flight `computeIfAbsent` outside map locks.
- **Reusable sub-pipelines:** Use `Pipeline.fragment()` + `withFragment(...)` for reusable segments
  with open requirements (validated when embedded into a top-level `Pipeline.builder().build()`), or
  `withPipeline(...)` for self-contained pipelines.
- **No checkpointing:** Everything in the supplement lives in memory for one batch, so a retried
  task runs every step again. `Decision.filtered(reason)` finishes a task as outcome `FILTERED` with
  no retry and without running its `onCommit` hooks.

Test a pipeline, a fragment, or a single step without a database using `TestTask` from `varde-junit`:

```java
var tasks = List.of(TestTask.of("o1", order1), TestTask.of("o2", order2));
var result = pipeline.run(tasks);
assertThat(result.decision(tasks.get(1))).isEqualTo(Decision.filtered("customer inactive"));

assertThat(VALIDATE.apply(tasks.get(0), TaskSupplement.of(CUSTOMER, inactiveCustomer)))
    .isEqualTo(Decision.filtered("customer inactive"));
```

## Encrypted Topics (`varde-crypto`)

`varde-crypto` keeps personal data out of Postgres: the payload, the raw identifier, the subject id, and sensitive
headers travel inside an AES-256-GCM envelope; the stored identifier is a per-subject HMAC token; errors are scrubbed
before they reach `dead_letter.last_error`; and `shred(subjectId)` makes every task of that subject unreadable
(handlers then cancel or dead-letter it, per `varde.crypto.on-shredded`).

With the starter, setting the keys is enough to get a `VardeCrypto` bean backed by `PostgresKeyStore`:

```yaml
varde:
  crypto:
    keks:                                  # base64, 32 bytes each; wrap the per-subject keys stored in Postgres
      kek-2026: ${VARDE_KEK_2026}
    subject-hash-key: ${VARDE_SUBJECT_HASH_KEY}   # base64, >= 32 bytes; hashes subject ids
```

Define your own `KeyWrapper` bean to keep KEKs in a KMS or Vault (the key store is still built from it), or your
own `KeyProvider` or `VardeCrypto` to replace the rest. Encrypted topics are registered on the wire topic, with
either a single-task handler or any batch handler, including a `Pipeline` written for the plaintext payload:

```java
@Bean
VardeConfigurer taxTopics(VardeCrypto crypto, Pipeline<TaxReturn> assess) {
    return b -> b
        .topic(VardeCrypto.wireTopic(NOTICES), options, crypto.decryptingHandler(NOTICES, task -> {
            mailer.send(task.sensitiveHeaders().get("email"), task.payload());
            return Decision.success();
        }))
        .topicBatch(VardeCrypto.wireTopic(RETURNS), options, crypto.decryptingBatchHandler(RETURNS, assess));
}

varde.push(crypto.encryptDraft(RETURNS, subjectId, rawIdentifier, taxReturn, Map.of("email", email)));
```

Inside a batch handler, `VardeCrypto.decrypted(task)` gives a step the subject, raw identifier, and sensitive headers.

The wrappers decide tasks so that nothing written back to Postgres can carry personal data:

- Retry and dead-letter errors are replaced by a scrubbed `RedactedException`, and `Decision.filtered(reason)` is
  recorded with the reason `Redacted`, because filter reasons land in `task_outcome.last_error` too.
- In a batch handler, `task.reportProgress(percent, message)` stores the percentage and drops the message. A
  single-task handler that calls `task.wireTask().reportProgress(...)` writes its message as given.
- A missing, malformed, or tampered envelope dead-letters. A `KeyProvider` failure (a database or KMS outage, or a
  misconfigured provider) retries with a scrubbed error, so tasks resume once the keys are reachable again.
- `PayloadCodecs.builtIn()` is always appended after the codecs you pass, so `String`, `byte[]`, and `Void` topics
  work alongside Jackson.

## Operations (`VardeAdmin` and `varde-ui`)

`varde.admin()` covers day-one operator work. Every action that makes work runnable announces the affected
topics through `NOTIFY`, so workers on other nodes wake immediately, even when the action runs on a node that
does not process the topic (a separate admin service or UI pod).

| Need | `VardeAdmin` |
|---|---|
| Inspect a topic | `stats`, `queuedTasks` (ready / scheduled / active, keyset-paged by task id), `activeTasks`, `deadLetters`, `recentOutcomes` |
| Find a task anywhere | `find(taskId)`, `searchByIdentifier` (queue, dead letters and outcomes, via `varde.task_view`) |
| Unstick work | `runNow` (scheduled -> ready), `reviveDeadLetters`, `reviveWithPayload` (codec-validated edit), `replay` (re-run a finished task) |
| Remove work | `cancel` (ready/scheduled tasks finish as `CANCELLED`; active tasks get a cancel request), `discardDeadLetters` |
| Stop a topic | `pause` / `resume` (cluster-wide; queued tasks keep their place) |
| Cluster state | `topics`, `nodes`, `queueSnapshots` |

`discardDeadLetters` records outcome `DISCARDED` with the last error and unblocks a `SINGULAR` key held by
`blockLaneOnDeadLetter(true)` without re-running the poison task. It deletes the dead letter's own payload copy,
so a discarded task can be replayed only while its original `task_body` partition is still retained.

The `varde-ui` dashboard exposes the same actions: per-topic queued tasks with run-now and cancel, dead letters
with revive and discard, outcome replay, pause/resume, identifier search, and node liveness. Every `POST` needs an
authorizer and the `X-Varde-Csrf` header, and `Host`/`Origin` are checked on every request.

## SQL API

Everything in `varde._*` is internal and may change between minor versions. `varde.push`, the CDC triggers, and
`varde.task_view` are the supported public SQL surface; the non-JVM worker protocol is experimental. Each function is
a thin wrapper over the same `varde._*` rules the JVM engine uses.

**Producing from SQL** (migrations, ad-hoc fixes, triggers):

```sql
SELECT varde.push('orders', 'order-42', convert_to('{"orderId":"order-42"}', 'UTF8'));      -- append
SELECT varde.push('orders', 'order-42', NULL, p_coalesce => true, p_run_at => now() + interval '5 minutes');

-- Transactional CDC: enqueue one JSON task per row change, in the writing transaction
SELECT varde.create_trigger('public.orders', 'orders-paid',
    p_events => ARRAY['INSERT', 'UPDATE'], p_insertion => 'coalesce', p_condition => 'NEW.status = ''PAID''');
SELECT varde.drop_trigger('public.orders', 'orders-paid');
```

SQL pushes never `NOTIFY` (that would take Postgres's global notify lock inside your transaction), so workers pick
them up on their next idle poll (every `listeningPollInterval`, 2 s by default, while `LISTEN` is connected). `varde.create_trigger` / `drop_trigger` run DDL and are revoked from `PUBLIC`.

**Inspecting:** `varde.task_view` is one row per task across `run_queue`, `dead_letter`, and `task_outcome`
(`state` is `ready`, `active`, `scheduled`, `dead_letter`, `succeeded`, `cancelled`, `expired`, `discarded`, or
`filtered`).

**Non-JVM workers (experimental):** a worker in any language can process a topic with the same guarantees as a JVM
node. These functions are not covered by 1.0 compatibility and may change in a minor release:

| Step | Function |
|---|---|
| Join | `varde.register_node(name, lease_ms)` returns a node id |
| Stay alive | `varde.heartbeat(node_id, lease_ms)` well within the lease; stop working if `alive` is false, and honour `cancel_requested_ids` |
| Take work | `varde.claim(topic, node_id, limit)` returns tasks with their `claims` token |
| Finish | `varde.complete(node_id, task_id, claims)` returns `false` when the claim was fenced; `varde.fail(node_id, task_id, claims, error, dead_letter, retry_in_ms)` returns `(applied, dead, next_run)` where `applied` is `false` when fenced |
| Housekeep | `varde.housekeep(limit)` promotes due delayed/retrying tasks, expires TTLs, and requeues dead nodes' tasks; sleep until `next_wake_at` (compare with the returned `server_now`) and call it again. Only needed when no JVM node is running, but safe alongside them |
| Leave | `varde.unregister_node(node_id)` requeues anything still active |

There is no SQL `later`, `filter`, progress, or batch API; those stay on the JVM `Task` / `Decision` API.

## 1.0 Scope

These are deliberate choices, not omissions:

- **No stored task outputs.** `task.onCommit(conn -> ...)` writes results, cursors, and domain state atomically with
  completion, and `task.push(...)` hands data to the next step. Stored outputs will be revisited only for a concrete
  consumer that needs them.
- **One retention setting.** `TopicOptions.succeededRetentionDays` governs `task_outcome` (and the `task_body` it
  points to) for every outcome. Dead letters have no expiry: they stay until revived or discarded.
- **Runtime floor.** Java 25 LTS, Spring Boot 4, Jackson 3, and Postgres 17+. Older JVMs, Jackson 2, and Postgres
  15/16 are not tested.
- **Ordering model.** `FIFO` and 64-shard `SINGULAR` (with `blockLaneOnDeadLetter` and `maxActivePerGroup`) are the
  only orderings in the SQL state machine; there are no lanes, flows/feeds, or `suspendedUntil`. Topic-level traffic
  controls (such as rate limiters and circuit breakers) can be built on top via the JVM `TopicExtension` API
  (`ClaimGate`, `TaskInterceptor`, `BatchInterceptor`) without modifying SQL claiming.

## Spring Boot Configuration (`varde.*`)

| Property | Default | Description |
|---|---|---|
| `varde.enabled` | `true` | Enable Varde auto-configuration |
| `varde.auto-start` | `true` | Auto-start workers, scheduler, and UI via `SmartLifecycle` |
| `varde.node-name` | hostname + PID | Identifier recorded in `varde.node` |
| `varde.migrate-schema` | `true` | Apply built-in SQL schema & functions on startup (`false` for Flyway/DML-only) |
| `varde.manage-partitions` | `true` | Auto-create/detach daily partitions (`false` when DBA/`pg_partman` manages DDL) |
| `varde.listen-notifications` | `true` | Cross-node debounced `LISTEN/NOTIFY` wake-ups |
| `varde.dedicated-heartbeat-pool` | `true` | Isolate heartbeats on a dedicated 2-connection Hikari pool |
| `varde.heartbeat-interval` | `5s` | Node lease renewal & orphan reconciliation interval |
| `varde.node-lease` | `30s` | Lease TTL before another node reclaims active tasks |
| `varde.shutdown-drain-timeout` | `30s` | Graceful drain window for in-flight handlers on shutdown |
| `varde.max-db-in-flight` | `16` | Max concurrent worker DB operations |
| `varde.max-payload-bytes` | `0` | Max encoded payload size in bytes on push (`0` = unlimited) |
| `varde.mdc-headers` | `[]` | SLF4J MDC keys propagated across task hops via `system_meta` (headers stay untouched) |
| `varde.processing.enabled` | `true` | Set `false` for push-only pods (no local workers or `LISTEN` connection) |
| `varde.processing.include` / `exclude` | `[]` | Topic names or `*` globs processed by this deployment (`exclude` wins; unmatched fails fast) |
| `varde.topics.<name>.*` | unset | Per-topic overrides (`concurrency`, `batch-size`, `ordering`, `poll-interval`, `listening-poll-interval`, `batch-deadline`, `retry.*`, etc.; unknown topic fails fast) |
| `varde.metrics.queue-gauges-enabled` | `true` | Expose cached per-topic queue depth and `oldest.ready`/`oldest.failing` gauges |
| `varde.metrics.queue-refresh-interval` | `10s` | Minimum interval between DB snapshots backing queue gauges |
| `varde.recurring.enabled` | `true` | Auto-configure `VardeScheduler` when `varde-recurring` is on classpath |
| `varde.recurring.migrate-schema` | inherits `varde.migrate-schema` | Auto-migrate `varde.schedule` table |
| `varde.recurring.prune-unregistered` | `false` | Delete DB schedules not present as Spring `RecurringSchedule` beans |
| `varde.ui.enabled` | `false` | Enable JDK 25 virtual-thread admin UI server (`varde-ui`) |
| `varde.ui.host` / `varde.ui.port` | `127.0.0.1` / `8085` | Bind host & port (non-loopback requires `bearer-token` or custom authorizer) |
| `varde.ui.bearer-token` | unset | Constant-time Bearer token enforced on all `/api/*` reads and writes |
| `varde.crypto.keks.<id>` | unset | Base64 32-byte KEKs; setting one auto-configures `KeyWrapper`, `PostgresKeyStore`, and `VardeCrypto` |
| `varde.crypto.active-kek-id` | the only KEK | KEK that wraps new subject keys (required with more than one) |
| `varde.crypto.subject-hash-key` | unset | Base64 key (>= 32 bytes) hashing subject ids; required for `PostgresKeyStore` |
| `varde.crypto.on-shredded` | `cancel` | `cancel` or `dead-letter` tasks whose subject has been shredded |
| `varde.crypto.migrate-schema` | inherits `varde.migrate-schema` | Auto-create the `varde.crypto_key` table |
| `varde.crypto.enabled` | `true` | Set `false` to skip the crypto auto-configuration |

## Modules

- `varde-bom` — Maven Bill of Materials aligning all Varde module versions.
- `varde-core` — Public API, Postgres SQL schema & functions, virtual-thread engine, batch-step `Pipeline`, `VardeObserver` + `system_meta` tracing, and optional Jackson 3 `TypeRef<T>` codec.
- `varde-spring-boot-starter` — Spring Boot 4 auto-configuration (`varde.*`), `@Transactional` push binding, Jackson 3 wiring, dedicated 2-connection Hikari heartbeat pool, Micrometer metrics, Actuator `VardeHealthIndicator`, optional `varde-recurring`/`varde-ui`/`varde-crypto` auto-wiring, and `SmartLifecycle`.
- `varde-junit` — Zero-config embedded Postgres JUnit 6 extension (`VardeExtension`, or `VardeExtension.withDataSource(...)` for an existing database) with a pre-migrated template DB and movable DB clock (`varde.clock_offset`); `VardeTester` (`ext.tester()`) for `drain` across delays and backoffs, `claimOnly` / `drainOnly` one pipeline hop at a time, `deliverTwice` idempotency checks, and assertions on pushed tasks; and `TestTask` for testing handlers and pipeline steps without a database.
- `varde-crypto` — Envelope-level AES-256-GCM encryption (KEK-wrapped DEKs, hashed subject IDs, payload + headers + raw identifier), per-subject shreddable HMAC-SHA256 identifier tokenization, error PII scrubbing, GDPR crypto-shredding, and decrypting wrappers for single-task and batch (`Pipeline`) handlers.
- `varde-recurring` — SQL-native cron (Vixie OR + DST-aware) & fixed-rate schedules backed by `varde.schedule` and `FOR UPDATE SKIP LOCKED` with per-row savepoint isolation.
- `varde-ui` — Zero-dependency JDK 25 virtual-thread admin HTTP API and web dashboard (strict CSP, Host/Origin/CSRF checks; queued tasks, dead letters, outcomes, search, nodes, and every `VardeAdmin` action above).
- `varde-bench` — End-to-end Postgres 17 benchmark harness (`FIFO`, 64-shard `SINGULAR`, `COALESCE`, WAL/task, and `LISTEN/NOTIFY` vs polling wake-up latency), plus a sustained-load mode that reports per-task database cost.
- `examples/quickstart` — Standalone Spring Boot 4 quickstart app importing `varde-bom`.

## Build, Test & Benchmark

```bash
mvn install
mvn verify -f examples/quickstart
mvn -pl varde-bench -am test-compile exec:java -Dexec.args="--tasks=5000"
```

`--duration=1h --rate=1000` switches `varde-bench` to sustained load: a fixed-rate FIFO/SINGULAR mix (with 2% retries)
for the given time, reporting push-to-start latency and, per task, transactions, WAL, `varde._*` function calls,
statements, table churn and autovacuum, `run_queue` index scans and sizes, and a 60-second `pg_walinspect` window
that attributes WAL records and B-tree inserts to each relation. Point it at a real server with `--jdbc-url`
(it enables `track_functions` and `pg_walinspect`, and uses `pg_stat_statements` when preloaded) and write the
numbers with `--json-out=<file>`. [`docs/benchmark-report.html`](docs/benchmark-report.html) has the latest results.

`SqlStateMachineRandomTest` (in `varde-junit`) runs seeded random sequences of every SQL state-machine operation
(push in all insertion modes, claim, complete, fail, later, filter, cancel, revive, discard, run-now, replay,
housekeeping, node loss, pause, and stale-token probes) against a small in-memory reference model, and compares every
`run_queue`, `dead_letter`, `task_outcome`, and node row after each step. CI runs 12 fixed seeds; the nightly
workflow runs 200 fresh seeds of 2,000 steps. To replay or extend a run locally:

```bash
mvn -pl varde-junit test -Dtest=SqlStateMachineRandomTest -Dvarde.random.seeds=count:50 -Dvarde.random.steps=2000
mvn -pl varde-junit test -Dtest=SqlStateMachineRandomTest -Dvarde.random.seeds=<seed> -Dvarde.random.steps=<step>
```

[`model/Shards.tla`](model/README.md) is a TLA+ model of the sharded `SINGULAR` claim protocol under
`READ COMMITTED`, checked with TLC in CI whenever the model or the SQL functions change. It checks that at most
one task per identifier runs, that claims keep the documented order, that no task is lost, and that nothing is
wedged once pushing stops.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
