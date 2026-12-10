# Varde

A Postgres-native durable task queue for **Java 25 LTS**, **Postgres 17+**, **Spring Boot 4**, and **Jackson 3**.

## Architecture

- **Single protocol in `VOLATILE` PL/pgSQL (`varde._*`):** All scheduling, retry backoff, fencing, deduplication, and coalescing rules live once in Postgres — shared by JVM workers and thin SQL worker wrappers (`varde.push`, `varde.claim`, `varde.complete`, `varde.fail`).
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

## Batch Steps

A `Pipeline` splits a batch handler into sub-steps that share state for the batch, the way skatt-task's
`CompositeTaskHandlerFactory` and `TaskSupplement` do. It builds into a plain `BatchHandler`:

```java
static final BatchStep<OrderPlaced> FETCH_CUSTOMERS = (tasks, s) -> {
    var byId = customers.fetchAll(tasks.stream().map(Task::identifier).toList());   // one fetch per batch
    tasks.forEach(t -> s.register(Customer.class, t, byId.get(t.identifier())));
    return Map.of();                                                                 // every task goes on
};
static final EachStep<OrderPlaced> VALIDATE = (task, s) ->
    s.require(Customer.class, task).active() ? Decision.success() : Decision.filtered("customer inactive");

builder.topicBatch(ORDERS, options, Pipeline.<OrderPlaced>builder()
    .withBatch(FETCH_CUSTOMERS)
    .withEach(VALIDATE)                             // a task stopped here skips the steps after it
    .parallel(p -> p.withEach(SCORE).withEach(ENRICH))
    .build());
```

- Steps run in order. Each one gets the tasks that every step before it let through with `Decision.success()`;
  any other decision stops the task and becomes its outcome. `parallel(...)` branches get the same tasks at the
  same time, and a task's decisions from them merge with `Decision.merge` (the most severe wins).
- `withEach` runs once per task, on a virtual thread each (`Mode.SEQUENTIAL` for one after another). `withBatch`
  runs once with all active tasks and returns decisions only for the tasks that should not go on.
- An exception retries the tasks it belongs to: one task for `withEach`, every task in the step for `withBatch`.
- The `Supplement` lives for one batch only: nothing is checkpointed, so a retried task runs every step again.
- `withPipeline(other)` reuses another pipeline's steps, to share them between topics.
- `Decision.filtered(reason)` finishes a task without doing its work, like skatt-task's `FILTER`: outcome
  `FILTERED`, the reason in `lastError`, no retry, and its `onCommit` hooks don't run.

Test a pipeline, or a single step, without a database using `TestTask` from `varde-junit`:

```java
var tasks = List.of(TestTask.of("o1", order1), TestTask.of("o2", order2));
var result = pipeline.run(tasks);
assertThat(result.decision(tasks.get(1))).isEqualTo(Decision.filtered("customer inactive"));

var s = new Supplement();
s.register(Customer.class, tasks.get(0), inactiveCustomer);
assertThat(VALIDATE.apply(tasks.get(0), s)).isEqualTo(Decision.filtered("customer inactive"));
```

| skatt-task | Varde |
|---|---|
| `CompositeTaskHandlerFactory` | `Pipeline.builder()`, registered with `topicBatch(...)` |
| `withEach*` / `with*` with dependencies | `withEach` / `withBatch` in order, `parallel(...)` for steps that don't depend on each other |
| `Mode.PARALLEL` / `SEQUENTIAL` | `Mode.PARALLEL` / `SEQUENTIAL` |
| `TaskSupplement` (`register`, `require`, `probe`, `suggest`, `Token`) | `Supplement`, same methods, `TypeRef` for generic types |
| `SUCCESS` / `FILTER` / `SUSPENSION` / `FAILURE` | `success()` / `filtered(reason)` / `later(delay)` / `retry(cause)` or `deadLetter(cause)` |
| `TaskContext` contributing to the commit | `task.onCommit(conn -> ...)` per task |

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
| `varde.recurring.enabled` | `true` | Auto-configure `VardeScheduler` when `varde-recurring` is on classpath |
| `varde.recurring.migrate-schema` | inherits `varde.migrate-schema` | Auto-migrate `varde.schedule` table |
| `varde.recurring.prune-unregistered` | `false` | Delete DB schedules not present as Spring `RecurringSchedule` beans |
| `varde.ui.enabled` | `false` | Enable JDK 25 virtual-thread admin UI server (`varde-ui`) |
| `varde.ui.host` / `varde.ui.port` | `127.0.0.1` / `8085` | Bind host & port (non-loopback requires `bearer-token` or custom authorizer) |
| `varde.ui.bearer-token` | unset | Constant-time Bearer token enforced on all `/api/*` reads and writes |

## Modules

- `varde-bom` — Maven Bill of Materials aligning all Varde module versions.
- `varde-core` — Public API, Postgres SQL schema & functions, virtual-thread engine, batch-step `Pipeline`, `VardeObserver` + `system_meta` tracing, and optional Jackson 3 `TypeRef<T>` codec.
- `varde-spring-boot-starter` — Spring Boot 4 auto-configuration (`varde.*`), `@Transactional` push binding, Jackson 3 wiring, dedicated 2-connection Hikari heartbeat pool, Micrometer metrics, Actuator `VardeHealthIndicator`, optional `varde-recurring`/`varde-ui` auto-wiring, and `SmartLifecycle`.
- `varde-junit` — Zero-config embedded Postgres JUnit 6 extension (`VardeExtension`) with a pre-migrated template DB and movable DB clock (`varde.clock_offset`), plus `TestTask` for testing handlers and pipeline steps without a database.
- `varde-crypto` — Envelope-level AES-256-GCM encryption (KEK-wrapped DEKs, hashed subject IDs, payload + headers + raw identifier), per-subject shreddable HMAC-SHA256 identifier tokenization, error PII scrubbing, and GDPR crypto-shredding.
- `varde-recurring` — SQL-native cron (Vixie OR + DST-aware) & fixed-rate schedules backed by `varde.schedule` and `FOR UPDATE SKIP LOCKED` with per-row savepoint isolation.
- `varde-ui` — Zero-dependency JDK 25 virtual-thread admin HTTP API and web dashboard (strict CSP, Host/Origin/CSRF checks, dead-letter revive, outcome replay).
- `varde-bench` — End-to-end Postgres 17 benchmark harness (`FIFO`, 64-shard `SINGULAR`, `COALESCE`, WAL/task, and `LISTEN/NOTIFY` vs polling wake-up latency).
- `examples/quickstart` — Standalone Spring Boot 4 quickstart app importing `varde-bom`.

## Build, Test & Benchmark

```bash
mvn install
mvn verify -f examples/quickstart
mvn -pl varde-bench -am test-compile exec:java -Dexec.args="--tasks=5000"
```

## License

Apache License 2.0 — see [LICENSE](LICENSE).
