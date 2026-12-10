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
- **Runtime hygiene:** Dedicated heartbeat DataSource support, single post-commit debounced `NOTIFY` (with `originNodeId` self-echo filtering), event-driven `next_wake_at` housekeeping, and `manage-partitions=false` for DML-only DB roles.

## Modules

- `varde-bom` — Maven Bill of Materials aligning all Varde module versions.
- `varde-core` — Public API, Postgres SQL schema & functions, virtual-thread engine, `VardeObserver` + `system_meta` tracing, and optional Jackson 3 `TypeRef<T>` codec.
- `varde-spring-boot-starter` — Spring Boot 4 auto-configuration (`varde.*`), `@Transactional` push binding, Jackson 3 wiring, dedicated 2-connection Hikari heartbeat pool, Micrometer metrics, Actuator `VardeHealthIndicator`, optional `varde-recurring`/`varde-ui` auto-wiring, and `SmartLifecycle`.
- `varde-junit` — Zero-config embedded Postgres JUnit 6 extension (`VardeExtension`) with a pre-migrated template DB and movable DB clock (`varde.clock_offset`).
- `varde-crypto` — Envelope-level AES-256-GCM encryption (payload + headers + raw identifier), deterministic HMAC-SHA256 identifier tokenization, error PII scrubbing, and Postgres-backed GDPR crypto-shredding.
- `varde-recurring` — SQL-native cron & fixed-rate schedules backed by `varde.schedule` and `FOR UPDATE SKIP LOCKED` (zero thundering herd, zero flat KV).
- `varde-ui` — Zero-dependency JDK 25 virtual-thread admin HTTP API and web dashboard (health, topic stats, dead-letter revive, outcome replay, authorizer hook).
- `varde-bench` — End-to-end Postgres 17 benchmark harness (`FIFO`, 64-shard `SINGULAR`, `COALESCE`, WAL/task, and `LISTEN/NOTIFY` vs polling wake-up latency).
- `examples/quickstart` — Standalone Spring Boot 4 quickstart app importing `varde-bom` (`@Transactional` push, `task.onCommit(...)`, recurring schedule, and UI).

## Build, Test & Benchmark

```bash
mvn install
mvn verify -f examples/quickstart
mvn -pl varde-bench -am test-compile exec:java -Dexec.args="--tasks=5000"
```
