# Adaptive concurrency and pool backpressure (`varde-concurrency`)

Static per-node `concurrency(16)` is easy to get wrong: scaling pods multiplies downstream load,
slow or rate-limiting downstreams trigger cascading timeouts, and background workers can saturate a
connection pool shared with live web requests.

`varde-concurrency` adds two `TopicExtension`s with **zero SQL changes** and **zero overhead on
topics they do not match**:

- **`AdaptiveConcurrency`**: adjusts effective concurrency dynamically between
  `[minConcurrency, maxConcurrency]` using AIMD backoff with start-timestamp wave protection,
  utilization-gated growth, opt-in short/long EWMA latency control, optional soft cluster
  fair-share (`globalMaxConcurrency`), and optional integrated pool protection.
- **`PoolBackpressure`**: watches Varde's read-only JDBC connection-pool metrics
  (`ExtensionContext.poolUsage()`, supporting HikariCP and Agroal) and automatically defers or
  throttles non-urgent worker claims before background work starves web traffic.

## Dependency

```xml
<dependency>
  <groupId>io.github.khopland.varde</groupId>
  <artifactId>varde-concurrency</artifactId>
</dependency>
```

## Adaptive concurrency

```java
AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
    .topics(Topics.WEBHOOKS)
    .minConcurrency(1)
    .initialConcurrency(4)
    .maxConcurrency(16)
    .globalMaxConcurrency(32) // optional: divides ceiling evenly across live nodes
    .backoffRatio(0.7)
    .protectPool(p -> p.maxUtilization(0.75).resumeUtilization(0.65))
    .build();

Varde varde = Varde.builder(dataSource)
    .extension(adaptive)
    .topic(Topics.WEBHOOKS, opts -> opts.concurrency(16), handler)
    .build();
```

Set `TopicOptions.Builder.concurrency(int)` at least as high as `maxConcurrency`: a `ClaimGate` can
only narrow a topic's configured concurrency. Runtime increases via `TopicAdmin.setConcurrency(int)`
do not raise `maxConcurrency` above what was resolved at startup (lowering still caps the worker).

For `BatchHandler` topics, concurrency is measured in **batches** (matching
`TopicOptions.concurrency()`), so full batches up to `batchSize` are claimed without throttling to
individual task counts.

### How it adapts

- **Utilization-gated additive ramp-up:** Every healthy `Decision.Success` adds
  `additiveIncrease / currentLimit` to the limit when at least `minUtilizationToGrow` (default
  `50%`) of the current limit is actively in flight—so trickle traffic never inflates the limit to
  an untested ceiling, while real load raises the limit by `+1` per full concurrency window up to
  `maxConcurrency` (or the node's cluster fair share).
- **Default backpressure signals:** Explicit `Decision.Retry` with `retryAfter`,
  `TaskTimeoutException`, non-cancel `InterruptedException` (from `executionTimeout` or
  `batchDeadline`), and transient/overload causes (`TimeoutException`, `IOException`,
  `SQLTransientException`, `RejectedExecutionException` anywhere in the cause chain). Ordinary
  application bugs (such as `NullPointerException`), `DeadLetter`, `Filtered`, `Cancelled`, and
  admin cancellations do **not** drop concurrency unless explicitly matched via `backpressureOn`.
  Note that Varde creates `TaskTimeoutException` after interceptors unwind; handlers that catch and
  swallow `InterruptedException` without rethrowing or returning a retryable cause are not detected
  as timeouts.
- **True wave-safe backoff & `retryAfter` pause:** Backpressure multiplies the limit by
  `backoffRatio` (always dropping at least `1` above `minConcurrency`) and records the drop
  timestamp (`lastDropAt`) plus `backoffCooldown` (default `1 s`). Tasks that started *before*
  `lastDropAt` belong to the previous wave and never cause cascading drops even if they finish
  several seconds later. Positive `Decision.Retry.retryAfter()` delays also pause new claims for
  `min(delay, maxBackoffPause)` (default cap `5 s`) while already-running tasks finish cleanly.
- **Batch failure threshold:** On `BatchHandler` topics, a batch triggers backpressure if any task
  returns an explicit `retryAfter` or at least `batchBackpressureThreshold` (default `50%`) of the
  batch fails with backpressure causes—so a single bad item in a 100-task batch does not throttle
  healthy throughput.
- **Opt-in latency control (`latencyControl(true)`):** Off by default so stationary variable or
  bimodal latencies never cause false throttling. When enabled, compares a short-window EWMA
  (`latencySmoothing`, default `0.25`) against a like-for-like long-window EWMA
  (`longLatencySmoothing`, default `0.02`) using monotonic `System.nanoTime()` durations. Between
  `latencyHoldThreshold` (default `1.5x`) and `latencyTolerance` (default `2.0x`) ramp-up holds;
  above `latencyTolerance` (when the current sample is also elevated) concurrency trims
  multiplicatively.
- **Exact permit accounting:** Permits are reserved in `ClaimGate.beforeClaim`, refunded in
  `afterClaim` on partial claims, zero claims, downstream gate deferrals, or DB errors, and
  released in `onBatchFinished` (including payload decode failures and handler exceptions).
- **Shared budget:** Call `.shared()` alongside an explicit `.name(...)` and `.maxConcurrency(...)`
  to enforce one adaptive concurrency budget across several topics hitting the same downstream.

## Database pool headroom protection

```java
PoolBackpressure poolGuard = PoolBackpressure.builder()
    .excludeTopics(Topics.URGENT_PAYMENTS)
    .maxUtilization(0.75)
    .resumeUtilization(0.65)
    .maxWait(Duration.ofMillis(100))
    .floorFor((topic, _) -> topic.equals("emails") ? 1 : 0)
    .build();

Varde varde = Varde.builder(dataSource)
    .extension(poolGuard)
    .build();
```

Before each claim, `PoolBackpressure` reads `ExtensionContext.poolUsage()` (cached per-`DataSource`
detection with in-memory reads on HikariCP's `HikariPoolMXBean` or Agroal's metrics when enabled,
plus Varde's 5-second `ConnectionWaits` spike window):

- **Shedding triggers** when `active / max >= maxUtilization` (default `75%`), callers wait on a
  *full* pool (`openConnections >= maximumSize && threadsAwaitingConnection > 0`, so a cold pool
  opening new connections does not shed falsely), or Varde observed a pool-full wait `>= maxWait`
  (default `100 ms`, minimum `50 ms`, retained for `5 s`).
- **Hysteresis & transition logging:** Shedding stays active until utilization drops to or below
  `resumeUtilization` (default `maxUtilization - 0.10`) and wait pressure clears. Engaging, clearing,
  and sustained shedding (> 30 s) are logged at `WARN`/`INFO`.
- **Floor & starvation safety valve:** `floorConcurrency(0)` (default) defers all claims on
  matching topics while shedding; `floorConcurrency(n)` or `floorFor(...)` throttles to `n`
  in-flight tasks (or batches). After `maxShedDuration` (default `30 s`; `Duration.ZERO` disables)
  with zero threads actively awaiting a connection, 1 trickle task/batch per topic is permitted so
  background work cannot starve indefinitely under sustained moderate-high baseline load.
- **Immediate recovery:** Deferred topics wake automatically when pressure drops (on the next
  `deferDelay` check, via an optional `probeInterval`, or immediately via `refresh()`).
- **Unsupported pools:** If `poolUsage()` is empty (unpooled `DataSource`, DBCP2, Tomcat JDBC, or
  Agroal with metrics disabled), a one-time `WARN` is logged at startup, claims proceed normally,
  and diagnostics report `pool=unavailable`.

## Cluster-wide `globalMaxConcurrency(N)` tradeoffs

`AdaptiveConcurrency.Builder.globalMaxConcurrency(int)` refreshes live cluster membership once per
extension on a single background timer (`nodeRefreshInterval`, default `5 s`—zero SQL on the claim
hot path) and divides `N` across live nodes handling any bound topic (`N / nodes + (rank < N % nodes ? 1 : 0)`).
When more than `N` nodes are live, nodes with rank `>= N` receive a share of `0` and defer so total
cluster shares sum to `N`. Note that `ClusterAdmin.nodes()` returns up to the 200 newest node rows,
so this soft cap is designed for clusters well below 200 active nodes.

| Approach | Consistency | Extra hot-path round trips | Extra WAL / indexes | Core SQL / TLA+ impact |
|---|---|---|---|---|
| `globalMaxConcurrency(N)` fair-share (`varde-concurrency`) | Soft / eventual (converges within `nodeRefreshInterval` + `nodeLease`) | 0 (1 background node-list query per extension every 5 s) | None | None |
| `Ordering.FAIR` with a constant `fairnessKey` + `maxConcurrencyPerKey(N)` | Exact / linearizable | 0, but serializes claims on one advisory lock and forces `synchronousCommit = true` | Partial unique index update + WAL fsync on every claim/complete | None (available today, occupies `lane_key`) |

Use `globalMaxConcurrency(N)` for downstream protection and autoscaling safety. Use `Ordering.FAIR`
with `maxConcurrencyPerKey(N)` only when a strict linearizable cross-node cap is required even
across membership transitions.

## Spring Boot configuration

With `varde-spring-boot-starter` and `varde-concurrency` on the classpath, both extensions are
opt-in via `varde.concurrency.*` and `varde.pool-backpressure.*` (see
[configuration](configuration.md#modules)). You can also declare your own `AdaptiveConcurrency` or
`PoolBackpressure` `@Bean`s (give each instance a distinct `name(...)` when registering more than
one so metrics do not collide).

```yaml
varde:
  pool-backpressure:
    enabled: true
    max-utilization: 0.75
    resume-utilization: 0.65
    exclude-topics: [urgent-payments]
  concurrency:
    enabled: true
    topics: [webhooks]
    min-concurrency: 1
    initial-concurrency: 4
    max-concurrency: 16
    global-max-concurrency: 32
```

## Health and metrics

- **`Varde.health()`**: both extensions report pure read-only state under
  `VardeHealth.extensionDiagnostics()`, including current limit vs ceiling, in-flight permits,
  short/long RTT, active state (`NORMAL`, `COOLDOWN`, `BACKOFF_PAUSE`, `POOL_SHED`), shedding
  transitions, and pool utilization.
- **Micrometer (`varde-micrometer`)**: `VardeConcurrencyMetrics` (auto-registered in Spring Boot)
  publishes per-topic gauges (`varde.concurrency.limit`, `varde.concurrency.in_flight`,
  `varde.concurrency.rtt.seconds`, `varde.concurrency.state` tagged with `limiter` and `topic`),
  limiter counters (`varde.concurrency.deferred`, `varde.concurrency.backpressure`,
  `varde.concurrency.latency_trims`, `varde.concurrency.pool_shed`), and pool backpressure meters
  (`varde.pool.backpressure.shedding`, `varde.pool.backpressure.utilization`,
  `varde.pool.backpressure.shed_transitions`, `varde.pool.backpressure.deferred`,
  `varde.pool.backpressure.throttled`).
