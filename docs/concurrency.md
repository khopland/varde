# Adaptive concurrency and pool backpressure (`varde-concurrency`)

Static per-node `concurrency(16)` is easy to get wrong: scaling pods multiplies downstream load,
slow or rate-limiting downstreams trigger cascading timeouts, and background workers can saturate a
connection pool shared with live web requests.

`varde-concurrency` adds two `TopicExtension`s with **zero SQL changes** and **zero overhead on
topics they do not match**:

- **`AdaptiveConcurrency`**: adjusts effective concurrency dynamically between
  `[minConcurrency, maxConcurrency]` using AIMD backoff and Vegas/Gradient latency control, with
  optional soft cluster fair-share (`globalMaxConcurrency`) and integrated pool protection.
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
    .latencyTolerance(2.0)
    .protectPool(p -> p.maxUtilization(0.75).resumeUtilization(0.65))
    .build();

Varde varde = Varde.builder(dataSource)
    .extension(adaptive)
    .topic(Topics.WEBHOOKS, opts -> opts.concurrency(16), handler)
    .build();
```

Set `TopicOptions.Builder.concurrency(int)` at least as high as `maxConcurrency`: a `ClaimGate` can
only narrow a topic's configured concurrency.

### How it adapts

- **Additive ramp-up:** Every healthy, low-latency `Decision.Success` adds
  `additiveIncrease / currentLimit` to the limit, so one full concurrency window of healthy
  completions raises the limit by `+1` up to `maxConcurrency` (or the node's cluster fair share).
- **Multiplicative backoff & wave protection:** `Decision.Retry` (with `retryAfter` or matching
  `backpressureOn`), `TaskTimeoutException`, `InterruptedException`, and non-dead-lettered thrown
  exceptions multiply the limit by `backoffRatio` (always dropping at least 1 above
  `minConcurrency`) and start `backoffCooldown` (default `1 s`) so simultaneous failures in one
  in-flight wave cannot collapse the limit repeatedly.
- **`retryAfter` claim pause:** When a handler returns `Decision.retryAfter(delay, cause)` (for
  example HTTP 429 `Retry-After`), new claims pause for `min(delay, maxBackoffPause)` (default cap
  `5 s`) while already-in-flight tasks finish cleanly.
- **Vegas/Gradient latency control:** Measures handler duration with `ExtensionContext.clock()` and
  tracks an EWMA `smoothedRtt` alongside a slowly relaxing `baselineRtt`. Between
  `latencyHoldThreshold` (default `1.5x`) and `latencyTolerance` (default `2.0x`) ramp-up pauses;
  above `latencyTolerance` (when the current sample is also elevated) concurrency trims
  multiplicatively.
- **Exact permit accounting:** Permits are reserved in `ClaimGate.beforeClaim`, refunded in
  `afterClaim` on partial claims, zero claims, downstream gate deferrals, or DB errors, and
  released in `onBatchFinished` (including payload decode failures and handler exceptions).
- **Shared budget:** Call `.shared()` (with `.name(...)`) to enforce one adaptive concurrency budget
  across several topics hitting the same downstream service.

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

Before each claim, `PoolBackpressure` reads `ExtensionContext.poolUsage()` (pure in-memory reads on
HikariCP's `HikariPoolMXBean` or Agroal's metrics when enabled, plus Varde's short-window
`ConnectionWaits` spike tracker):

- **Shedding triggers** when `active / max >= maxUtilization` (default `75%`),
  `threadsAwaitingConnection > 0`, or Varde observed a pool-full wait `>= maxWait` (default
  `100 ms`).
- **Hysteresis:** Shedding stays active until utilization drops to or below `resumeUtilization`
  (default `maxUtilization - 0.10`) and wait pressure clears, preventing oscillation at the threshold.
- **Floor or defer:** `floorConcurrency(0)` (default) defers all claims on matching topics while
  shedding; `floorConcurrency(n)` or `floorFor(...)` throttles down to at most `n` in-flight tasks.
- **Immediate recovery:** Deferred topics wake automatically when pressure drops (on the next
  `deferDelay` check, via an optional `probeInterval`, or immediately via `refresh()`).
- **Unpooled data sources:** When `poolUsage()` is empty, claims proceed normally and diagnostics
  report `pool=unavailable`.

## Cluster-wide `globalMaxConcurrency(N)` tradeoffs

`AdaptiveConcurrency.Builder.globalMaxConcurrency(int)` divides a cluster cap `N` evenly across live
nodes processing the topic using `ExtensionContext.admin().cluster().nodes()` (cached for
`nodeRefreshInterval`, default `5 s`), assigning `N / nodes + (rank < N % nodes ? 1 : 0)` per node
so shares sum to `N`.

| Approach | Consistency | Extra hot-path round trips | Extra WAL / indexes | Core SQL / TLA+ impact |
|---|---|---|---|---|
| `globalMaxConcurrency(N)` fair-share (`varde-concurrency`) | Soft / eventual (converges within `nodeRefreshInterval` + `nodeLease`) | 0 (1 node-list read every 5 s) | None | None |
| `Ordering.FAIR` with a constant `fairnessKey` + `maxConcurrencyPerKey(N)` | Exact / linearizable | 0, but serializes claims on one advisory lock and forces `synchronousCommit = true` | Partial unique index update + WAL fsync on every claim/complete | None (available today, occupies `lane_key`) |

Use `globalMaxConcurrency(N)` for downstream protection and autoscaling safety. Use `Ordering.FAIR`
with `maxConcurrencyPerKey(N)` only when a strict linearizable cross-node cap is required even
across membership transitions.

## Spring Boot configuration

With `varde-spring-boot-starter` and `varde-concurrency` on the classpath, both extensions are
opt-in via `varde.concurrency.*` and `varde.pool-backpressure.*` (see
[configuration](configuration.md#modules)). You can also declare your own `AdaptiveConcurrency` or
`PoolBackpressure` `@Bean`s for custom predicates or per-topic floors.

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

- **`Varde.health()`**: both extensions report live state under
  `VardeHealth.extensionDiagnostics()`, including current limit vs ceiling, in-flight permits,
  smoothed/baseline RTT, active state (`NORMAL`, `COOLDOWN`, `BACKOFF_PAUSE`, `POOL_SHED`), and
  pool utilization.
- **Micrometer (`varde-micrometer`)**: `VardeConcurrencyMetrics` (auto-registered in Spring Boot)
  publishes `varde.concurrency.limit`, `varde.concurrency.in_flight`, `varde.concurrency.deferred`,
  `varde.concurrency.backpressure`, `varde.concurrency.latency_trims`,
  `varde.concurrency.pool_shed`, `varde.pool.backpressure.shedding`,
  `varde.pool.backpressure.utilization`, `varde.pool.backpressure.deferred`, and
  `varde.pool.backpressure.throttled`, all tagged with `limiter`.
