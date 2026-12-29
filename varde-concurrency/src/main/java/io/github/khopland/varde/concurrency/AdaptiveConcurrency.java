package io.github.khopland.varde.concurrency;

import java.io.IOException;
import java.sql.SQLTransientException;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskTimeoutException;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.BatchInterceptor;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Adaptive per-node (or cluster-fair-share) concurrency limiter for Varde topics, combining AIMD
 * backoff with opt-in short/long EWMA latency control and optional database connection-pool
 * headroom protection.
 *
 * <pre>{@code
 * AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
 *     .topics(WEBHOOKS)
 *     .minConcurrency(1)
 *     .maxConcurrency(16)
 *     .initialConcurrency(4)
 *     .protectPool(PoolHeadroom.defaults())
 *     .build();
 * Varde.builder(dataSource).extension(adaptive)...
 * }</pre>
 *
 * <p>Built purely on {@link ClaimGate}, {@link TaskInterceptor}, and {@link BatchInterceptor}:
 * zero SQL changes and zero hot-path overhead on topics it does not match.
 *
 * <p>Note that a {@link ClaimGate} can only narrow a topic's configured
 * {@link TopicOptions#concurrency()}; set {@code TopicOptions.Builder.concurrency(int)} at least
 * as high as {@link Builder#maxConcurrency(int)} so workers have enough slots to ramp up. For
 * {@link io.github.khopland.varde.BatchHandler} topics, concurrency is measured in batches (matching
 * {@link TopicOptions#concurrency()}), allowing full batches up to {@code batchSize}. Runtime
 * increases via {@link io.github.khopland.varde.TopicAdmin#setConcurrency(int)} do not raise
 * {@code maxConcurrency} above what was resolved at startup.
 */
public final class AdaptiveConcurrency implements TopicExtension {

    static final String SHARED_KEY = "";
    private static final Logger log = LoggerFactory.getLogger(AdaptiveConcurrency.class);

    private final String name;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final boolean shared;
    private final int minConcurrency;
    private final @Nullable Integer maxConcurrency;
    private final @Nullable Integer initialConcurrency;
    private final @Nullable Integer globalMaxConcurrency;
    private final Duration nodeRefreshInterval;
    private final double backoffRatio;
    private final double additiveIncrease;
    private final double minUtilizationToGrow;
    private final Duration backoffCooldown;
    private final Duration maxBackoffPause;
    private final boolean honorRetryAfter;
    private final Duration deferDelay;
    private final boolean latencyControlEnabled;
    private final double latencyTolerance;
    private final double latencyHoldThreshold;
    private final double latencySmoothing;
    private final double longLatencySmoothing;
    private final int minLatencySamples;
    private final Duration minLatencyFloor;
    private final double batchBackpressureThreshold;
    private final Predicate<Throwable> backpressurePredicate;
    private final @Nullable PoolHeadroomGuard poolGuard;

    private final AtomicBoolean started = new AtomicBoolean();
    private final Map<String, AimdVegasLimiter> limiters = new ConcurrentHashMap<>();
    private final Set<String> gatedTopics = ConcurrentHashMap.newKeySet();
    private final List<Consumer<String>> limiterListeners = new CopyOnWriteArrayList<>();

    private volatile @Nullable ExtensionContext context;
    private volatile @Nullable ScheduledExecutorService clusterRefreshExecutor;
    private volatile @Nullable List<VardeAdmin.NodeInfo> lastClusterNodes;
    private volatile @Nullable Duration lastRefreshClockOffset;
    private volatile boolean clusterRefreshFailed;

    private AdaptiveConcurrency(Builder builder) {
        this.name = builder.name != null ? builder.name : "adaptive-concurrency";
        this.appliesTo = builder.appliesTo;
        this.shared = builder.shared;
        this.minConcurrency = builder.minConcurrency;
        this.maxConcurrency = builder.maxConcurrency;
        this.initialConcurrency = builder.initialConcurrency;
        this.globalMaxConcurrency = builder.globalMaxConcurrency;
        this.nodeRefreshInterval = builder.nodeRefreshInterval;
        this.backoffRatio = builder.backoffRatio;
        this.additiveIncrease = builder.additiveIncrease;
        this.minUtilizationToGrow = builder.minUtilizationToGrow;
        this.backoffCooldown = builder.backoffCooldown;
        this.maxBackoffPause = builder.maxBackoffPause;
        this.honorRetryAfter = builder.honorRetryAfter;
        this.deferDelay = builder.deferDelay;
        this.latencyControlEnabled = builder.latencyControlEnabled;
        this.latencyTolerance = builder.latencyTolerance;
        this.latencyHoldThreshold = builder.latencyHoldThreshold;
        this.latencySmoothing = builder.latencySmoothing;
        this.longLatencySmoothing = builder.longLatencySmoothing;
        this.minLatencySamples = builder.minLatencySamples;
        this.minLatencyFloor = builder.minLatencyFloor;
        this.batchBackpressureThreshold = builder.batchBackpressureThreshold;
        this.backpressurePredicate = builder.backpressurePredicate;
        this.poolGuard = builder.poolHeadroom != null ? new PoolHeadroomGuard(this.name, builder.poolHeadroom) : null;
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Default transient/overload cause classifier used when {@link Builder#backpressureOn} is not
     * customized: matches {@link TaskTimeoutException}, {@link TimeoutException}, {@link IOException},
     * {@link SQLTransientException}, and {@link RejectedExecutionException} anywhere in the cause
     * chain, ignoring ordinary application bugs such as {@link NullPointerException}.
     */
    public static boolean isDefaultBackpressureCause(Throwable cause) {
        Throwable current = cause;
        int depth = 0;
        while (current != null && depth++ < 16) {
            if (current instanceof TaskTimeoutException
                    || current instanceof TimeoutException
                    || current instanceof IOException
                    || current instanceof SQLTransientException
                    || current instanceof RejectedExecutionException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public boolean appliesTo(String topic, TopicOptions options) {
        return appliesTo.test(topic, options);
    }

    @Override
    public void onStart(ExtensionContext context) {
        if (!started.compareAndSet(false, true)) {
            throw new IllegalStateException(
                "AdaptiveConcurrency '" + name + "' is already attached to a running Varde instance; "
                    + "create a separate instance per Varde engine");
        }
        stopClusterRefresh();
        limiters.clear();
        gatedTopics.clear();
        lastClusterNodes = null;
        lastRefreshClockOffset = null;
        clusterRefreshFailed = false;
        if (poolGuard != null) {
            poolGuard.reset();
        }
        this.context = context;
        if (poolGuard != null) {
            poolGuard.evaluate(context);
        }
        if (globalMaxConcurrency != null) {
            refreshClusterInternal(context);
            ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon(true).name("varde-" + name + "-cluster").factory());
            clusterRefreshExecutor = exec;
            long periodMs = Math.max(1L, nodeRefreshInterval.toMillis());
            var _ = exec.scheduleWithFixedDelay(this::scheduledClusterRefresh, periodMs, periodMs, TimeUnit.MILLISECONDS);
        }
    }

    @Override
    public void onClose() {
        stopClusterRefresh();
        context = null;
        started.set(false);
    }

    private void stopClusterRefresh() {
        ScheduledExecutorService exec = clusterRefreshExecutor;
        clusterRefreshExecutor = null;
        if (exec != null) {
            exec.shutdownNow();
        }
    }

    private void scheduledClusterRefresh() {
        ExtensionContext active = context;
        if (active == null) {
            return;
        }
        try {
            refreshClusterInternal(active);
        } catch (Throwable t) {
            if (t instanceof VirtualMachineError || t instanceof LinkageError) {
                throw t;
            }
            log.warn("Cluster membership refresh failed for '{}': {}", name, t.toString());
        }
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        AimdVegasLimiter limiter = limiterFor(topic, options);
        return new ClaimGate() {
            @Override
            public ClaimPermit beforeClaim(int maxTasks) {
                ExtensionContext active = context;
                if (active == null) {
                    return ClaimPermit.defer(deferDelay);
                }
                // In virtual-clock tests, advancing clockOffset triggers a deterministic cluster refresh
                // without ever running SQL on the claim path in production (where clockOffset is always ZERO).
                if (globalMaxConcurrency != null && !active.clockOffset().equals(lastRefreshClockOffset)) {
                    refreshClusterInternal(active);
                }
                PoolHeadroomGuard.Assessment poolAssessment = evaluatePool(active);
                return limiter.beforeClaim(topic, maxTasks, active.clock().instant(), poolAssessment);
            }

            @Override
            public void afterClaim(int allowed, int claimed) {
                limiter.afterClaim(allowed, claimed);
            }

            @Override
            public void onBatchFinished(int claimed) {
                limiter.onBatchFinished(claimed, context);
            }
        };
    }

    @Override
    public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
        AimdVegasLimiter limiter = limiterFor(topic, options);
        return (task, next) -> {
            ExtensionContext active = context;
            Instant startedAt = active != null ? active.clock().instant() : null;
            Duration startOffset = active != null ? active.clockOffset() : Duration.ZERO;
            long startNanos = System.nanoTime();

            Decision decision;
            try {
                decision = next.proceed();
            } catch (Throwable t) {
                if (active != null && startedAt != null) {
                    safelyObserve(() -> observeFailure(limiter, options.retryPolicy(), task, t, startedAt, active));
                }
                throw t;
            }
            if (decision != null && active != null && startedAt != null) {
                Duration elapsed = measureElapsed(startNanos, startedAt, startOffset, active);
                safelyObserve(() -> observeDecision(limiter, decision, elapsed, startedAt, active));
            }
            return decision;
        };
    }

    @Override
    public BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
        AimdVegasLimiter limiter = limiterFor(topic, options);
        return (batch, next) -> {
            ExtensionContext active = context;
            Instant startedAt = active != null ? active.clock().instant() : null;
            Duration startOffset = active != null ? active.clockOffset() : Duration.ZERO;
            long startNanos = System.nanoTime();

            Map<Long, Decision> decisions;
            try {
                decisions = next.proceed();
            } catch (Throwable t) {
                if (active != null && startedAt != null) {
                    boolean cancelOrShutdown = batch.stream().anyMatch(AdaptiveConcurrency::isCancelOrShutdown);
                    safelyObserve(() -> observeBatchFailure(
                        limiter, options.retryPolicy(), cancelOrShutdown, t, startedAt, active));
                }
                throw t;
            }
            if (active != null && startedAt != null && !batch.isEmpty()) {
                Duration elapsed = measureElapsed(startNanos, startedAt, startOffset, active);
                safelyObserve(() -> observeBatch(limiter, batch, decisions, elapsed, startedAt, active));
            }
            return decisions;
        };
    }

    /**
     * Re-evaluates pool headroom (when {@link Builder#protectPool(PoolHeadroom)} is enabled) and
     * immediately wakes waiting workers across all limiters if pressure has dropped.
     *
     * @return {@code true} if pool shedding is currently active, {@code false} otherwise
     */
    public boolean refreshPool() {
        ExtensionContext active = context;
        if (active == null || poolGuard == null) {
            return false;
        }
        PoolHeadroomGuard.Assessment assessment = evaluatePool(active);
        return assessment != null && assessment.shedding();
    }

    /**
     * Immediately refreshes cluster membership for all active limiters when
     * {@link Builder#globalMaxConcurrency(int)} is configured, waking waiting topics if this node's
     * fair-share ceiling increased.
     */
    public void refreshCluster() {
        ExtensionContext active = context;
        if (active == null || globalMaxConcurrency == null) {
            return;
        }
        refreshClusterInternal(active);
    }

    /**
     * Registers a callback invoked with each limiter key (topic name, or {@code "shared"} in shared
     * mode) as topics are bound, replaying any keys already bound. Used by {@code varde-micrometer}
     * to bind per-topic gauges with bounded cardinality.
     */
    public void onLimiterBound(Consumer<String> listener) {
        Objects.requireNonNull(listener, "listener");
        limiterListeners.add(listener);
        for (String key : limiters.keySet()) {
            listener.accept(labelFor(key));
        }
    }

    /**
     * Returns a pure, read-only immutable snapshot for {@code topic} (or the shared limiter), or
     * {@code null} if unseen.
     */
    public @Nullable ConcurrencySnapshot snapshot(String topic) {
        Objects.requireNonNull(topic, "topic");
        AimdVegasLimiter limiter = limiters.get(shared ? SHARED_KEY : topic);
        return limiter != null ? limiter.snapshot(context) : null;
    }

    /** Returns a pure, read-only immutable snapshot for {@code topic}, or {@code null} if unseen. */
    public @Nullable ConcurrencySnapshot snapshot(TopicRef<?> topic) {
        return snapshot(Objects.requireNonNull(topic, "topic").name());
    }

    /**
     * Returns a pure, read-only snapshot for a limiter label emitted to {@link #onLimiterBound(Consumer)}
     * (topic name, or {@code "shared"}).
     */
    public @Nullable ConcurrencySnapshot snapshotByLabel(String label) {
        Objects.requireNonNull(label, "label");
        AimdVegasLimiter limiter = limiters.get(shared && "shared".equals(label) ? SHARED_KEY : label);
        return limiter != null ? limiter.snapshot(context) : null;
    }

    /**
     * Current adaptive limit for {@code topic}, or {@code 0} if the topic has not been initialized
     * yet or its cluster fair share is currently {@code 0} (use {@link #snapshot(String)} to
     * distinguish uninitialized topics).
     */
    public int limit(String topic) {
        ConcurrencySnapshot snap = snapshot(topic);
        return snap != null ? snap.currentLimit() : 0;
    }

    /** Current adaptive limit for {@code topic}. */
    public int limit(TopicRef<?> topic) {
        return limit(Objects.requireNonNull(topic, "topic").name());
    }

    /** Current in-flight claimed tasks tracked for {@code topic}. */
    public int inFlight(String topic) {
        ConcurrencySnapshot snap = snapshot(topic);
        return snap != null ? snap.inFlight() : 0;
    }

    /** Current in-flight claimed tasks tracked for {@code topic}. */
    public int inFlight(TopicRef<?> topic) {
        return inFlight(Objects.requireNonNull(topic, "topic").name());
    }

    /** True when all matching topics share a single concurrency budget on this node. */
    public boolean isShared() {
        return shared;
    }

    /** Snapshot of topics currently gated by this extension on this node. */
    public Set<String> gatedTopics() {
        return Set.copyOf(gatedTopics);
    }

    /** Sum of current adaptive limits across all active limiters managed by this extension. */
    public int totalLimit() {
        int sum = 0;
        for (AimdVegasLimiter limiter : limiters.values()) {
            sum += limiter.currentLimit();
        }
        return sum;
    }

    /** Sum of current in-flight claimed tasks across all active limiters managed by this extension. */
    public int totalInFlight() {
        int sum = 0;
        for (AimdVegasLimiter limiter : limiters.values()) {
            sum += limiter.inFlight();
        }
        return sum;
    }

    /** Total claims deferred across all active limiters managed by this extension. */
    public long deferredCount() {
        long sum = 0L;
        for (AimdVegasLimiter limiter : limiters.values()) {
            sum += limiter.deferredClaims();
        }
        return sum;
    }

    /** Total backpressure events (explicit retries/timeouts/failures and latency trims) observed. */
    public long backpressureCount() {
        long sum = 0L;
        for (AimdVegasLimiter limiter : limiters.values()) {
            sum += limiter.backpressureEvents();
        }
        return sum;
    }

    /** Total concurrency trims triggered by rising handler latency relative to long-window RTT. */
    public long latencyTrimCount() {
        long sum = 0L;
        for (AimdVegasLimiter limiter : limiters.values()) {
            sum += limiter.latencyTrimEvents();
        }
        return sum;
    }

    /** Total claims deferred or floored due to integrated database pool headroom pressure. */
    public long poolShedCount() {
        long sum = 0L;
        for (AimdVegasLimiter limiter : limiters.values()) {
            sum += limiter.poolShedEvents();
        }
        return sum;
    }

    /** Pure read-only diagnostics for {@code Varde.health()}; never queries the pool or wakes workers. */
    @Override
    public Map<String, String> diagnostics() {
        Map<String, String> out = new LinkedHashMap<>();
        ExtensionContext active = context;
        if (poolGuard != null) {
            PoolHeadroomGuard.Assessment assessment = poolGuard.lastAssessment();
            out.put("pool", PoolHeadroomGuard.formatUsage(assessment.usage())
                + (assessment.shedding() ? " [SHEDDING: " + assessment.reason() + "]" : ""));
        }
        for (Map.Entry<String, AimdVegasLimiter> entry : limiters.entrySet()) {
            out.put(labelFor(entry.getKey()), entry.getValue().formatDiagnostic(active));
        }
        return out;
    }

    private PoolHeadroomGuard.@Nullable Assessment evaluatePool(ExtensionContext active) {
        if (poolGuard == null) {
            return null;
        }
        PoolHeadroomGuard.Assessment assessment = poolGuard.evaluate(active);
        if (assessment.recovered()) {
            for (AimdVegasLimiter limiter : limiters.values()) {
                limiter.wakeWaiting(active);
            }
        }
        return assessment;
    }

    private void refreshClusterInternal(ExtensionContext active) {
        lastRefreshClockOffset = active.clockOffset();
        List<VardeAdmin.NodeInfo> nodes;
        try {
            nodes = active.admin().cluster().nodes();
            if (clusterRefreshFailed) {
                clusterRefreshFailed = false;
                log.info("Cluster membership refresh recovered for adaptive limiter '{}'", name);
            }
        } catch (RuntimeException e) {
            if (!clusterRefreshFailed) {
                clusterRefreshFailed = true;
                log.warn("Could not refresh cluster nodes for adaptive limiter '{}': {}", name, e.toString());
            } else {
                log.debug("Cluster membership refresh still failing for '{}': {}", name, e.toString());
            }
            return;
        }
        lastClusterNodes = nodes;
        for (AimdVegasLimiter limiter : limiters.values()) {
            limiter.applyClusterNodes(nodes, active);
        }
    }

    private AimdVegasLimiter limiterFor(String topic, TopicOptions options) {
        String key = shared ? SHARED_KEY : topic;
        boolean[] created = new boolean[1];
        AimdVegasLimiter limiter = limiters.computeIfAbsent(key, _ -> {
            created[0] = true;
            ExtensionContext active = context;
            boolean batchTopic = !shared && active != null && active.isBatchTopic(topic);
            int unitSize = batchTopic ? options.batchSize() : 1;
            int topicMax = options.concurrency();
            int configuredMax = maxConcurrency != null ? maxConcurrency : topicMax;
            if (!shared && configuredMax > topicMax) {
                log.warn(
                    "AdaptiveConcurrency '{}' maxConcurrency ({}) exceeds topic '{}' TopicOptions.concurrency ({}); "
                        + "raise TopicOptions.concurrency to allow ramping above {}",
                    name, configuredMax, topic, topicMax, topicMax);
            }
            int effectiveMax = Math.max(minConcurrency, configuredMax);
            int initial = initialConcurrency != null
                ? Math.clamp(initialConcurrency, minConcurrency, effectiveMax)
                : Math.clamp(4, minConcurrency, effectiveMax);
            AimdVegasLimiter.Config cfg = new AimdVegasLimiter.Config(
                minConcurrency,
                effectiveMax,
                initial,
                unitSize,
                globalMaxConcurrency,
                backoffRatio,
                additiveIncrease,
                minUtilizationToGrow,
                backoffCooldown,
                maxBackoffPause,
                honorRetryAfter,
                deferDelay,
                latencyControlEnabled,
                latencyTolerance,
                latencyHoldThreshold,
                latencySmoothing,
                longLatencySmoothing,
                minLatencySamples,
                minLatencyFloor
            );
            return new AimdVegasLimiter(cfg, poolGuard);
        });
        limiter.bindTopic(topic);
        gatedTopics.add(topic);
        List<VardeAdmin.NodeInfo> knownNodes = lastClusterNodes;
        ExtensionContext active = context;
        if (knownNodes != null && active != null) {
            limiter.applyClusterNodes(knownNodes, active);
        }
        if (created[0]) {
            String label = labelFor(key);
            for (Consumer<String> listener : limiterListeners) {
                safelyObserve(() -> listener.accept(label));
            }
        }
        return limiter;
    }

    private void observeDecision(
        AimdVegasLimiter limiter,
        Decision decision,
        Duration elapsed,
        Instant startedAt,
        ExtensionContext active
    ) {
        switch (decision) {
            case Decision.Success _ -> limiter.recordSuccess(elapsed, startedAt, active);
            case Decision.Retry r -> {
                if (r.retryAfter() != null || isBackpressureCause(r.cause(), false)) {
                    limiter.recordBackpressure(startedAt, r.retryAfter(), active);
                }
            }
            case Decision.Filtered _, Decision.Cancelled _, Decision.DeadLetter _,
                 Decision.Later _, Decision.WaitFor _, Decision.Suspend _ -> {
                // Neutral outcomes: neither ramp up nor trigger overload backoff.
            }
        }
    }

    private void observeBatch(
        AimdVegasLimiter limiter,
        List<? extends Task<?>> batch,
        @Nullable Map<Long, Decision> decisions,
        Duration elapsed,
        Instant startedAt,
        ExtensionContext active
    ) {
        int backpressureCount = 0;
        boolean hasExplicitRetryAfter = false;
        Duration longestRetryAfter = null;
        int successes = 0;
        for (Task<?> task : batch) {
            Decision d = decisions == null ? null : decisions.get(task.id());
            if (d == null || d instanceof Decision.Success) {
                successes++;
            } else if (d instanceof Decision.Retry r) {
                if (r.retryAfter() != null) {
                    hasExplicitRetryAfter = true;
                    backpressureCount++;
                    if (longestRetryAfter == null || r.retryAfter().compareTo(longestRetryAfter) > 0) {
                        longestRetryAfter = r.retryAfter();
                    }
                } else if (isBackpressureCause(r.cause(), isCancelOrShutdown(task))) {
                    backpressureCount++;
                }
            }
        }
        double failureRatio = (double) backpressureCount / batch.size();
        if (hasExplicitRetryAfter || (backpressureCount > 0 && failureRatio >= batchBackpressureThreshold)) {
            limiter.recordBackpressure(startedAt, longestRetryAfter, active);
        } else if (successes > 0) {
            // Normalize batch duration by batch size so small batches don't skew latency baselines
            Duration perTask = Duration.ofNanos(elapsed.toNanos() / batch.size());
            limiter.recordSuccess(perTask, startedAt, active);
        }
    }

    private void observeFailure(
        AimdVegasLimiter limiter,
        RetryPolicy retryPolicy,
        Task<?> task,
        Throwable t,
        Instant startedAt,
        ExtensionContext active
    ) {
        if (t instanceof VirtualMachineError || t instanceof LinkageError) {
            return;
        }
        if (retryPolicy.classify(t) == RetryPolicy.FailureKind.DEAD_LETTER) {
            return;
        }
        if (isBackpressureCause(t, isCancelOrShutdown(task))) {
            limiter.recordBackpressure(startedAt, null, active);
        }
    }

    private void observeBatchFailure(
        AimdVegasLimiter limiter,
        RetryPolicy retryPolicy,
        boolean cancelOrShutdown,
        Throwable t,
        Instant startedAt,
        ExtensionContext active
    ) {
        if (t instanceof VirtualMachineError || t instanceof LinkageError) {
            return;
        }
        if (retryPolicy.classify(t) == RetryPolicy.FailureKind.DEAD_LETTER) {
            return;
        }
        if (isBackpressureCause(t, cancelOrShutdown)) {
            limiter.recordBackpressure(startedAt, null, active);
        }
    }

    private boolean isBackpressureCause(Throwable cause, boolean cancelOrShutdown) {
        if (cause instanceof InterruptedException) {
            return !cancelOrShutdown;
        }
        if (cause instanceof TaskTimeoutException) {
            return true;
        }
        return backpressurePredicate.test(cause);
    }

    private static boolean isCancelOrShutdown(Task<?> task) {
        return task.isCancelRequested() || task.isShuttingDown();
    }

    private static Duration measureElapsed(
        long startNanos,
        Instant startedAt,
        Duration startOffset,
        ExtensionContext active
    ) {
        // Use monotonic nanoTime in production (immune to DB clock adjustments); fall back to
        // ExtensionContext.clock() when a virtual-clock test moved clockOffset during the handler.
        if (!active.clockOffset().equals(startOffset)) {
            Duration d = Duration.between(startedAt, active.clock().instant());
            return d.isNegative() ? Duration.ZERO : d;
        }
        long nanos = System.nanoTime() - startNanos;
        return nanos > 0L ? Duration.ofNanos(nanos) : Duration.ZERO;
    }

    private void safelyObserve(Runnable action) {
        try {
            action.run();
        } catch (Throwable t) {
            if (t instanceof VirtualMachineError || t instanceof LinkageError) {
                throw t;
            }
            log.warn("AdaptiveConcurrency '{}' observation failed (handler outcome preserved): {}", name, t.toString());
        }
    }

    private static String labelFor(String key) {
        return key.equals(SHARED_KEY) ? "shared" : key;
    }

    public static final class Builder {
        private @Nullable String name;
        private BiPredicate<String, TopicOptions> appliesTo = (_, _) -> true;
        private boolean shared;
        private int minConcurrency = 1;
        private @Nullable Integer maxConcurrency;
        private @Nullable Integer initialConcurrency;
        private @Nullable Integer globalMaxConcurrency;
        private Duration nodeRefreshInterval = Duration.ofSeconds(5);
        private double backoffRatio = 0.7;
        private double additiveIncrease = 1.0;
        private double minUtilizationToGrow = 0.5;
        private Duration backoffCooldown = Duration.ofSeconds(1);
        private Duration maxBackoffPause = Duration.ofSeconds(5);
        private boolean honorRetryAfter = true;
        private Duration deferDelay = Duration.ofMillis(100);
        private boolean latencyControlEnabled = false;
        private double latencyTolerance = 2.0;
        private double latencyHoldThreshold = 1.5;
        private double latencySmoothing = 0.25;
        private double longLatencySmoothing = 0.02;
        private int minLatencySamples = 20;
        private Duration minLatencyFloor = Duration.ofMillis(1);
        private double batchBackpressureThreshold = 0.5;
        private Predicate<Throwable> backpressurePredicate = AdaptiveConcurrency::isDefaultBackpressureCause;
        private @Nullable PoolHeadroom poolHeadroom;

        private Builder() {}

        public Builder name(String name) {
            if (Objects.requireNonNull(name, "name").isBlank()) {
                throw new IllegalArgumentException("name must not be blank");
            }
            this.name = name;
            return this;
        }

        /** Applies only to these topics (default: all worker topics on this node). */
        public Builder topics(TopicRef<?>... topics) {
            String[] names = new String[Objects.requireNonNull(topics, "topics").length];
            for (int i = 0; i < topics.length; i++) {
                names[i] = Objects.requireNonNull(topics[i], "topic").name();
            }
            return topicNames(names);
        }

        /** Applies only to topics with these names. */
        public Builder topicNames(String... topicNames) {
            Set<String> names = Arrays.stream(Objects.requireNonNull(topicNames, "topicNames"))
                .map(t -> Objects.requireNonNull(t, "topic"))
                .collect(Collectors.toUnmodifiableSet());
            if (names.isEmpty()) {
                throw new IllegalArgumentException("topics must not be empty");
            }
            if (names.stream().anyMatch(String::isBlank)) {
                throw new IllegalArgumentException("topic names must not be blank");
            }
            return appliesTo((topic, _) -> names.contains(topic));
        }

        /** Applies only to topics matching {@code appliesTo}. */
        public Builder appliesTo(BiPredicate<String, TopicOptions> appliesTo) {
            this.appliesTo = Objects.requireNonNull(appliesTo, "appliesTo");
            return this;
        }

        /**
         * Shares one adaptive concurrency budget across all matching topics on this node. Requires
         * an explicit {@link #name(String)} and {@link #maxConcurrency(int)}.
         */
        public Builder shared() {
            this.shared = true;
            return this;
        }

        /** Minimum concurrency floor (default {@code 1}). */
        public Builder minConcurrency(int minConcurrency) {
            if (minConcurrency < 1) {
                throw new IllegalArgumentException("minConcurrency must be >= 1 (got " + minConcurrency + ")");
            }
            this.minConcurrency = minConcurrency;
            return this;
        }

        /**
         * Maximum per-node concurrency ceiling (defaults to each topic's
         * {@link TopicOptions#concurrency()}). Required when {@link #shared()} is enabled.
         */
        public Builder maxConcurrency(int maxConcurrency) {
            if (maxConcurrency < 1) {
                throw new IllegalArgumentException("maxConcurrency must be >= 1 (got " + maxConcurrency + ")");
            }
            this.maxConcurrency = maxConcurrency;
            return this;
        }

        /** Starting concurrency limit (default: {@code clamp(4, minConcurrency, maxConcurrency)}). */
        public Builder initialConcurrency(int initialConcurrency) {
            if (initialConcurrency < 1) {
                throw new IllegalArgumentException(
                    "initialConcurrency must be >= 1 (got " + initialConcurrency + ")");
            }
            this.initialConcurrency = initialConcurrency;
            return this;
        }

        /**
         * Optional soft cluster-wide concurrency cap distributed evenly across live nodes running
         * matching topics via a single background refresh (zero SQL on the claim hot path). When
         * there are more live nodes than {@code globalMaxConcurrency}, excess nodes receive a
         * share of {@code 0} and defer until membership changes so total cluster shares equal
         * {@code globalMaxConcurrency}.
         */
        public Builder globalMaxConcurrency(int globalMaxConcurrency) {
            if (globalMaxConcurrency < 1) {
                throw new IllegalArgumentException(
                    "globalMaxConcurrency must be >= 1 (got " + globalMaxConcurrency + ")");
            }
            this.globalMaxConcurrency = globalMaxConcurrency;
            return this;
        }

        /** How often live cluster membership is refreshed when {@link #globalMaxConcurrency(int)} is set (default 5s). */
        public Builder nodeRefreshInterval(Duration nodeRefreshInterval) {
            Objects.requireNonNull(nodeRefreshInterval, "nodeRefreshInterval");
            if (nodeRefreshInterval.isNegative() || nodeRefreshInterval.isZero()) {
                throw new IllegalArgumentException("nodeRefreshInterval must be positive");
            }
            this.nodeRefreshInterval = nodeRefreshInterval;
            return this;
        }

        /** Multiplicative decrease factor applied on backpressure, in {@code (0.0, 1.0)} (default {@code 0.7}). */
        public Builder backoffRatio(double backoffRatio) {
            if (!Double.isFinite(backoffRatio) || backoffRatio <= 0.0 || backoffRatio >= 1.0) {
                throw new IllegalArgumentException(
                    "backoffRatio must be in (0.0, 1.0) (got " + backoffRatio + ")");
            }
            this.backoffRatio = backoffRatio;
            return this;
        }

        /** Additive increase per full window of healthy completions, {@code > 0.0} (default {@code 1.0}). */
        public Builder additiveIncrease(double additiveIncrease) {
            if (!Double.isFinite(additiveIncrease) || additiveIncrease <= 0.0) {
                throw new IllegalArgumentException(
                    "additiveIncrease must be > 0.0 (got " + additiveIncrease + ")");
            }
            this.additiveIncrease = additiveIncrease;
            return this;
        }

        /**
         * Minimum fraction of the current limit that must be in flight for healthy completions to
         * grow the limit, in {@code [0.0, 1.0]} (default {@code 0.5}; prevents untested growth under
         * trickle load; {@code 0.0} disables the utilization check).
         */
        public Builder minUtilizationToGrow(double minUtilizationToGrow) {
            if (!Double.isFinite(minUtilizationToGrow) || minUtilizationToGrow < 0.0 || minUtilizationToGrow > 1.0) {
                throw new IllegalArgumentException(
                    "minUtilizationToGrow must be in [0.0, 1.0] (got " + minUtilizationToGrow + ")");
            }
            this.minUtilizationToGrow = minUtilizationToGrow;
            return this;
        }

        /**
         * Cooldown after a multiplicative drop during which neither ramp-up nor additional drops
         * occur (default {@code 1s}; {@link Duration#ZERO} disables cooldown). Tasks that started
         * before the last drop never trigger a second drop regardless of cooldown length.
         */
        public Builder backoffCooldown(Duration backoffCooldown) {
            Objects.requireNonNull(backoffCooldown, "backoffCooldown");
            if (backoffCooldown.isNegative()) {
                throw new IllegalArgumentException("backoffCooldown must be >= 0");
            }
            this.backoffCooldown = backoffCooldown;
            return this;
        }

        /** Maximum pause applied when honoring {@link Decision.Retry#retryAfter()} (default {@code 5s}). */
        public Builder maxBackoffPause(Duration maxBackoffPause) {
            Objects.requireNonNull(maxBackoffPause, "maxBackoffPause");
            if (maxBackoffPause.isNegative()) {
                throw new IllegalArgumentException("maxBackoffPause must be >= 0");
            }
            this.maxBackoffPause = maxBackoffPause;
            return this;
        }

        /** Whether positive {@link Decision.Retry#retryAfter()} delays pause new claims (default {@code true}). */
        public Builder honorRetryAfter(boolean honorRetryAfter) {
            this.honorRetryAfter = honorRetryAfter;
            return this;
        }

        /** Defer delay when all adaptive permits are currently in flight (default {@code 100ms}). */
        public Builder deferDelay(Duration deferDelay) {
            Objects.requireNonNull(deferDelay, "deferDelay");
            if (deferDelay.isNegative() || deferDelay.isZero()) {
                throw new IllegalArgumentException("deferDelay must be positive");
            }
            this.deferDelay = deferDelay;
            return this;
        }

        /**
         * Enables or disables opt-in short-EWMA vs long-EWMA latency throttling (default
         * {@code false}: plain AIMD without latency trimming).
         */
        public Builder latencyControl(boolean enabled) {
            this.latencyControlEnabled = enabled;
            return this;
        }

        /**
         * Ratio {@code shortRtt / longRtt} above which opt-in latency control trims concurrency
         * (default {@code 2.0}).
         */
        public Builder latencyTolerance(double latencyTolerance) {
            if (!Double.isFinite(latencyTolerance) || latencyTolerance <= 1.0) {
                throw new IllegalArgumentException(
                    "latencyTolerance must be > 1.0 (got " + latencyTolerance + ")");
            }
            this.latencyTolerance = latencyTolerance;
            return this;
        }

        /**
         * Ratio {@code shortRtt / longRtt} above which opt-in latency control pauses ramp-up and
         * holds concurrency steady (default {@code 1.5}; must be in {@code [1.0, latencyTolerance]}).
         */
        public Builder latencyHoldThreshold(double latencyHoldThreshold) {
            if (!Double.isFinite(latencyHoldThreshold) || latencyHoldThreshold < 1.0) {
                throw new IllegalArgumentException(
                    "latencyHoldThreshold must be >= 1.0 (got " + latencyHoldThreshold + ")");
            }
            this.latencyHoldThreshold = latencyHoldThreshold;
            return this;
        }

        /** EWMA smoothing factor for short-window RTT, in {@code (0.0, 1.0]} (default {@code 0.25}). */
        public Builder latencySmoothing(double latencySmoothing) {
            if (!Double.isFinite(latencySmoothing) || latencySmoothing <= 0.0 || latencySmoothing > 1.0) {
                throw new IllegalArgumentException(
                    "latencySmoothing must be in (0.0, 1.0] (got " + latencySmoothing + ")");
            }
            this.latencySmoothing = latencySmoothing;
            return this;
        }

        /**
         * EWMA smoothing factor for the long-window baseline RTT, in {@code (0.0, latencySmoothing)}
         * (default {@code 0.02}, roughly a 50-sample average).
         */
        public Builder longLatencySmoothing(double longLatencySmoothing) {
            if (!Double.isFinite(longLatencySmoothing) || longLatencySmoothing <= 0.0 || longLatencySmoothing >= 1.0) {
                throw new IllegalArgumentException(
                    "longLatencySmoothing must be in (0.0, 1.0) (got " + longLatencySmoothing + ")");
            }
            this.longLatencySmoothing = longLatencySmoothing;
            return this;
        }

        /** Minimum healthy latency samples before opt-in latency trimming engages (default {@code 20}). */
        public Builder minLatencySamples(int minLatencySamples) {
            if (minLatencySamples < 1) {
                throw new IllegalArgumentException("minLatencySamples must be >= 1");
            }
            this.minLatencySamples = minLatencySamples;
            return this;
        }

        /** Minimum long-window RTT below which latency ratios are ignored as timer noise (default {@code 1ms}). */
        public Builder minLatencyFloor(Duration minLatencyFloor) {
            Objects.requireNonNull(minLatencyFloor, "minLatencyFloor");
            if (minLatencyFloor.isNegative()) {
                throw new IllegalArgumentException("minLatencyFloor must be >= 0");
            }
            this.minLatencyFloor = minLatencyFloor;
            return this;
        }

        /**
         * Minimum fraction of tasks in a {@link io.github.khopland.varde.BatchHandler} batch that
         * must fail with backpressure causes to drop concurrency, in {@code (0.0, 1.0]} (default
         * {@code 0.5}; explicit {@code retryAfter} still triggers backpressure immediately).
         */
        public Builder batchBackpressureThreshold(double threshold) {
            if (!Double.isFinite(threshold) || threshold <= 0.0 || threshold > 1.0) {
                throw new IllegalArgumentException(
                    "batchBackpressureThreshold must be in (0.0, 1.0] (got " + threshold + ")");
            }
            this.batchBackpressureThreshold = threshold;
            return this;
        }

        /**
         * Predicate selecting which retry/thrown causes count as downstream backpressure (default:
         * {@link AdaptiveConcurrency#isDefaultBackpressureCause(Throwable)}). {@link Decision.Retry}
         * with non-null {@code retryAfter}, {@link TaskTimeoutException}, and non-cancel
         * {@link InterruptedException} always count as backpressure.
         */
        public Builder backpressureOn(Predicate<Throwable> predicate) {
            this.backpressurePredicate = Objects.requireNonNull(predicate, "predicate");
            return this;
        }

        /** Enables integrated DB connection-pool headroom protection with the given policy. */
        public Builder protectPool(PoolHeadroom headroom) {
            this.poolHeadroom = Objects.requireNonNull(headroom, "headroom");
            return this;
        }

        /** Enables integrated DB connection-pool headroom protection using a builder customizer. */
        public Builder protectPool(Consumer<PoolHeadroom.Builder> customizer) {
            Objects.requireNonNull(customizer, "customizer");
            PoolHeadroom.Builder hb = PoolHeadroom.builder();
            customizer.accept(hb);
            this.poolHeadroom = hb.build();
            return this;
        }

        public AdaptiveConcurrency build() {
            if (shared) {
                if (name == null) {
                    throw new IllegalStateException(
                        "Give the shared AdaptiveConcurrency limiter a name(...) so metrics and diagnostics identify it");
                }
                if (maxConcurrency == null) {
                    throw new IllegalStateException(
                        "Set maxConcurrency(...) explicitly when shared() is enabled");
                }
            }
            if (maxConcurrency != null && maxConcurrency < minConcurrency) {
                throw new IllegalArgumentException(
                    "maxConcurrency (" + maxConcurrency + ") must be >= minConcurrency (" + minConcurrency + ")");
            }
            if (initialConcurrency != null) {
                if (initialConcurrency < minConcurrency) {
                    throw new IllegalArgumentException(
                        "initialConcurrency (" + initialConcurrency + ") must be >= minConcurrency (" + minConcurrency + ")");
                }
                if (maxConcurrency != null && initialConcurrency > maxConcurrency) {
                    throw new IllegalArgumentException(
                        "initialConcurrency (" + initialConcurrency + ") must be <= maxConcurrency (" + maxConcurrency + ")");
                }
            }
            if (latencyHoldThreshold > latencyTolerance) {
                throw new IllegalArgumentException(
                    "latencyHoldThreshold (" + latencyHoldThreshold + ") must be <= latencyTolerance (" + latencyTolerance + ")");
            }
            if (longLatencySmoothing >= latencySmoothing) {
                throw new IllegalArgumentException(
                    "longLatencySmoothing (" + longLatencySmoothing + ") must be < latencySmoothing (" + latencySmoothing + ")");
            }
            return new AdaptiveConcurrency(this);
        }
    }
}
