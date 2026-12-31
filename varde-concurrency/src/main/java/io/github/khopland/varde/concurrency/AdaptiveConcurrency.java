package io.github.khopland.varde.concurrency;

import java.io.EOFException;
import java.io.InterruptedIOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.net.http.HttpTimeoutException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.sql.SQLException;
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
 * Adaptive per-node (or cluster-fair-share) AIMD concurrency limiter for Varde topics with
 * optional database connection-pool headroom protection.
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
 * {@link io.github.khopland.varde.BatchHandler} topics, concurrency is measured in batches (1
 * permit per non-empty batch claim, matching {@link TopicOptions#concurrency()}), allowing full
 * batches up to {@code batchSize} while strictly capping concurrent batch executions even on
 * partial batches. In per-topic mode, runtime database overrides via
 * {@link io.github.khopland.varde.TopicAdmin#setConcurrency} dynamically update this limiter's
 * effective per-node ceiling and/or cluster-wide {@code globalMax} (both lowering and raising
 * above startup {@code maxConcurrency}, synchronized with {@code TopicWorker}'s slots) and revert
 * to the configured defaults when {@link io.github.khopland.varde.TopicAdmin#clearConcurrency()}
 * is called. In {@link Builder#shared()} mode, the shared pool ceiling stays governed by the
 * extension configuration while each topic's worker enforces its own runtime override.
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
    private final double batchBackpressureThreshold;
    private final Predicate<Throwable> backpressurePredicate;
    private final @Nullable PoolHeadroomGuard poolGuard;

    private final AtomicBoolean started = new AtomicBoolean();
    private final Map<String, AimdLimiter> limiters = new ConcurrentHashMap<>();
    private final Set<String> gatedTopics = ConcurrentHashMap.newKeySet();
    private final List<Consumer<String>> limiterListeners = new CopyOnWriteArrayList<>();

    private final Object clusterRefreshLock = new Object();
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
        this.batchBackpressureThreshold = builder.batchBackpressureThreshold;
        this.backpressurePredicate = builder.backpressurePredicate;
        this.poolGuard = builder.poolHeadroom != null ? new PoolHeadroomGuard(this.name, builder.poolHeadroom) : null;
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Default transient/overload cause classifier used when {@link Builder#backpressureOn} is not
     * customized: matches timeout, network/transport I/O, transient SQL, and executor-rejection
     * exceptions ({@link TaskTimeoutException}, {@link TimeoutException},
     * {@link SocketTimeoutException}, {@link ConnectException}, {@link SocketException},
     * {@link UnknownHostException}, {@link NoRouteToHostException}, {@link HttpTimeoutException},
     * {@link EOFException}, {@link InterruptedIOException}, {@link ClosedChannelException},
     * {@link SQLTransientException}, transient PostgreSQL/JDBC SQLStates ({@code 08*}, {@code 40001},
     * {@code 40P01}, {@code 53200}, {@code 53300}, {@code 53400}, {@code 55P03}, {@code 57014},
     * {@code 57P01}, {@code 57P02}, {@code 57P03}), and
     * {@link RejectedExecutionException}) anywhere in the cause
     * chain, while ignoring ordinary bugs and local I/O errors such as {@link NullPointerException},
     * {@link java.io.FileNotFoundException}, or JSON parse errors.
     *
     * <p>For runtime HTTP 429/503 exceptions from your HTTP client, either return
     * {@link Decision#retryAfter(Duration, Throwable)} or supply a custom
     * {@link Builder#backpressureOn(Predicate)}.
     */
    public static boolean isDefaultBackpressureCause(Throwable cause) {
        Throwable current = cause;
        int depth = 0;
        while (current != null && depth++ < 16) {
            if (current instanceof TaskTimeoutException
                    || current instanceof TimeoutException
                    || current instanceof SocketTimeoutException
                    || current instanceof ConnectException
                    || current instanceof SocketException
                    || current instanceof UnknownHostException
                    || current instanceof NoRouteToHostException
                    || current instanceof HttpTimeoutException
                    || current instanceof EOFException
                    || current instanceof InterruptedIOException
                    || current instanceof ClosedChannelException
                    || current instanceof SQLTransientException
                    || current instanceof RejectedExecutionException
                    || isTransientSqlState(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static boolean isTransientSqlState(Throwable cause) {
        if (!(cause instanceof SQLException sql)) {
            return false;
        }
        String state = sql.getSQLState();
        if (state == null || state.length() < 2) {
            return false;
        }
        return state.startsWith("08")
            || "40001".equals(state)
            || "40P01".equals(state)
            || "53200".equals(state)
            || "53300".equals(state)
            || "53400".equals(state)
            || "55P03".equals(state)
            || "57014".equals(state)
            || "57P01".equals(state)
            || "57P02".equals(state)
            || "57P03".equals(state);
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
        if (!shared) {
            context.onConcurrencyOverrideChanged(this::onConcurrencyOverrideChanged);
        }
        if (poolGuard != null) {
            poolGuard.evaluate(context);
        }
        boolean hasMatchingTopics = context.workerTopics().entrySet().stream()
            .anyMatch(e -> appliesTo.test(e.getKey(), e.getValue()));
        if (globalMaxConcurrency != null && hasMatchingTopics) {
            refreshClusterInternal(context);
            ensureClusterRefreshStarted();
        }
    }

    @Override
    public void onClose() {
        synchronized (clusterRefreshLock) {
            context = null;
            stopClusterRefresh();
        }
        started.set(false);
    }

    private void ensureClusterRefreshStarted() {
        synchronized (clusterRefreshLock) {
            if (context == null || clusterRefreshExecutor != null) {
                return;
            }
            ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon(true).name("varde-" + name + "-cluster").factory());
            clusterRefreshExecutor = exec;
            long periodMs = Math.max(1L, nodeRefreshInterval.toMillis());
            var _ = exec.scheduleWithFixedDelay(this::scheduledClusterRefresh, periodMs, periodMs, TimeUnit.MILLISECONDS);
        }
    }

    private void stopClusterRefresh() {
        ScheduledExecutorService exec = clusterRefreshExecutor;
        clusterRefreshExecutor = null;
        if (exec != null) {
            exec.shutdownNow();
        }
    }

    private void stopClusterRefreshIfUnused() {
        synchronized (clusterRefreshLock) {
            if (globalMaxConcurrency != null) {
                return;
            }
            for (AimdLimiter each : limiters.values()) {
                if (each.hasGlobalMax()) {
                    return;
                }
            }
            stopClusterRefresh();
        }
    }

    boolean isClusterRefreshRunning() {
        synchronized (clusterRefreshLock) {
            return clusterRefreshExecutor != null;
        }
    }

    private void onConcurrencyOverrideChanged(String topic, VardeAdmin.@Nullable ConcurrencyOverride override) {
        ExtensionContext active = context;
        if (active == null || shared) {
            return;
        }
        AimdLimiter limiter = limiters.get(topic);
        if (limiter == null) {
            return;
        }
        Integer perNode = override != null ? override.perNode() : null;
        Integer globalMax = override != null ? override.globalMax() : null;
        boolean needsGlobal = globalMax != null;
        limiter.applyRuntimeOverride(perNode, globalMax, lastClusterNodes, active);
        if (needsGlobal) {
            ensureClusterRefreshStarted();
            refreshClusterInternal(active);
        } else {
            stopClusterRefreshIfUnused();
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
            if (context != null && !Thread.currentThread().isInterrupted()) {
                log.warn("Cluster membership refresh failed for '{}': {}", name, t.toString());
            }
        }
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        ExtensionContext initialContext = context;
        boolean batchTopic = initialContext != null && initialContext.isBatchTopic(topic);
        AimdLimiter limiter = limiterFor(topic, options, batchTopic);
        return new ClaimGate() {
            @Override
            public ClaimPermit beforeClaim(int maxTasks) {
                ExtensionContext active = context;
                if (active == null) {
                    return ClaimPermit.defer(deferDelay);
                }
                // In virtual-clock tests, advancing clockOffset triggers a deterministic cluster refresh
                // without ever running SQL on the claim path in production (where clockOffset is always ZERO).
                if ((globalMaxConcurrency != null || limiter.hasGlobalMax())
                        && !active.clockOffset().equals(lastRefreshClockOffset)) {
                    refreshClusterInternal(active);
                }
                PoolHeadroomGuard.Assessment poolAssessment = evaluatePool(active);
                return limiter.beforeClaim(topic, maxTasks, batchTopic, active.clock().instant(), poolAssessment);
            }

            @Override
            public void afterClaim(int allowed, int claimed) {
                limiter.afterClaim(topic, allowed, claimed, batchTopic, context);
            }

            @Override
            public void onBatchFinished(int claimed) {
                limiter.onBatchFinished(claimed, batchTopic, context);
            }
        };
    }

    @Override
    public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
        ExtensionContext initialContext = context;
        boolean batchTopic = initialContext != null && initialContext.isBatchTopic(topic);
        AimdLimiter limiter = limiterFor(topic, options, batchTopic);
        return (task, next) -> {
            ExtensionContext active = context;
            Instant startedAt = active != null ? active.clock().instant() : null;

            Decision decision;
            try {
                decision = next.proceed();
            } catch (Throwable t) {
                boolean interrupted = Thread.currentThread().isInterrupted();
                if (active != null && startedAt != null) {
                    safelyObserve(() -> observeFailure(
                        limiter, options.retryPolicy(), task, t, interrupted, startedAt, active));
                }
                throw t;
            }
            boolean interrupted = Thread.currentThread().isInterrupted();
            if (decision != null && active != null && startedAt != null) {
                safelyObserve(() -> observeDecision(limiter, task, decision, interrupted, startedAt, active));
            }
            return decision;
        };
    }

    @Override
    public BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
        ExtensionContext initialContext = context;
        boolean batchTopic = initialContext != null && initialContext.isBatchTopic(topic);
        AimdLimiter limiter = limiterFor(topic, options, batchTopic);
        return (batch, next) -> {
            ExtensionContext active = context;
            Instant startedAt = active != null ? active.clock().instant() : null;

            Map<Long, Decision> decisions;
            try {
                decisions = next.proceed();
            } catch (Throwable t) {
                boolean interrupted = Thread.currentThread().isInterrupted();
                if (active != null && startedAt != null) {
                    boolean cancelOrShutdown = batch.stream().anyMatch(AdaptiveConcurrency::isCancelOrShutdown);
                    safelyObserve(() -> observeBatchFailure(
                        limiter, options.retryPolicy(), cancelOrShutdown, t, interrupted, startedAt, active));
                }
                throw t;
            }
            boolean interrupted = Thread.currentThread().isInterrupted();
            if (decisions != null && active != null && startedAt != null && !batch.isEmpty()) {
                safelyObserve(() -> observeBatch(limiter, batch, decisions, interrupted, startedAt, active));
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
        if (active == null || !hasActiveGlobalMax()) {
            return;
        }
        refreshClusterInternal(active);
    }

    private boolean hasActiveGlobalMax() {
        if (globalMaxConcurrency != null) {
            return true;
        }
        for (AimdLimiter limiter : limiters.values()) {
            if (limiter.hasGlobalMax()) {
                return true;
            }
        }
        return false;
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
        AimdLimiter limiter = limiters.get(shared ? SHARED_KEY : topic);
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
        AimdLimiter limiter = limiters.get(shared && "shared".equals(label) ? SHARED_KEY : label);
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

    /** Current in-flight permits tracked for {@code topic} (tasks, or batches for {@code BatchHandler} topics). */
    public int inFlight(String topic) {
        ConcurrencySnapshot snap = snapshot(topic);
        return snap != null ? snap.inFlight() : 0;
    }

    /** Current in-flight permits tracked for {@code topic}. */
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
        for (AimdLimiter limiter : limiters.values()) {
            sum += limiter.currentLimit();
        }
        return sum;
    }

    /** Sum of current in-flight permits across all active limiters managed by this extension. */
    public int totalInFlight() {
        int sum = 0;
        for (AimdLimiter limiter : limiters.values()) {
            sum += limiter.inFlight();
        }
        return sum;
    }

    /** Total claims deferred across all active limiters managed by this extension. */
    public long deferredCount() {
        long sum = 0L;
        for (AimdLimiter limiter : limiters.values()) {
            sum += limiter.deferredClaims();
        }
        return sum;
    }

    /** Total backpressure events observed across all active limiters managed by this extension. */
    public long backpressureCount() {
        long sum = 0L;
        for (AimdLimiter limiter : limiters.values()) {
            sum += limiter.backpressureEvents();
        }
        return sum;
    }

    /** Total claims deferred or floored due to integrated database pool headroom pressure. */
    public long poolShedCount() {
        long sum = 0L;
        for (AimdLimiter limiter : limiters.values()) {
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
        for (Map.Entry<String, AimdLimiter> entry : limiters.entrySet()) {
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
            for (AimdLimiter limiter : limiters.values()) {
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
        for (AimdLimiter limiter : limiters.values()) {
            limiter.applyClusterNodes(nodes, active);
        }
    }

    private AimdLimiter limiterFor(String topic, TopicOptions options, boolean batchTopic) {
        String key = shared ? SHARED_KEY : topic;
        boolean[] created = new boolean[1];
        AimdLimiter limiter = limiters.computeIfAbsent(key, _ -> {
            created[0] = true;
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
            AimdLimiter.Config cfg = new AimdLimiter.Config(
                shared,
                minConcurrency,
                effectiveMax,
                initial,
                globalMaxConcurrency,
                backoffRatio,
                additiveIncrease,
                minUtilizationToGrow,
                backoffCooldown,
                maxBackoffPause,
                honorRetryAfter,
                deferDelay
            );
            return new AimdLimiter(cfg, poolGuard);
        });
        limiter.bindTopic(topic, batchTopic);
        gatedTopics.add(topic);
        List<VardeAdmin.NodeInfo> knownNodes = lastClusterNodes;
        ExtensionContext active = context;
        if (active != null) {
            VardeAdmin.ConcurrencyOverride runtimeOverride = shared
                ? null
                : active.concurrencyOverride(topic).orElse(null);
            if (runtimeOverride != null && (runtimeOverride.perNode() != null || runtimeOverride.globalMax() != null)) {
                if (runtimeOverride.globalMax() != null) {
                    ensureClusterRefreshStarted();
                }
                limiter.applyRuntimeOverride(runtimeOverride.perNode(), runtimeOverride.globalMax(), knownNodes, active);
                if (runtimeOverride.globalMax() != null && knownNodes == null) {
                    refreshClusterInternal(active);
                }
            } else if (knownNodes != null) {
                limiter.applyClusterNodes(knownNodes, active);
            }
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
        AimdLimiter limiter,
        Task<?> task,
        Decision decision,
        boolean interrupted,
        Instant startedAt,
        ExtensionContext active
    ) {
        switch (decision) {
            case Decision.Success _ -> limiter.recordSuccess(active);
            case Decision.Retry r -> {
                if (isCancelOrShutdown(task)) {
                    return;
                }
                if (r.retryAfter() != null) {
                    limiter.recordBackpressure(startedAt, r.retryAfter(), active);
                } else if (interrupted || isInterruptOrTimeout(r.cause()) || backpressurePredicate.test(r.cause())) {
                    limiter.recordBackpressure(startedAt, null, active);
                }
            }
            case Decision.Filtered _, Decision.Cancelled _, Decision.DeadLetter _,
                 Decision.Later _, Decision.WaitFor _, Decision.Suspend _ -> {
                // Neutral outcomes: neither ramp up nor trigger overload backoff.
            }
        }
    }

    private void observeBatch(
        AimdLimiter limiter,
        List<? extends Task<?>> batch,
        Map<Long, Decision> decisions,
        boolean interrupted,
        Instant startedAt,
        ExtensionContext active
    ) {
        int backpressureCount = 0;
        boolean hasExplicitRetryAfter = false;
        Duration longestRetryAfter = null;
        int successes = 0;
        for (Task<?> task : batch) {
            Decision d = decisions.get(task.id());
            if (d == null || d instanceof Decision.Success) {
                successes++;
            } else if (d instanceof Decision.Retry r) {
                if (isCancelOrShutdown(task)) {
                    continue;
                }
                if (r.retryAfter() != null) {
                    hasExplicitRetryAfter = true;
                    backpressureCount++;
                    if (longestRetryAfter == null || r.retryAfter().compareTo(longestRetryAfter) > 0) {
                        longestRetryAfter = r.retryAfter();
                    }
                } else if (interrupted || isInterruptOrTimeout(r.cause()) || backpressurePredicate.test(r.cause())) {
                    backpressureCount++;
                }
            }
        }
        double failureRatio = (double) backpressureCount / batch.size();
        if (hasExplicitRetryAfter || (backpressureCount > 0 && failureRatio >= batchBackpressureThreshold)) {
            limiter.recordBackpressure(startedAt, longestRetryAfter, active);
        } else if (successes > 0) {
            limiter.recordSuccess(active);
        }
    }

    private void observeFailure(
        AimdLimiter limiter,
        RetryPolicy retryPolicy,
        Task<?> task,
        Throwable t,
        boolean interrupted,
        Instant startedAt,
        ExtensionContext active
    ) {
        if (t instanceof VirtualMachineError || t instanceof LinkageError) {
            return;
        }
        if (isCancelOrShutdown(task)) {
            return;
        }
        if (retryPolicy.classify(t) == RetryPolicy.FailureKind.DEAD_LETTER) {
            return;
        }
        if (interrupted || isInterruptOrTimeout(t) || backpressurePredicate.test(t)) {
            limiter.recordBackpressure(startedAt, null, active);
        }
    }

    private void observeBatchFailure(
        AimdLimiter limiter,
        RetryPolicy retryPolicy,
        boolean cancelOrShutdown,
        Throwable t,
        boolean interrupted,
        Instant startedAt,
        ExtensionContext active
    ) {
        if (t instanceof VirtualMachineError || t instanceof LinkageError) {
            return;
        }
        if (cancelOrShutdown) {
            return;
        }
        if (retryPolicy.classify(t) == RetryPolicy.FailureKind.DEAD_LETTER) {
            return;
        }
        if (interrupted || isInterruptOrTimeout(t) || backpressurePredicate.test(t)) {
            limiter.recordBackpressure(startedAt, null, active);
        }
    }

    private static boolean isInterruptOrTimeout(Throwable cause) {
        Throwable current = cause;
        int depth = 0;
        while (current != null && depth++ < 16) {
            if (current instanceof TaskTimeoutException
                    || current instanceof TimeoutException
                    || current instanceof InterruptedException
                    || current instanceof InterruptedIOException
                    || current instanceof ClosedByInterruptException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static boolean isCancelOrShutdown(Task<?> task) {
        return task.isCancelRequested() || task.isShuttingDown();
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
         * with non-null {@code retryAfter}, timeouts, and non-cancel interrupts always count as
         * backpressure; admin cancels and shutdown interrupts never do.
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
            return new AdaptiveConcurrency(this);
        }
    }
}
