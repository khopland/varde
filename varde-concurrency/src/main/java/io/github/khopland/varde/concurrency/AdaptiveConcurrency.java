package io.github.khopland.varde.concurrency;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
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
 * backoff with Vegas/Gradient latency control and optional database connection-pool headroom
 * protection.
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
 * as high as {@link Builder#maxConcurrency(int)} so workers have enough slots to ramp up.
 */
public final class AdaptiveConcurrency implements TopicExtension {

    private static final String SHARED_KEY = "";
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
    private final Duration backoffCooldown;
    private final Duration maxBackoffPause;
    private final boolean honorRetryAfter;
    private final Duration deferDelay;
    private final double latencyTolerance;
    private final double latencyHoldThreshold;
    private final double latencySmoothing;
    private final double baselineDecay;
    private final int minLatencySamples;
    private final Duration minLatencyFloor;
    private final Predicate<Throwable> backpressurePredicate;
    private final @Nullable PoolHeadroomGuard poolGuard;

    private final Map<String, AimdVegasLimiter> limiters = new ConcurrentHashMap<>();
    private final Set<String> gatedTopics = ConcurrentHashMap.newKeySet();
    private volatile @Nullable ExtensionContext context;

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
        this.backoffCooldown = builder.backoffCooldown;
        this.maxBackoffPause = builder.maxBackoffPause;
        this.honorRetryAfter = builder.honorRetryAfter;
        this.deferDelay = builder.deferDelay;
        this.latencyTolerance = builder.latencyTolerance;
        this.latencyHoldThreshold = builder.latencyHoldThreshold;
        this.latencySmoothing = builder.latencySmoothing;
        this.baselineDecay = builder.baselineDecay;
        this.minLatencySamples = builder.minLatencySamples;
        this.minLatencyFloor = builder.minLatencyFloor;
        this.backpressurePredicate = builder.backpressurePredicate;
        this.poolGuard = builder.poolHeadroom != null ? new PoolHeadroomGuard(builder.poolHeadroom) : null;
    }

    public static Builder builder() {
        return new Builder();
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
        limiters.clear();
        gatedTopics.clear();
        if (poolGuard != null) {
            poolGuard.reset();
        }
        this.context = context;
    }

    @Override
    public void onClose() {
        context = null;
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
                return limiter.beforeClaim(topic, maxTasks, active);
            }

            @Override
            public void afterClaim(int allowed, int claimed) {
                limiter.afterClaim(topic, allowed, claimed, context);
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
            Instant start = active != null ? active.clock().instant() : null;
            try {
                Decision decision = next.proceed();
                if (active != null && start != null) {
                    Duration elapsed = nonNegativeDuration(start, active.clock().instant());
                    observeDecision(limiter, decision, elapsed, active);
                }
                return decision;
            } catch (Throwable t) {
                if (active != null) {
                    observeFailure(limiter, options.retryPolicy(), t, active);
                }
                throw t;
            }
        };
    }

    @Override
    public BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
        AimdVegasLimiter limiter = limiterFor(topic, options);
        return (batch, next) -> {
            ExtensionContext active = context;
            Instant start = active != null ? active.clock().instant() : null;
            try {
                Map<Long, Decision> decisions = next.proceed();
                if (active != null && start != null && !batch.isEmpty()) {
                    Duration elapsed = nonNegativeDuration(start, active.clock().instant());
                    observeBatch(limiter, batch, decisions, elapsed, active);
                }
                return decisions;
            } catch (Throwable t) {
                if (active != null) {
                    observeFailure(limiter, options.retryPolicy(), t, active);
                }
                throw t;
            }
        };
    }

    /**
     * Re-evaluates pool headroom (when {@link Builder#protectPool(PoolHeadroom)} is enabled) and
     * immediately wakes waiting workers if pressure has dropped.
     *
     * @return {@code true} if pool shedding is currently active, {@code false} otherwise
     */
    public boolean refreshPool() {
        ExtensionContext active = context;
        if (active == null || poolGuard == null) {
            return false;
        }
        PoolHeadroomGuard.Assessment assessment = poolGuard.evaluate(active);
        if (assessment.recovered()) {
            limiters.values().forEach(l -> l.wakeWaiting(active));
        }
        return assessment.shedding();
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
        limiters.values().forEach(l -> l.refreshClusterNow(active));
    }

    /** Returns an immutable snapshot for {@code topic} (or the shared limiter), or {@code null} if unseen. */
    public @Nullable ConcurrencySnapshot snapshot(String topic) {
        Objects.requireNonNull(topic, "topic");
        AimdVegasLimiter limiter = limiters.get(shared ? SHARED_KEY : topic);
        return limiter != null ? limiter.snapshot(context) : null;
    }

    /** Returns an immutable snapshot for {@code topic} (or the shared limiter), or {@code null} if unseen. */
    public @Nullable ConcurrencySnapshot snapshot(TopicRef<?> topic) {
        return snapshot(Objects.requireNonNull(topic, "topic").name());
    }

    /** Current adaptive limit for {@code topic}, or {@code 0} if the topic has not been initialized yet. */
    public int limit(String topic) {
        ConcurrencySnapshot snap = snapshot(topic);
        return snap != null ? snap.currentLimit() : 0;
    }

    /** Current adaptive limit for {@code topic}, or {@code 0} if the topic has not been initialized yet. */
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

    /** Total concurrency trims triggered by rising handler latency relative to baseline RTT. */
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

    @Override
    public Map<String, String> diagnostics() {
        Map<String, String> out = new LinkedHashMap<>();
        ExtensionContext active = context;
        if (poolGuard != null) {
            PoolHeadroomGuard.Assessment assessment = active != null
                ? poolGuard.evaluate(active)
                : poolGuard.lastAssessment();
            if (active != null && assessment.recovered()) {
                limiters.values().forEach(l -> l.wakeWaiting(active));
            }
            out.put("pool", PoolHeadroomGuard.formatUsage(assessment.usage())
                + (assessment.shedding() ? " [SHEDDING: " + assessment.reason() + "]" : ""));
        }
        for (Map.Entry<String, AimdVegasLimiter> entry : limiters.entrySet()) {
            String label = entry.getKey().equals(SHARED_KEY) ? "shared" : entry.getKey();
            out.put(label, entry.getValue().formatDiagnostic(active));
        }
        return out;
    }

    private AimdVegasLimiter limiterFor(String topic, TopicOptions options) {
        String key = shared ? SHARED_KEY : topic;
        AimdVegasLimiter limiter = limiters.computeIfAbsent(key, k -> {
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
                globalMaxConcurrency,
                nodeRefreshInterval,
                backoffRatio,
                additiveIncrease,
                backoffCooldown,
                maxBackoffPause,
                honorRetryAfter,
                deferDelay,
                latencyTolerance,
                latencyHoldThreshold,
                latencySmoothing,
                baselineDecay,
                minLatencySamples,
                minLatencyFloor
            );
            return new AimdVegasLimiter(k, cfg, poolGuard);
        });
        limiter.bindTopic(topic);
        gatedTopics.add(topic);
        return limiter;
    }

    private void observeDecision(
        AimdVegasLimiter limiter,
        Decision decision,
        Duration elapsed,
        ExtensionContext active
    ) {
        switch (decision) {
            case Decision.Success _ -> limiter.recordSuccess(elapsed, active);
            case Decision.Retry r -> {
                if (r.retryAfter() != null || isBackpressureCause(r.cause())) {
                    limiter.recordBackpressure(r.retryAfter(), active);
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
        ExtensionContext active
    ) {
        boolean anyBackpressure = false;
        Duration longestRetryAfter = null;
        int successes = 0;
        for (Task<?> task : batch) {
            Decision d = decisions == null ? null : decisions.get(task.id());
            if (d == null || d instanceof Decision.Success) {
                successes++;
            } else if (d instanceof Decision.Retry r && (r.retryAfter() != null || isBackpressureCause(r.cause()))) {
                anyBackpressure = true;
                if (r.retryAfter() != null && (longestRetryAfter == null || r.retryAfter().compareTo(longestRetryAfter) > 0)) {
                    longestRetryAfter = r.retryAfter();
                }
            }
        }
        if (anyBackpressure) {
            limiter.recordBackpressure(longestRetryAfter, active);
        } else if (successes > 0) {
            limiter.recordSuccess(elapsed, active);
        }
    }

    private void observeFailure(
        AimdVegasLimiter limiter,
        RetryPolicy retryPolicy,
        Throwable t,
        ExtensionContext active
    ) {
        if (t instanceof VirtualMachineError || t instanceof LinkageError) {
            return;
        }
        if (retryPolicy.classify(t) == RetryPolicy.FailureKind.DEAD_LETTER) {
            return;
        }
        if (isBackpressureCause(t)) {
            limiter.recordBackpressure(null, active);
        }
    }

    private boolean isBackpressureCause(Throwable cause) {
        return cause instanceof TaskTimeoutException
            || cause instanceof InterruptedException
            || backpressurePredicate.test(cause);
    }

    private static Duration nonNegativeDuration(Instant start, Instant end) {
        Duration d = Duration.between(start, end);
        return d.isNegative() ? Duration.ZERO : d;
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
        private Duration backoffCooldown = Duration.ofSeconds(1);
        private Duration maxBackoffPause = Duration.ofSeconds(5);
        private boolean honorRetryAfter = true;
        private Duration deferDelay = Duration.ofMillis(100);
        private double latencyTolerance = 2.0;
        private double latencyHoldThreshold = 1.5;
        private double latencySmoothing = 0.25;
        private double baselineDecay = 0.01;
        private int minLatencySamples = 3;
        private Duration minLatencyFloor = Duration.ofMillis(1);
        private Predicate<Throwable> backpressurePredicate = _ -> true;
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

        /** Shares one adaptive concurrency budget across all matching topics on this node. */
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
         * {@link TopicOptions#concurrency()}).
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
         * the topic via {@link ExtensionContext#admin()} (zero SQL changes, zero hot-path overhead).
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
         * Cooldown after a multiplicative drop during which neither ramp-up nor repeated wave
         * drops occur (default {@code 1s}; {@link Duration#ZERO} disables cooldown).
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
         * Ratio {@code smoothedRtt / baselineRtt} above which Vegas/Gradient trims concurrency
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
         * Ratio {@code smoothedRtt / baselineRtt} above which additive ramp-up pauses and holds
         * concurrency steady (default {@code 1.5}; must be in {@code [1.0, latencyTolerance]}).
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

        /** Slow drift factor allowing stale baseline RTT minimums to relax upward, in {@code [0.0, 0.5]} (default {@code 0.01}). */
        public Builder baselineDecay(double baselineDecay) {
            if (!Double.isFinite(baselineDecay) || baselineDecay < 0.0 || baselineDecay > 0.5) {
                throw new IllegalArgumentException(
                    "baselineDecay must be in [0.0, 0.5] (got " + baselineDecay + ")");
            }
            this.baselineDecay = baselineDecay;
            return this;
        }

        /** Minimum healthy latency samples before Vegas/Gradient latency trimming engages (default {@code 3}). */
        public Builder minLatencySamples(int minLatencySamples) {
            if (minLatencySamples < 1) {
                throw new IllegalArgumentException("minLatencySamples must be >= 1");
            }
            this.minLatencySamples = minLatencySamples;
            return this;
        }

        /** Minimum baseline RTT below which latency ratios are ignored as timer noise (default {@code 1ms}). */
        public Builder minLatencyFloor(Duration minLatencyFloor) {
            Objects.requireNonNull(minLatencyFloor, "minLatencyFloor");
            if (minLatencyFloor.isNegative()) {
                throw new IllegalArgumentException("minLatencyFloor must be >= 0");
            }
            this.minLatencyFloor = minLatencyFloor;
            return this;
        }

        /**
         * Predicate selecting which retry/thrown causes count as downstream backpressure (default:
         * all non-dead-lettered retry causes). {@link Decision.Retry} with non-null
         * {@code retryAfter} and {@link TaskTimeoutException} always count as backpressure.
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
            return new AdaptiveConcurrency(this);
        }
    }
}
