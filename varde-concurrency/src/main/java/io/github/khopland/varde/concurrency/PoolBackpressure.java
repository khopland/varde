package io.github.khopland.varde.concurrency;

import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiPredicate;
import java.util.function.ToIntBiFunction;
import java.util.stream.Collectors;

import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Automatic database connection-pool headroom protection for Varde workers.
 *
 * <p>Reads {@link ExtensionContext#poolUsage()} before claims without touching SQL or adding
 * round trips. When active connections exceed {@link PoolHeadroom#maxUtilization()} or threads
 * wait for connections, matching topics automatically defer claims (or throttle to a configurable
 * per-topic floor) so background workers never starve live web traffic sharing the same HikariCP
 * or Agroal pool.
 *
 * <pre>{@code
 * PoolBackpressure poolGuard = PoolBackpressure.builder()
 *     .maxUtilization(0.75)
 *     .resumeUtilization(0.65)
 *     .excludeTopics(URGENT_PAYMENTS)
 *     .build();
 * Varde.builder(dataSource).extension(poolGuard)...
 * }</pre>
 */
public final class PoolBackpressure implements TopicExtension {

    private static final Logger log = LoggerFactory.getLogger(PoolBackpressure.class);

    private final String name;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final PoolHeadroom policy;
    private final ToIntBiFunction<String, TopicOptions> floorFor;
    private final @Nullable Duration probeInterval;
    private final PoolHeadroomGuard guard;

    private final Map<String, TopicGate> topicGates = new ConcurrentHashMap<>();
    private final LongAdder deferredClaims = new LongAdder();
    private final LongAdder throttledClaims = new LongAdder();
    private volatile @Nullable ExtensionContext context;
    private volatile @Nullable ScheduledExecutorService probeExecutor;

    private PoolBackpressure(Builder builder) {
        this.name = builder.name != null ? builder.name : "pool-backpressure";
        this.appliesTo = builder.appliesTo;
        this.policy = builder.headroom.build();
        this.floorFor = builder.floorFor != null
            ? builder.floorFor
            : (_, _) -> this.policy.floorConcurrency();
        this.probeInterval = builder.probeInterval;
        this.guard = new PoolHeadroomGuard(this.policy);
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
        stopProbe();
        topicGates.clear();
        guard.reset();
        this.context = context;
        if (probeInterval != null) {
            ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon(true).name("varde-" + name + "-probe").factory());
            probeExecutor = exec;
            long periodMs = Math.max(1L, probeInterval.toMillis());
            var _ = exec.scheduleWithFixedDelay(this::probeIfShedding, periodMs, periodMs, TimeUnit.MILLISECONDS);
        }
    }

    @Override
    public void onClose() {
        stopProbe();
        context = null;
    }

    private void stopProbe() {
        ScheduledExecutorService exec = probeExecutor;
        probeExecutor = null;
        if (exec != null) {
            exec.shutdownNow();
        }
    }

    private void probeIfShedding() {
        if (!guard.isShedding()) {
            return;
        }
        try {
            refresh();
        } catch (RuntimeException e) {
            log.debug("Pool backpressure probe failed for '{}': {}", name, e.toString());
        }
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        int floor = floorFor.applyAsInt(topic, options);
        if (floor < 0) {
            throw new IllegalArgumentException(
                "floorFor returned negative floor " + floor + " for topic '" + topic + "'");
        }
        TopicGate gate = topicGates.computeIfAbsent(topic, t -> new TopicGate(t, floor));
        return gate;
    }

    /**
     * Re-evaluates {@link ExtensionContext#poolUsage()} immediately and wakes any deferred topics
     * if pool pressure has recovered.
     *
     * @return {@code true} if the guard is currently shedding, {@code false} if healthy
     */
    public boolean refresh() {
        ExtensionContext active = context;
        if (active == null) {
            return false;
        }
        PoolHeadroomGuard.Assessment assessment = guard.evaluate(active);
        if (assessment.recovered()) {
            wakeDeferred(active);
        }
        return assessment.shedding();
    }

    /** Returns an immutable snapshot of current pool-protection state and counters. */
    public PoolBackpressureSnapshot snapshot() {
        PoolHeadroomGuard.Assessment last = guard.lastAssessment();
        return new PoolBackpressureSnapshot(
            last.shedding(), last.usage(), last.reason(), deferredClaims.sum(), throttledClaims.sum());
    }

    /** Current in-flight claimed tasks tracked by this extension on {@code topic}. */
    public int inFlight(String topic) {
        TopicGate gate = topicGates.get(Objects.requireNonNull(topic, "topic"));
        return gate != null ? gate.inFlight() : 0;
    }

    /** Current in-flight claimed tasks tracked by this extension on {@code topic}. */
    public int inFlight(TopicRef<?> topic) {
        return inFlight(Objects.requireNonNull(topic, "topic").name());
    }

    /** Policy currently in effect. */
    public PoolHeadroom policy() {
        return policy;
    }

    /** Snapshot of topics currently protected by this extension on this node. */
    public Set<String> gatedTopics() {
        return Set.copyOf(topicGates.keySet());
    }

    /** Total claims deferred due to pool pressure. */
    public long deferredCount() {
        return deferredClaims.sum();
    }

    /** Total claims narrowed to a shedding floor due to pool pressure. */
    public long throttledCount() {
        return throttledClaims.sum();
    }

    @Override
    public Map<String, String> diagnostics() {
        ExtensionContext active = context;
        PoolHeadroomGuard.Assessment assessment = active != null
            ? guard.evaluate(active)
            : guard.lastAssessment();
        if (active != null && assessment.recovered()) {
            wakeDeferred(active);
        }
        Map<String, String> out = new LinkedHashMap<>();
        out.put("pool", PoolHeadroomGuard.formatUsage(assessment.usage()));
        out.put("state", (assessment.shedding() ? "SHEDDING" : "HEALTHY") + " (" + assessment.reason() + ")");
        out.put("deferred", Long.toString(deferredClaims.sum()));
        if (throttledClaims.sum() > 0L) {
            out.put("throttled", Long.toString(throttledClaims.sum()));
        }
        for (TopicGate gate : topicGates.values()) {
            int activeTasks = gate.inFlight();
            if (assessment.shedding() || activeTasks > 0) {
                String mode = assessment.shedding()
                    ? (gate.floor == 0 ? "shedding" : "throttled")
                    : "normal";
                out.put(gate.topic, mode + " (floor=" + gate.floor + ", inFlight=" + activeTasks + ")");
            }
        }
        return out;
    }

    private void wakeDeferred(ExtensionContext active) {
        for (TopicGate gate : topicGates.values()) {
            if (gate.clearDeferred()) {
                active.wakeTopic(gate.topic);
            }
        }
    }

    private final class TopicGate implements ClaimGate {
        private final String topic;
        private final int floor;
        private final ReentrantLock lock = new ReentrantLock();
        private int inFlight;
        private boolean deferred;

        private TopicGate(String topic, int floor) {
            this.topic = topic;
            this.floor = floor;
        }

        int inFlight() {
            lock.lock();
            try {
                return inFlight;
            } finally {
                lock.unlock();
            }
        }

        boolean clearDeferred() {
            lock.lock();
            try {
                boolean was = deferred;
                deferred = false;
                return was;
            } finally {
                lock.unlock();
            }
        }

        @Override
        public ClaimPermit beforeClaim(int maxTasks) {
            ExtensionContext active = context;
            if (active == null) {
                return ClaimPermit.defer(policy.deferDelay());
            }
            PoolHeadroomGuard.Assessment assessment = guard.evaluate(active);
            if (assessment.recovered()) {
                wakeDeferred(active);
            }
            lock.lock();
            try {
                if (!assessment.shedding()) {
                    deferred = false;
                    inFlight += maxTasks;
                    return ClaimPermit.allow(maxTasks);
                }
                if (floor == 0) {
                    deferred = true;
                    deferredClaims.increment();
                    return ClaimPermit.defer(policy.deferDelay());
                }
                int available = floor - inFlight;
                if (available <= 0) {
                    deferred = true;
                    deferredClaims.increment();
                    return ClaimPermit.defer(policy.deferDelay());
                }
                int grant = Math.min(maxTasks, available);
                inFlight += grant;
                if (grant < maxTasks) {
                    throttledClaims.increment();
                }
                return ClaimPermit.allow(grant);
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void afterClaim(int allowed, int claimed) {
            int unused = allowed - claimed;
            if (unused <= 0) {
                return;
            }
            lock.lock();
            try {
                inFlight = Math.max(0, inFlight - unused);
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void onBatchFinished(int claimed) {
            boolean shouldWake = false;
            lock.lock();
            try {
                inFlight = Math.max(0, inFlight - claimed);
                if (deferred && (!guard.isShedding() || (floor > 0 && inFlight < floor))) {
                    deferred = false;
                    shouldWake = true;
                }
            } finally {
                lock.unlock();
            }
            if (shouldWake) {
                ExtensionContext active = context;
                if (active != null) {
                    active.wakeTopic(topic);
                }
            }
        }
    }

    public static final class Builder {
        private @Nullable String name;
        private BiPredicate<String, TopicOptions> appliesTo = (_, _) -> true;
        private final PoolHeadroom.Builder headroom = PoolHeadroom.builder();
        private @Nullable ToIntBiFunction<String, TopicOptions> floorFor;
        private @Nullable Duration probeInterval;

        private Builder() {}

        public Builder name(String name) {
            if (Objects.requireNonNull(name, "name").isBlank()) {
                throw new IllegalArgumentException("name must not be blank");
            }
            this.name = name;
            return this;
        }

        /** Protects the pool by shedding only these topics (default: all worker topics). */
        public Builder topics(TopicRef<?>... topics) {
            String[] names = new String[Objects.requireNonNull(topics, "topics").length];
            for (int i = 0; i < topics.length; i++) {
                names[i] = Objects.requireNonNull(topics[i], "topic").name();
            }
            return topicNames(names);
        }

        /** Protects the pool by shedding only topics with these names. */
        public Builder topicNames(String... topicNames) {
            Set<String> names = validateTopicNames(topicNames);
            return appliesTo((topic, _) -> names.contains(topic));
        }

        /** Protects the pool across all worker topics except these urgent ones. */
        public Builder excludeTopics(TopicRef<?>... topics) {
            String[] names = new String[Objects.requireNonNull(topics, "topics").length];
            for (int i = 0; i < topics.length; i++) {
                names[i] = Objects.requireNonNull(topics[i], "topic").name();
            }
            return excludeTopicNames(names);
        }

        /** Protects the pool across all worker topics except those with these names. */
        public Builder excludeTopicNames(String... topicNames) {
            Set<String> excluded = validateTopicNames(topicNames);
            return appliesTo((topic, _) -> !excluded.contains(topic));
        }

        /** Sheds only topics matching {@code appliesTo}. */
        public Builder appliesTo(BiPredicate<String, TopicOptions> appliesTo) {
            this.appliesTo = Objects.requireNonNull(appliesTo, "appliesTo");
            return this;
        }

        /** Pool active/max fraction at or above which shedding activates (default {@code 0.75}). */
        public Builder maxUtilization(double maxUtilization) {
            this.headroom.maxUtilization(maxUtilization);
            return this;
        }

        /** Pool active/max fraction at or below which shedding clears (default {@code maxUtilization - 0.10}). */
        public Builder resumeUtilization(double resumeUtilization) {
            this.headroom.resumeUtilization(resumeUtilization);
            return this;
        }

        /** Recent connection wait duration that triggers shedding immediately (default {@code 100 ms}). */
        public Builder maxWait(Duration maxWait) {
            this.headroom.maxWait(maxWait);
            return this;
        }

        /**
         * Maximum in-flight tasks allowed per topic while shedding (default {@code 0}: defer all
         * non-urgent claims while pool pressure is high).
         */
        public Builder floorConcurrency(int floorConcurrency) {
            this.headroom.floorConcurrency(floorConcurrency);
            return this;
        }

        /**
         * Per-topic floor override while shedding (e.g. allow 1-2 in-flight tasks on higher-priority
         * topics while bulk topics shed to 0).
         */
        public Builder floorFor(ToIntBiFunction<String, TopicOptions> floorFor) {
            this.floorFor = Objects.requireNonNull(floorFor, "floorFor");
            return this;
        }

        /** Delay returned in {@link ClaimGate.ClaimPermit#defer(Duration)} when shedding (default {@code 200 ms}). */
        public Builder deferDelay(Duration deferDelay) {
            this.headroom.deferDelay(deferDelay);
            return this;
        }

        /**
         * Optional background probe interval that wakes deferred topics early if pool pressure
         * drops while workers are sleeping in a defer (default: disabled; workers re-check on
         * {@link #deferDelay(Duration)} or when {@link PoolBackpressure#refresh()} is called).
         */
        public Builder probeInterval(Duration probeInterval) {
            Objects.requireNonNull(probeInterval, "probeInterval");
            if (probeInterval.isNegative() || probeInterval.isZero()) {
                throw new IllegalArgumentException("probeInterval must be positive (got " + probeInterval + ")");
            }
            this.probeInterval = probeInterval;
            return this;
        }

        public PoolBackpressure build() {
            return new PoolBackpressure(this);
        }

        private static Set<String> validateTopicNames(String... topicNames) {
            Set<String> names = Arrays.stream(Objects.requireNonNull(topicNames, "topicNames"))
                .map(t -> Objects.requireNonNull(t, "topic"))
                .collect(Collectors.toUnmodifiableSet());
            if (names.isEmpty()) {
                throw new IllegalArgumentException("topics must not be empty");
            }
            if (names.stream().anyMatch(String::isBlank)) {
                throw new IllegalArgumentException("topic names must not be blank");
            }
            return names;
        }
    }
}
