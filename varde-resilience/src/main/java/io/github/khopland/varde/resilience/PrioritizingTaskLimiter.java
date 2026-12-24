package io.github.khopland.varde.resilience;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiPredicate;

import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;

/**
 * Node-wide shared worker permit pool across topics that favors higher-priority topics over lower-priority ones.
 *
 * <pre>{@code
 * PrioritizingTaskLimiter limiter = PrioritizingTaskLimiter.builder(16)
 *     .priority(SoknadHandler.class, 10)
 *     .priority(HovedkjoringHandler.class, 0)
 *     .reserve(10, 4) // keep 4 permits available for priority >= 10 topics
 *     .build();
 * Varde.builder(dataSource).extension(limiter)...
 * }</pre>
 *
 * <p>Permits are acquired before a worker claims tasks from Postgres and released as soon as unused permits are
 * refunded in {@link ClaimGate#afterClaim(int, int)} or finished tasks complete in
 * {@link ClaimGate#onBatchFinished(int)}. Tasks that cannot obtain a permit stay queued in Postgres instead of
 * being claimed and held in memory.
 *
 * <p>Higher integer priorities take precedence over lower ones, matching Varde's task priority convention. When the
 * pool is under contention, freed permits are handed to waiting higher-priority topics first and lower-priority
 * workers defer while higher-priority demand is waiting. Optional {@link Builder#reserve(int, int)} tiers cap how
 * many permits lower-priority topics may hold combined so interactive topics can start immediately without waiting
 * for a saturated batch topic to finish a running batch.
 */
public final class PrioritizingTaskLimiter implements TopicExtension {

    private static final Duration DEFAULT_DEFER_DELAY = Duration.ofMillis(200);
    private static final Duration MIN_WAITER_TTL = Duration.ofMillis(50);

    private final String name;
    private final int maxPermits;
    private final int defaultPriority;
    private final Duration deferDelay;
    private final Duration waiterTtl;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final Map<String, Integer> priorities;
    private final List<Reservation> reservations;

    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, Integer> inUseByTopic = new HashMap<>();
    private final Map<String, Waiter> waiting = new HashMap<>();
    private int inUse;
    private long nextWaiterSeq;
    private final LongAdder deferredCount = new LongAdder();

    private volatile InstantSource clock = InstantSource.system();
    private volatile @Nullable ExtensionContext context;

    private PrioritizingTaskLimiter(Builder builder) {
        this.name = builder.name;
        this.maxPermits = builder.maxPermits;
        this.defaultPriority = builder.defaultPriority;
        this.deferDelay = builder.deferDelay;
        Duration doubled = builder.deferDelay.multipliedBy(2);
        this.waiterTtl = doubled.compareTo(MIN_WAITER_TTL) < 0 ? MIN_WAITER_TTL : doubled;
        this.appliesTo = builder.appliesTo;
        this.priorities = Map.copyOf(builder.priorities);
        this.reservations = builder.reservations.entrySet().stream()
            .map(e -> new Reservation(e.getKey(), e.getValue()))
            .sorted(Comparator.comparingInt(Reservation::minPriority).reversed())
            .toList();
    }

    /** Creates a builder for a shared pool of {@code maxPermits} concurrent tasks on this node. */
    public static Builder builder(int maxPermits) {
        return new Builder(maxPermits);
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
        this.context = context;
        this.clock = context.clock();
        lock.lock();
        try {
            inUse = 0;
            inUseByTopic.clear();
            waiting.clear();
            nextWaiterSeq = 0L;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void onClose() {
        this.context = null;
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        int topicPriority = priority(topic);
        return new ClaimGate() {
            @Override
            public ClaimPermit beforeClaim(int maxTasks) {
                return acquire(topic, topicPriority, maxTasks);
            }

            @Override
            public void afterClaim(int allowed, int claimed) {
                int unused = allowed - claimed;
                if (unused > 0 || claimed == 0) {
                    release(topic, unused, claimed == 0);
                }
            }

            @Override
            public void onBatchFinished(int claimed) {
                if (claimed > 0) {
                    release(topic, claimed, false);
                }
            }
        };
    }

    @Override
    public Map<String, String> diagnostics() {
        lock.lock();
        try {
            pruneExpiredLocked(clock.instant());
            Map<String, String> diag = new LinkedHashMap<>();
            diag.put("permits", inUse + "/" + maxPermits + " in use (" + (maxPermits - inUse) + " available)");
            if (!reservations.isEmpty()) {
                List<String> resParts = new ArrayList<>(reservations.size());
                for (Reservation r : reservations) {
                    resParts.add("priority>=" + r.minPriority + ":" + r.permits);
                }
                diag.put("reservations", String.join(", ", resParts));
            }
            if (!waiting.isEmpty()) {
                List<Waiter> ordered = new ArrayList<>(waiting.values());
                ordered.sort(Waiter.ORDER);
                List<String> waitParts = new ArrayList<>(ordered.size());
                for (Waiter w : ordered) {
                    waitParts.add(w.topic + "(p=" + w.priority + ", demand=" + w.demand + ")");
                }
                diag.put("waiting", String.join(", ", waitParts));
            }
            if (!inUseByTopic.isEmpty()) {
                List<String> topics = new ArrayList<>(inUseByTopic.keySet());
                topics.sort(String::compareTo);
                for (String t : topics) {
                    int held = inUseByTopic.getOrDefault(t, 0);
                    if (held > 0) {
                        diag.put("topic." + t, held + " in use (priority=" + priority(t) + ")");
                    }
                }
            }
            return Map.copyOf(diag);
        } finally {
            lock.unlock();
        }
    }

    /** Maximum concurrent task permits managed by this pool on this node. */
    public int maxPermits() {
        return maxPermits;
    }

    /** Total permits currently held by claimed or running tasks. */
    public int inUsePermits() {
        lock.lock();
        try {
            return inUse;
        } finally {
            lock.unlock();
        }
    }

    /** Permits currently not held by any topic (before reservations or waiting higher-priority demand). */
    public int availablePermits() {
        lock.lock();
        try {
            return maxPermits - inUse;
        } finally {
            lock.unlock();
        }
    }

    /** Number of topics currently waiting for permits on this node. */
    public int waitingTopicCount() {
        lock.lock();
        try {
            pruneExpiredLocked(clock.instant());
            return waiting.size();
        } finally {
            lock.unlock();
        }
    }

    /** Total number of times a claim was deferred by this limiter on this node. */
    public long deferredCount() {
        return deferredCount.sum();
    }

    /** Permits currently held by {@code topic}. */
    public int inUsePermits(String topic) {
        Objects.requireNonNull(topic, "topic");
        lock.lock();
        try {
            return inUseByTopic.getOrDefault(topic, 0);
        } finally {
            lock.unlock();
        }
    }

    /** Permits currently held by {@code topic}. */
    public int inUsePermits(Class<? extends TopicSpec<?>> topic) {
        return inUsePermits(SpecResolver.topicName(Objects.requireNonNull(topic, "topic")));
    }

    /** Configured priority for {@code topic} (higher means more urgent). */
    public int priority(String topic) {
        Objects.requireNonNull(topic, "topic");
        return priorities.getOrDefault(topic, defaultPriority);
    }

    /** Configured priority for {@code topic} (higher means more urgent). */
    public int priority(Class<? extends TopicSpec<?>> topic) {
        return priority(SpecResolver.topicName(Objects.requireNonNull(topic, "topic")));
    }

    private ClaimGate.ClaimPermit acquire(String topic, int topicPriority, int maxTasks) {
        int requested = Math.max(1, maxTasks);
        lock.lock();
        try {
            Instant now = clock.instant();
            pruneExpiredLocked(now);
            int grantable = computeGrantableLocked(topicPriority, requested);
            if (grantable >= 1) {
                inUse += grantable;
                inUseByTopic.merge(topic, grantable, Integer::sum);
                waiting.remove(topic);
                return ClaimGate.ClaimPermit.allow(grantable);
            }
            int cappedDemand = Math.min(requested, maxPermits);
            Waiter existing = waiting.get(topic);
            long seq = existing != null ? existing.seq : ++nextWaiterSeq;
            waiting.put(topic, new Waiter(topic, topicPriority, cappedDemand, seq, now.plus(waiterTtl)));
            deferredCount.increment();
            return ClaimGate.ClaimPermit.defer(deferDelay);
        } finally {
            lock.unlock();
        }
    }

    private void release(String topic, int count, boolean emptyClaim) {
        List<String> toWake = null;
        lock.lock();
        try {
            if (count > 0) {
                int held = inUseByTopic.getOrDefault(topic, 0);
                int actual = Math.min(count, held);
                if (actual > 0) {
                    inUse -= actual;
                    int remaining = held - actual;
                    if (remaining == 0) {
                        inUseByTopic.remove(topic);
                    } else {
                        inUseByTopic.put(topic, remaining);
                    }
                }
            }
            if (emptyClaim) {
                waiting.remove(topic);
            }
            Instant now = clock.instant();
            pruneExpiredLocked(now);
            toWake = selectWaitersToWakeLocked();
        } finally {
            lock.unlock();
        }
        wake(toWake);
    }

    private int computeGrantableLocked(int topicPriority, int requested) {
        int free = maxPermits - inUse;
        if (free <= 0) {
            return 0;
        }
        int higherDemand = 0;
        for (Waiter w : waiting.values()) {
            if (w.priority > topicPriority) {
                higherDemand += w.demand;
                if (higherDemand >= free) {
                    return 0;
                }
            }
        }
        int byGlobal = free - higherDemand;
        int byReserve = maxPermits;
        for (Reservation r : reservations) {
            if (topicPriority < r.minPriority) {
                int maxBelow = maxPermits - r.permits;
                int usedBelow = inUseBelowLocked(r.minPriority);
                int allowedBelow = maxBelow - usedBelow;
                if (allowedBelow <= 0) {
                    return 0;
                }
                if (allowedBelow < byReserve) {
                    byReserve = allowedBelow;
                }
            }
        }
        return Math.min(requested, Math.min(byGlobal, byReserve));
    }

    private int inUseBelowLocked(int minPriority) {
        int sum = 0;
        for (Map.Entry<String, Integer> entry : inUseByTopic.entrySet()) {
            if (priority(entry.getKey()) < minPriority) {
                sum += entry.getValue();
            }
        }
        return sum;
    }

    private void pruneExpiredLocked(Instant now) {
        if (waiting.isEmpty()) {
            return;
        }
        waiting.values().removeIf(w -> !w.expiresAt.isAfter(now));
    }

    /**
     * Picks waiting topics that can make progress with the currently available permits, highest priority first.
     * Woken topics stay in {@link #waiting} until their worker re-enters {@link #acquire} (or their TTL expires)
     * so a lower-priority worker's immediate prefetch cannot take permits freed for a higher-priority waiter.
     */
    private List<String> selectWaitersToWakeLocked() {
        if (waiting.isEmpty()) {
            return List.of();
        }
        int free = maxPermits - inUse;
        if (free <= 0) {
            return List.of();
        }
        List<Waiter> ordered = new ArrayList<>(waiting.values());
        ordered.sort(Waiter.ORDER);
        List<String> wakeList = new ArrayList<>();
        int remainingFree = free;
        // Track simulated grants per reservation tier so lower-priority waiters aren't woken spuriously
        int[] simUsedBelow = reservations.isEmpty() ? null : new int[reservations.size()];
        if (simUsedBelow != null) {
            for (int i = 0; i < reservations.size(); i++) {
                simUsedBelow[i] = inUseBelowLocked(reservations.get(i).minPriority);
            }
        }
        for (Waiter w : ordered) {
            if (remainingFree <= 0) {
                break;
            }
            int limit = Math.min(w.demand, remainingFree);
            if (simUsedBelow != null) {
                for (int i = 0; i < reservations.size(); i++) {
                    Reservation r = reservations.get(i);
                    if (w.priority < r.minPriority) {
                        int room = (maxPermits - r.permits) - simUsedBelow[i];
                        limit = Math.min(limit, room);
                    }
                }
            }
            if (limit >= 1) {
                wakeList.add(w.topic);
                remainingFree -= limit;
                if (simUsedBelow != null) {
                    for (int i = 0; i < reservations.size(); i++) {
                        if (w.priority < reservations.get(i).minPriority) {
                            simUsedBelow[i] += limit;
                        }
                    }
                }
            }
        }
        return wakeList;
    }

    private void wake(Collection<String> topics) {
        if (topics.isEmpty()) {
            return;
        }
        ExtensionContext ctx = context;
        if (ctx != null) {
            for (String topic : topics) {
                ctx.wakeTopic(topic);
            }
        }
    }

    private record Reservation(int minPriority, int permits) {}

    private record Waiter(String topic, int priority, int demand, long seq, Instant expiresAt) {
        static final Comparator<Waiter> ORDER = Comparator
            .comparingInt(Waiter::priority).reversed()
            .thenComparingLong(Waiter::seq);
    }

    /** Configures a {@link PrioritizingTaskLimiter}. */
    public static final class Builder {

        private final int maxPermits;
        private String name = "prioritizing-task-limiter";
        private int defaultPriority;
        private Duration deferDelay = DEFAULT_DEFER_DELAY;
        private BiPredicate<String, TopicOptions> appliesTo = (_, _) -> true;
        private final Map<String, Integer> priorities = new HashMap<>();
        private final Map<Integer, Integer> reservations = new HashMap<>();

        private Builder(int maxPermits) {
            if (maxPermits < 1) {
                throw new IllegalArgumentException("maxPermits must be >= 1");
            }
            this.maxPermits = maxPermits;
        }

        /** Extension name used in health diagnostics (default {@code "prioritizing-task-limiter"}). */
        public Builder name(String name) {
            Objects.requireNonNull(name, "name");
            if (name.isBlank()) {
                throw new IllegalArgumentException("name must not be blank");
            }
            this.name = name;
            return this;
        }

        /** Sets the priority for a topic (higher integer = higher priority). */
        public Builder priority(String topic, int priority) {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank()) {
                throw new IllegalArgumentException("topic must not be blank");
            }
            priorities.put(topic, priority);
            return this;
        }

        /** Sets the priority for a typed topic spec or handler (higher integer = higher priority). */
        public Builder priority(Class<? extends TopicSpec<?>> topic, int priority) {
            return priority(SpecResolver.topicName(Objects.requireNonNull(topic, "topic")), priority);
        }

        /** Default priority for topics without an explicit {@link #priority} entry (default {@code 0}). */
        public Builder defaultPriority(int defaultPriority) {
            this.defaultPriority = defaultPriority;
            return this;
        }

        /**
         * Reserves {@code permits} slots for topics with priority {@code >= minPriority} by capping the combined
         * permits held by all topics with priority {@code < minPriority} to {@code maxPermits - permits}.
         *
         * <p>May be called multiple times for distinct priority tiers.
         */
        public Builder reserve(int minPriority, int permits) {
            if (permits < 1 || permits >= maxPermits) {
                throw new IllegalArgumentException(
                    "reserved permits must be in [1, maxPermits - 1] (got " + permits + " for maxPermits=" + maxPermits + ")");
            }
            reservations.put(minPriority, permits);
            return this;
        }

        /**
         * Safety-net sleep duration when a worker defers because no permits are available (default {@code 200ms}).
         * Waiting topics are woken immediately via {@link ExtensionContext#wakeTopic(String)} as soon as permits
         * are released.
         */
        public Builder deferDelay(Duration deferDelay) {
            Objects.requireNonNull(deferDelay, "deferDelay");
            if (deferDelay.isNegative() || deferDelay.isZero()) {
                throw new IllegalArgumentException("deferDelay must be positive");
            }
            this.deferDelay = deferDelay;
            return this;
        }

        /** Only the topics of these specs or handlers share the pool (default: every topic this node processes). */
        @SafeVarargs
        public final Builder topics(Class<? extends TopicSpec<?>>... topics) {
            Objects.requireNonNull(topics, "topics");
            String[] names = new String[topics.length];
            for (int i = 0; i < topics.length; i++) {
                names[i] = SpecResolver.topicName(Objects.requireNonNull(topics[i], "topic"));
            }
            return topicNames(names);
        }

        /** Only these topic names share the pool (default: every topic this node processes). */
        public Builder topicNames(String... topicNames) {
            return appliesTo(TopicSelection.ofNames(topicNames));
        }

        /** Only topics matching this predicate share the pool. */
        public Builder appliesTo(BiPredicate<String, TopicOptions> appliesTo) {
            this.appliesTo = Objects.requireNonNull(appliesTo, "appliesTo");
            return this;
        }

        public PrioritizingTaskLimiter build() {
            return new PrioritizingTaskLimiter(this);
        }
    }
}
