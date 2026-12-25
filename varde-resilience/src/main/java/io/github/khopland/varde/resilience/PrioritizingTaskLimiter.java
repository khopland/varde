package io.github.khopland.varde.resilience;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiPredicate;
import java.util.stream.Collectors;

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
 * workers defer while higher-priority demand is waiting. Topics with the same priority take turns: the one that holds the
 * fewest permits goes first, and then the one that has waited the longest. Optional {@link Builder#reserve(int, int)} tiers cap how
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
    private final Map<WaiterKey, Waiter> waiting = new HashMap<>();
    private int inUse;
    private long nextWaiterSeq;
    private final LongAdder deferredCount = new LongAdder();

    private volatile InstantSource clock = InstantSource.system();
    private volatile @Nullable ExtensionContext context;

    private PrioritizingTaskLimiter(Builder builder) {
        this.name = builder.nameOrDefault();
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
                Map<String, Integer> demand = new LinkedHashMap<>();
                waitersInOrderLocked().forEach(w -> demand.merge(w.topic, w.demand, Integer::sum));
                diag.put("waiting", demand.entrySet().stream()
                    .map(e -> e.getKey() + "(p=" + priority(e.getKey()) + ", demand=" + e.getValue() + ")")
                    .collect(Collectors.joining(", ")));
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
            return Collections.unmodifiableMap(diag);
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
            return (int) waiting.keySet().stream().map(WaiterKey::topic).distinct().count();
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
        WaiterKey key = new WaiterKey(topic, Thread.currentThread());
        int granted;
        Set<String> toWake = Set.of();
        lock.lock();
        try {
            Instant now = clock.instant();
            pruneExpiredLocked(now);
            granted = grantableLocked(topic, topicPriority, maxTasks);
            if (granted >= 1) {
                inUse += granted;
                inUseByTopic.merge(topic, granted, Integer::sum);
                waiting.remove(key);
                toWake = topicsToWakeLocked(); // it may have left some that others waited behind it for
                toWake.remove(topic);
            } else {
                Waiter before = waiting.get(key);
                long seq = before != null ? before.seq : ++nextWaiterSeq;
                waiting.put(key, new Waiter(topic, topicPriority, Math.min(maxTasks, maxPermits), seq, now.plus(waiterTtl)));
                deferredCount.increment();
            }
        } finally {
            lock.unlock();
        }
        wake(toWake);
        return granted >= 1 ? ClaimGate.ClaimPermit.allow(granted) : ClaimGate.ClaimPermit.defer(deferDelay);
    }

    private void release(String topic, int count, boolean emptyClaim) {
        Set<String> toWake;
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
                waiting.keySet().removeIf(w -> w.topic.equals(topic)); // there is nothing for its other workers either
            }
            pruneExpiredLocked(clock.instant());
            toWake = topicsToWakeLocked();
        } finally {
            lock.unlock();
        }
        wake(toWake);
    }

    /** How many permits a topic may have, once those that go before it have theirs. */
    private int grantableLocked(String topic, int topicPriority, int requested) {
        long since = waiting.values().stream().filter(w -> w.topic.equals(topic)).mapToLong(Waiter::seq).min().orElse(Long.MAX_VALUE);
        Waiter self = new Waiter(topic, topicPriority, requested, since, Instant.MAX);
        Comparator<Waiter> order = orderLocked();
        List<Waiter> ahead = waiting.values().stream().filter(w -> !w.topic.equals(topic) && order.compare(w, self) < 0).toList();
        return Math.min(requested, roomLocked(topicPriority, inUseByTopic, ahead));
    }

    /**
     * The room for a priority when topics hold {@code held} and {@code ahead} go first: what is free in the pool, and in the
     * part of it that each reservation leaves to lower priorities.
     */
    private int roomLocked(int topicPriority, Map<String, Integer> held, List<Waiter> ahead) {
        long room = roomBelow(Integer.MAX_VALUE, maxPermits, held, ahead);
        for (Reservation r : reservations) {
            if (topicPriority < r.minPriority) {
                room = Math.min(room, roomBelow(r.minPriority, maxPermits - r.permits, held, ahead));
            }
        }
        return (int) Math.max(0, room);
    }

    private long roomBelow(int minPriority, int permits, Map<String, Integer> held, List<Waiter> ahead) {
        boolean all = minPriority == Integer.MAX_VALUE;
        long used = held.entrySet().stream().filter(e -> all || priority(e.getKey()) < minPriority).mapToLong(Map.Entry::getValue).sum();
        long claimed = ahead.stream().filter(w -> all || w.priority < minPriority).mapToLong(Waiter::demand).sum();
        return permits - used - claimed;
    }

    /** Whose turn it is: the highest priority, then the topic with the fewest permits, then the one that has waited longest. */
    private Comparator<Waiter> orderLocked() {
        return Comparator.comparingInt(Waiter::priority).reversed()
            .thenComparingInt(w -> inUseByTopic.getOrDefault(w.topic, 0))
            .thenComparingLong(Waiter::seq);
    }

    private List<Waiter> waitersInOrderLocked() {
        return waiting.values().stream().sorted(orderLocked()).toList();
    }

    private void pruneExpiredLocked(Instant now) {
        if (waiting.isEmpty()) {
            return;
        }
        waiting.values().removeIf(w -> !w.expiresAt.isAfter(now));
    }

    /**
     * The waiting topics that can make progress with the permits that are free now, in order. They stay in {@link #waiting}
     * until their workers ask again (or their TTL passes), so that the worker that just let go of permits cannot take them
     * straight back.
     */
    private Set<String> topicsToWakeLocked() {
        Set<String> wake = new LinkedHashSet<>();
        if (waiting.isEmpty() || inUse >= maxPermits) {
            return wake;
        }
        Map<String, Integer> held = new HashMap<>(inUseByTopic);
        for (Waiter w : waitersInOrderLocked()) {
            int granted = Math.min(w.demand, roomLocked(w.priority, held, List.of()));
            if (granted >= 1) {
                held.merge(w.topic, granted, Integer::sum);
                wake.add(w.topic);
            }
        }
        return wake;
    }

    private void wake(Collection<String> topics) {
        ExtensionContext ctx = context;
        if (ctx != null) {
            for (String topic : topics) {
                ctx.wakeTopic(topic);
            }
        }
    }

    private record Reservation(int minPriority, int permits) {}

    /** Each worker of a topic waits for itself: one that gets its permits leaves the others waiting. */
    private record WaiterKey(String topic, Thread worker) {}

    private record Waiter(String topic, int priority, int demand, long seq, Instant expiresAt) {}

    /** Configures a {@link PrioritizingTaskLimiter}. */
    public static final class Builder extends ExtensionBuilder<Builder> {

        private final int maxPermits;
        private int defaultPriority;
        private Duration deferDelay = DEFAULT_DEFER_DELAY;
        private final Map<String, Integer> priorities = new HashMap<>();
        private final Map<Integer, Integer> reservations = new HashMap<>();

        private Builder(int maxPermits) {
            super("prioritizing-task-limiter");
            this.maxPermits = atLeastOne(maxPermits, "maxPermits");
        }

        @Override
        Builder self() {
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
            this.deferDelay = positive(deferDelay, "deferDelay");
            return this;
        }

        public PrioritizingTaskLimiter build() {
            return new PrioritizingTaskLimiter(this);
        }
    }
}
