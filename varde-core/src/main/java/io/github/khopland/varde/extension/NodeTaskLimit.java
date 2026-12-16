package io.github.khopland.varde.extension;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;

import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

import org.jspecify.annotations.Nullable;

/**
 * Caps how many tasks this node runs at once across topics, and hands free capacity to higher-priority topics first.
 *
 * <p>{@link TopicOptions.Builder#concurrency(int)} limits each topic on its own. With many topics, those limits add
 * up to more work than a node (or the systems it calls) can take. This extension puts one shared cap over every topic
 * it applies to:
 *
 * <pre>{@code
 * NodeTaskLimit limit = NodeTaskLimit.builder(32)
 *     .priority(PAYMENTS, 10)
 *     .priority(REPORTS, -10)       // topics default to priority 0
 *     .build();
 * Varde.builder(dataSource).extension(limit)...
 * }</pre>
 *
 * <p>Its {@link ClaimGate} takes permits before a worker claims, narrows the claim to the permits it got, and gives
 * back the ones the claim did not use. A permit is held until the handler for its task returns (for a batch handler,
 * until the whole batch returns). Leftovers, such as tasks whose payload failed to decode, are released the next time
 * the same worker asks for work. Each topic's own {@code concurrency} and {@code batchSize} still apply.
 *
 * <p>Priority: when a worker is turned away because the cap is reached, its topic is marked as waiting. While a topic
 * is waiting, workers of lower-priority topics are turned away even if permits are free, so the waiting topic gets
 * them. Topics with the same priority do not hold each other back. A topic stops waiting when one of its workers
 * gets permits, or after {@link Builder#waitingTimeout(Duration)} without asking again (for example because it was
 * paused). When a task finishes, the waiting topics are woken right away, highest priority first. Otherwise a
 * turned-away worker tries again after {@link Builder#retryInterval(Duration)}.
 *
 * <p>When a batch completes, its worker asks the gate again before claiming the next batch in the same round trip,
 * so complete-and-claim stays on for the topics it applies to. An empty claim (an idle poll) holds its permits for the
 * length of the claim query.
 *
 * <p>The limit is per node, held in memory. It is not a cluster-wide limit.
 */
public final class NodeTaskLimit implements TopicExtension {

    /**
     * The worker's permits not yet released; inherited by the handler threads the worker starts. Per instance, so
     * two limits on the same worker keep separate books.
     */
    @SuppressWarnings("ThreadLocalUsage")
    private final InheritableThreadLocal<@Nullable Ledger> ledgers = new InheritableThreadLocal<>();

    private final String name;
    private final int maxTasks;
    private final Map<String, Integer> priorities;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final Duration retryInterval;
    private final long waitingTimeoutNanos;

    private final Object lock = new Object();
    private int inUse;
    /** Topics turned away for lack of permits, with the time ({@link System#nanoTime()}) they last asked. */
    private final Map<String, Long> waiting = new HashMap<>();
    private final Map<String, Integer> topicPriority = new HashMap<>();
    private volatile @Nullable ExtensionContext context;

    private NodeTaskLimit(Builder builder) {
        this.name = builder.name;
        this.maxTasks = builder.maxTasks;
        this.priorities = Map.copyOf(builder.priorities);
        this.appliesTo = builder.appliesTo;
        this.retryInterval = builder.retryInterval;
        this.waitingTimeoutNanos = builder.waitingTimeout.toNanos();
    }

    /** Starts a limit of {@code maxTasks} tasks running at once on this node. */
    public static Builder builder(int maxTasks) {
        return new Builder(maxTasks);
    }

    /** The configured cap. */
    public int maxTasks() {
        return maxTasks;
    }

    /** Permits held right now: tasks claimed and not yet finished on this node. */
    public int inUse() {
        synchronized (lock) {
            return inUse;
        }
    }

    /** The priority a topic gets (0 unless configured). */
    public int priority(String topic) {
        return priorities.getOrDefault(topic, 0);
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
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        synchronized (lock) {
            topicPriority.put(topic, priority(topic));
        }
        return new Gate(topic, priority(topic));
    }

    @Override
    public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
        return (task, next) -> {
            try {
                return next.proceed();
            } finally {
                releaseFromLedger(1);
            }
        };
    }

    @Override
    public BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
        return (batch, next) -> {
            try {
                return next.proceed();
            } finally {
                releaseFromLedger(batch.size());
            }
        };
    }

    @Override
    public Map<String, String> diagnostics() {
        Map<String, String> out = new LinkedHashMap<>();
        synchronized (lock) {
            out.put("inUse", inUse + "/" + maxTasks);
            if (!waiting.isEmpty()) {
                out.put("waiting", String.join(",", waiting.keySet().stream().sorted().toList()));
            }
        }
        return out;
    }

    @Override
    public void onTopicUnmounted(TopicRuntime topic) {
        synchronized (lock) {
            waiting.remove(topic.name());
            topicPriority.remove(topic.name());
        }
    }

    @Override
    public void onClose() {
        context = null;
    }

    private void releaseFromLedger(int count) {
        Ledger ledger = ledgers.get();
        if (ledger != null) {
            release(ledger.take(count), true);
        }
    }

    /**
     * Returns permits. Only permits of finished tasks wake waiting topics: waking on refunds from empty claims would
     * let idle workers on different topics keep waking each other into new claims.
     */
    private void release(int permits, boolean wakeWaiting) {
        if (permits <= 0) {
            return;
        }
        List<String> wake;
        synchronized (lock) {
            inUse = Math.max(0, inUse - permits);
            wake = !wakeWaiting || waiting.isEmpty() ? List.of() : waitingByPriority();
        }
        ExtensionContext ctx = context;
        if (ctx != null) {
            for (String topic : wake) {
                ctx.wakeTopic(topic);
            }
        }
    }

    /** Caller holds {@link #lock}. */
    private List<String> waitingByPriority() {
        List<String> topics = new ArrayList<>(waiting.keySet());
        topics.sort((a, b) -> Integer.compare(
            topicPriority.getOrDefault(b, 0), topicPriority.getOrDefault(a, 0)));
        return topics;
    }

    /** Caller holds {@link #lock}. True if a topic with higher priority than {@code priority} is waiting. */
    private boolean higherPriorityWaiting(int priority, long now) {
        Iterator<Map.Entry<String, Long>> it = waiting.entrySet().iterator();
        boolean found = false;
        while (it.hasNext()) {
            Map.Entry<String, Long> e = it.next();
            if (now - e.getValue() > waitingTimeoutNanos) {
                it.remove();
            } else if (topicPriority.getOrDefault(e.getKey(), 0) > priority) {
                found = true;
            }
        }
        return found;
    }

    private final class Gate implements ClaimGate {

        private final String topic;
        private final int priority;

        Gate(String topic, int priority) {
            this.topic = topic;
            this.priority = priority;
        }

        @Override
        public ClaimPermit beforeClaim(int wanted) {
            // Whatever this worker still holds from its last claim is done by now
            Ledger ledger = ledgers.get();
            if (ledger == null) {
                ledger = new Ledger();
                ledgers.set(ledger);
            }
            release(ledger.take(Integer.MAX_VALUE), false);

            synchronized (lock) {
                long now = System.nanoTime();
                int free = maxTasks - inUse;
                if (free > 0 && !higherPriorityWaiting(priority, now)) {
                    int granted = Math.min(wanted, free);
                    inUse += granted;
                    waiting.remove(topic);
                    return ClaimPermit.allow(granted);
                }
                waiting.put(topic, now);
            }
            return ClaimPermit.defer(retryInterval);
        }

        @Override
        public void afterClaim(int allowed, int claimed) {
            Ledger ledger = ledgers.get();
            if (ledger != null) {
                ledger.add(claimed);
            }
            release(allowed - claimed, false);
        }

        @Override
        public void onBatchFinished(int claimed) {
            // Release any permits still held by this worker (e.g. tasks whose payload failed to decode)
            Ledger ledger = ledgers.get();
            if (ledger != null) {
                release(ledger.take(Integer.MAX_VALUE), true);
            }
        }
    }

    /** Permits a worker holds for tasks it claimed and has not yet seen finish. */
    private static final class Ledger {

        private final AtomicInteger held = new AtomicInteger();

        void add(int n) {
            held.addAndGet(n);
        }

        /** Takes up to {@code n} permits from this ledger and returns how many it took. */
        int take(int n) {
            while (true) {
                int current = held.get();
                int taken = Math.min(current, n);
                if (taken <= 0) {
                    return 0;
                }
                if (held.compareAndSet(current, current - taken)) {
                    return taken;
                }
            }
        }
    }

    public static final class Builder {

        private final int maxTasks;
        private final Map<String, Integer> priorities = new HashMap<>();
        private String name = "node-task-limit";
        private BiPredicate<String, TopicOptions> appliesTo = (_, _) -> true;
        private Duration retryInterval = Duration.ofMillis(100);
        private Duration waitingTimeout = Duration.ofSeconds(2);

        private Builder(int maxTasks) {
            if (maxTasks < 1) {
                throw new IllegalArgumentException("maxTasks must be >= 1");
            }
            this.maxTasks = maxTasks;
        }

        /** Higher runs first when the cap is reached. Topics not listed get 0; negative values are allowed. */
        public Builder priority(TopicRef<?> topic, int priority) {
            return priority(Objects.requireNonNull(topic, "topic").name(), priority);
        }

        public Builder priority(String topic, int priority) {
            priorities.put(Objects.requireNonNull(topic, "topic"), priority);
            return this;
        }

        /** Limits the cap to the topics this matches. By default every worker topic on the node shares it. */
        public Builder appliesTo(BiPredicate<String, TopicOptions> appliesTo) {
            this.appliesTo = Objects.requireNonNull(appliesTo, "appliesTo");
            return this;
        }

        /**
         * How long a turned-away worker waits before asking again if no task finishes sooner. Asking again touches no
         * database. Default 100ms.
         */
        public Builder retryInterval(Duration retryInterval) {
            Objects.requireNonNull(retryInterval, "retryInterval");
            if (retryInterval.isNegative() || retryInterval.isZero()) {
                throw new IllegalArgumentException("retryInterval must be > 0");
            }
            this.retryInterval = retryInterval;
            return this;
        }

        /**
         * How long a waiting topic keeps lower-priority topics back without asking again. Default 2s. Must be longer
         * than {@link #retryInterval(Duration)}, so a waiting topic is not forgotten between its own retries.
         */
        public Builder waitingTimeout(Duration waitingTimeout) {
            Objects.requireNonNull(waitingTimeout, "waitingTimeout");
            if (waitingTimeout.isNegative() || waitingTimeout.isZero()) {
                throw new IllegalArgumentException("waitingTimeout must be > 0");
            }
            this.waitingTimeout = waitingTimeout;
            return this;
        }

        /** Name shown in health diagnostics. Default {@code node-task-limit}. */
        public Builder name(String name) {
            this.name = Objects.requireNonNull(name, "name");
            return this;
        }

        public NodeTaskLimit build() {
            if (waitingTimeout.compareTo(retryInterval) <= 0) {
                throw new IllegalArgumentException("waitingTimeout must be longer than retryInterval");
            }
            return new NodeTaskLimit(this);
        }
    }
}
