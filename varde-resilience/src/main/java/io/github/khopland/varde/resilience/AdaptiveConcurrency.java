package io.github.khopland.varde.resilience;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BiPredicate;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskTimeoutException;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.extension.BatchInterceptor;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs fewer tasks of a topic at once while the system its handler calls is overloaded, and more again as it copes.
 *
 * <pre>{@code
 * AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
 *     .topics(PaymentHandler.class)
 *     .overloadWhen(e -> e instanceof TooManyRequestsException || e instanceof HttpTimeoutException)
 *     .targetLatency(Duration.ofSeconds(2)) // optional: slow answers mean overload too
 *     .build();
 * Varde.builder(dataSource).extension(adaptive)...
 * }</pre>
 *
 * <p>Nothing is limited until the first sign of overload. Then, for each topic it applies to:
 * <ul>
 *   <li>A failure that matches {@link Builder#overloadWhen} halves how many tasks run at once.</li>
 *   <li>When more than half of the latest tasks took longer than {@link Builder#targetLatency}, a fifth fewer run.</li>
 *   <li>When as many tasks as may run have succeeded in time, and the limit was what held others back, one more may run.</li>
 * </ul>
 *
 * <p>Tasks that started before the limit was cut don't count, so an overload that hits many tasks at once cuts it once. Other
 * failures say nothing about the load, and neither do tasks that were filtered, postponed, suspended or asked to stop. The
 * tasks that are held back stay queued.
 *
 * <p>The topic's own {@link TopicOptions#concurrency()} still is the most that ever runs. For a batch handler the limit counts
 * tasks, so batches get smaller. It is held in memory, and each node finds its own: with more nodes, each ends up with less.
 *
 * <p>Unlike {@link CircuitBreaker}, which stops the topic while a system is down, this keeps going at the pace that the system
 * can take. They work well together.
 */
public final class AdaptiveConcurrency implements TopicExtension {

    /** Called after the limit of a topic has changed. */
    @FunctionalInterface
    public interface LimitListener {
        void onLimitChange(String name, String topic, int limit);
    }

    private static final Logger log = LoggerFactory.getLogger(AdaptiveConcurrency.class);

    /** What is left after an overload, and after tasks that took too long, of which one cannot be as sure. */
    private static final double AFTER_OVERLOAD = 0.5;
    private static final double AFTER_SLOW_TASKS = 0.8;

    /** So many tasks at least are looked at before they are said to take too long. */
    private static final int LEAST_TIMED = 10;

    /** Workers are woken when there is room. This is for the case that a wake-up gets lost. */
    private static final Duration UNTIL_ROOM = Duration.ofSeconds(1);

    private static final long LOG_NANOS = TimeUnit.MINUTES.toNanos(1);

    private final String name;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final Predicate<Throwable> overloadWhen;
    private final long targetNanos;
    private final int min;
    private final LongSupplier nanoTime;
    private final Map<String, Limit> limits = new ConcurrentHashMap<>();
    private final CopyOnWriteArrayList<LimitListener> listeners = new CopyOnWriteArrayList<>();
    private final LongAdder cuts = new LongAdder();
    private volatile @Nullable ExtensionContext context;

    private AdaptiveConcurrency(Builder builder, LongSupplier nanoTime) {
        this.name = builder.nameOrDefault();
        this.appliesTo = builder.appliesTo;
        this.overloadWhen = builder.overloadWhen != null ? builder.overloadWhen : _ -> false;
        this.targetNanos = builder.targetLatency != null ? nanos(builder.targetLatency) : Long.MAX_VALUE;
        this.min = builder.min;
        this.nanoTime = nanoTime;
    }

    private static long nanos(Duration duration) {
        return TimeUnit.NANOSECONDS.convert(duration); // no overflow for a very long one
    }

    public static Builder builder() {
        return new Builder();
    }

    /** How many tasks of {@code topic} may run at once on this node, or empty as long as there was no overload. */
    public OptionalInt limit(String topic) {
        Limit limit = limits.get(Objects.requireNonNull(topic, "topic"));
        return limit == null ? OptionalInt.empty() : limit.current();
    }

    /** How many tasks of {@code topic} may run at once on this node, or empty as long as there was no overload. */
    public OptionalInt limit(Class<? extends TopicSpec<?>> topic) {
        return limit(SpecResolver.topicName(Objects.requireNonNull(topic, "topic")));
    }

    /** How many times a limit was cut on this node. */
    public long cutCount() {
        return cuts.sum();
    }

    /** Registers a listener that is called whenever the limit of a topic changes. */
    public void addLimitListener(LimitListener listener) {
        listeners.add(Objects.requireNonNull(listener, "listener"));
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
    public void onClose() {
        this.context = null;
        limits.clear();
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        Limit limit = of(topic);
        return new ClaimGate() {
            @Override
            public ClaimPermit beforeClaim(int maxTasks) {
                return limit.beforeClaim(maxTasks);
            }

            @Override
            public void afterClaim(int allowed, int claimed) {
                limit.afterClaim(allowed, claimed);
            }

            @Override
            public void onBatchFinished(int claimed) {
                limit.done(claimed);
            }
        };
    }

    @Override
    public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
        Limit limit = of(topic);
        return (task, next) -> {
            int period = limit.period();
            long start = nanoTime.getAsLong();
            try {
                Decision decision = next.proceed();
                limit.finished(period, 1, outcome(decision, List.of(task), options), start);
                return decision;
            } catch (Throwable t) {
                limit.finished(period, 1, outcome(t, List.of(task), options), start);
                throw t;
            }
        };
    }

    @Override
    public BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
        Limit limit = of(topic);
        return (batch, next) -> {
            int period = limit.period();
            long start = nanoTime.getAsLong();
            try {
                Map<Long, Decision> decisions = Objects.requireNonNull(next.proceed(), "BatchHandler returned null");
                List<Outcome> outcomes = batch.stream().map(task -> outcome(decisions.get(task.id()), batch, options)).toList();
                Outcome overload = outcomes.stream().filter(outcome -> outcome.overload() != null).findFirst().orElse(null);
                if (overload != null) {
                    limit.finished(period, batch.size(), overload, start);
                } else {
                    int succeeded = (int) outcomes.stream().filter(Outcome::success).count();
                    limit.finished(period, succeeded, succeeded > 0 ? Outcome.SUCCESS : Outcome.NEUTRAL, start);
                }
                return decisions;
            } catch (Throwable t) {
                limit.finished(period, batch.size(), outcome(t, batch, options), start);
                throw t;
            }
        };
    }

    private Outcome outcome(@Nullable Decision decision, List<? extends Task<?>> batch, TopicOptions options) {
        return switch (decision) {
            case null -> Outcome.SUCCESS; // a batch handler may leave out what succeeded
            case Decision.Success _ -> Outcome.SUCCESS;
            case Decision.Retry r -> outcome(r.cause(), batch, options);
            case Decision.DeadLetter d -> outcome(d.cause(), batch, options);
            case Decision.Filtered _, Decision.Later _, Decision.Cancelled _, Decision.Suspend _ -> Outcome.NEUTRAL;
        };
    }

    private Outcome outcome(Throwable failure, List<? extends Task<?>> batch, TopicOptions options) {
        Throwable cause = HandlerFailure.cause(failure, batch, options);
        return cause != null && overloadWhen.test(cause) ? new Outcome(false, cause) : Outcome.NEUTRAL;
    }

    /** What a task tells about the load: that it is too much, that it is fine, or nothing. */
    private record Outcome(boolean success, @Nullable Throwable overload) {
        static final Outcome SUCCESS = new Outcome(true, null);
        static final Outcome NEUTRAL = new Outcome(false, null);
    }

    @Override
    public Map<String, String> diagnostics() {
        Map<String, String> out = new TreeMap<>();
        limits.forEach((topic, limit) -> out.put(topic, limit.describe()));
        return Collections.unmodifiableMap(out);
    }

    private Limit of(String topic) {
        return limits.computeIfAbsent(topic, Limit::new);
    }

    /** One topic's limit. All of its state is guarded by its monitor, which is never held while others are called. */
    private final class Limit {

        private static final int NONE = Integer.MAX_VALUE;

        private final String topic;
        private int limit = NONE;
        /** Tasks that a claim under way may still bring, and tasks that were claimed and are not committed yet. */
        private int claiming;
        private int running;
        /** A worker waits for room. */
        private boolean waiting;
        /** Counts the cuts, so that a task can tell whether it started before the last one. */
        private int period;
        /** Since the limit last changed: tasks that succeeded in time while it was reached. */
        private int good;
        private int timed;
        private int slow;
        private boolean logged;
        private long loggedAt;

        Limit(String topic) {
            this.topic = topic;
        }

        synchronized OptionalInt current() {
            return limit == NONE ? OptionalInt.empty() : OptionalInt.of(limit);
        }

        synchronized int period() {
            return period;
        }

        synchronized ClaimGate.ClaimPermit beforeClaim(int maxTasks) {
            int granted = Math.min(maxTasks, limit - claiming - running);
            if (granted < 1) {
                waiting = true;
                return ClaimGate.ClaimPermit.defer(UNTIL_ROOM);
            }
            claiming += granted;
            return ClaimGate.ClaimPermit.allow(granted);
        }

        void afterClaim(int allowed, int claimed) {
            synchronized (this) {
                claiming -= allowed;
                running += claimed;
            }
            // A claim that got nothing leaves nothing to others. If it woke them, they would keep waking each other on an empty topic
            if (claimed > 0) {
                wakeIfRoom();
            }
        }

        void done(int tasks) {
            synchronized (this) {
                running -= tasks;
            }
            wakeIfRoom();
        }

        private void wakeIfRoom() {
            synchronized (this) {
                if (!waiting || claiming + running >= limit) {
                    return;
                }
                waiting = false;
            }
            ExtensionContext ctx = context;
            if (ctx != null) {
                ctx.wakeTopic(topic);
            }
        }

        void finished(int startedIn, int tasks, Outcome outcome, long start) {
            Throwable overload = outcome.overload();
            if (overload == null && !outcome.success()) {
                return;
            }
            boolean late = nanoTime.getAsLong() - start > targetNanos;
            int before;
            int after;
            int ran;
            boolean log;
            synchronized (this) {
                if (startedIn != period) {
                    return;
                }
                before = limit;
                ran = running;
                if (overload != null) {
                    cut(AFTER_OVERLOAD);
                } else {
                    succeeded(tasks, late);
                }
                after = limit;
                log = after < before && (!logged || nanoTime.getAsLong() - loggedAt >= LOG_NANOS);
                if (log) {
                    logged = true;
                    loggedAt = nanoTime.getAsLong();
                }
            }
            if (after < before) {
                cuts.increment();
            }
            if (log) {
                AdaptiveConcurrency.log.info("Topic {} runs {} at most at once on this node from now on. {} ran when {}", topic, after,
                    ran, overload != null ? "what it calls was overloaded: " + overload : "most took longer than " + Duration.ofNanos(targetNanos));
            }
            if (after != before) {
                listeners.forEach(listener -> tell(listener, after));
                wakeIfRoom();
            }
        }

        /** Caller holds the monitor. */
        private void succeeded(int tasks, boolean late) {
            timed += tasks;
            slow += late ? tasks : 0;
            if (!late && running >= limit) { // more than the limit would not have run without it either
                good += tasks;
            }
            if (timed >= Math.max(LEAST_TIMED, limit == NONE ? running : limit)) {
                if (slow * 2L > timed && Math.min(running, limit) > min) {
                    cut(AFTER_SLOW_TASKS);
                    return;
                }
                timed = 0;
                slow = 0;
            }
            if (good >= limit) {
                limit++;
                good = 0;
            }
        }

        /** Caller holds the monitor. */
        private void cut(double keep) {
            limit = Math.max(min, (int) (Math.min(running, limit) * keep));
            period++;
            good = 0;
            timed = 0;
            slow = 0;
        }

        private void tell(LimitListener listener, int now) {
            try {
                listener.onLimitChange(name, topic, now);
            } catch (RuntimeException e) {
                log.warn("AdaptiveConcurrency '{}' listener failed for topic '{}': {}", name, topic, e.toString());
            }
        }

        synchronized String describe() {
            return limit == NONE ? "not limited, " + running + " running" : "at most " + limit + " at once, " + running + " running";
        }
    }

    public static final class Builder extends ExtensionBuilder<Builder> {
        private @Nullable Predicate<Throwable> overloadWhen;
        private @Nullable Duration targetLatency;
        private int min = 1;

        private Builder() {
            super("adaptive-concurrency");
        }

        @Override
        Builder self() {
            return this;
        }

        /**
         * Which failures mean that the system is overloaded: "too many requests", "service unavailable", and timeouts. A handler
         * that was interrupted because it ran for too long fails with a {@link TaskTimeoutException}. Leave out failures that are
         * the task's own fault, or a bug slows down the topic.
         */
        public Builder overloadWhen(Predicate<Throwable> overloadWhen) {
            this.overloadWhen = Objects.requireNonNull(overloadWhen, "overloadWhen");
            return this;
        }

        /**
         * How long a handler may take, for a batch handler a whole batch, before it counts as a sign of overload. Choose what is
         * clearly slow: if tasks take longer also when few run, the topic ends up at {@link #min}.
         */
        public Builder targetLatency(Duration targetLatency) {
            this.targetLatency = positive(targetLatency, "targetLatency");
            return this;
        }

        /** The least that a limit goes down to (default 1). */
        public Builder min(int min) {
            this.min = atLeastOne(min, "min");
            return this;
        }

        /** @throws IllegalStateException if neither {@link #overloadWhen} nor {@link #targetLatency} says what overload is */
        public AdaptiveConcurrency build() {
            return build(System::nanoTime);
        }

        AdaptiveConcurrency build(LongSupplier nanoTime) {
            if (overloadWhen == null && targetLatency == null) {
                throw new IllegalStateException("Say how to notice an overload, with overloadWhen(...), targetLatency(...) or both");
            }
            return new AdaptiveConcurrency(this, nanoTime);
        }
    }
}
