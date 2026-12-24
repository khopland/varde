package io.github.khopland.varde.resilience;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pauses a topic when many of its tasks become dead letters in a short time, which usually means that something they all
 * need is broken, so that the rest of its backlog waits instead of dying too.
 *
 * <pre>{@code
 * DeadLetterGuard guard = DeadLetterGuard.builder()
 *     .topics(PaymentHandler.class)
 *     .threshold(10)                   // 10 dead letters ...
 *     .window(Duration.ofMinutes(1))   // ... within a minute pause the topic
 *     .build();
 * Varde.builder(dataSource).extension(guard)...
 * }</pre>
 *
 * <p>It pauses with {@link io.github.khopland.varde.TopicAdmin#pause(String, String)}, so the pause holds on every node,
 * shows its reason with the topic in {@code /varde/admin} and the dashboard, is logged, and is in
 * {@link io.github.khopland.varde.VardeAdmin#history()} as done by {@link Builder#name the guard's name}. An operator
 * resumes the topic when the cause is fixed, and revives the dead letters. Tasks that are running when it pauses still
 * finish.
 *
 * <p>Each node counts the dead letters of the tasks that it ran, in memory, and only on topics that it processes: with
 * several nodes, a node pauses the topic once it alone has seen {@link Builder#threshold} of them. The count starts over
 * after each pause.
 */
public final class DeadLetterGuard implements TopicExtension {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterGuard.class);
    private static final int MAX_ERROR = 200;

    /** Called after the guard has paused a topic. */
    @FunctionalInterface
    public interface TripListener {
        void onTrip(String topic, int deadLetters, Duration window, String reason);
    }

    private final String name;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final int threshold;
    private final Duration window;
    private final Predicate<Throwable> countWhen;
    private final @Nullable TripListener listener;
    private final Map<String, Window> windows = new ConcurrentHashMap<>();
    private volatile Set<String> guarded = Set.of();
    private volatile @Nullable ExtensionContext context;
    private volatile InstantSource clock = InstantSource.system();

    private DeadLetterGuard(Builder builder) {
        this.name = builder.name;
        this.appliesTo = builder.appliesTo;
        this.threshold = builder.threshold;
        this.window = builder.window;
        this.countWhen = builder.countWhen;
        this.listener = builder.listener;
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
        this.clock = context.clock();
        this.guarded = context.workerTopics().entrySet().stream()
            .filter(e -> appliesTo.test(e.getKey(), e.getValue())).map(Map.Entry::getKey).collect(Collectors.toUnmodifiableSet());
        this.context = context;
    }

    @Override
    public void onClose() {
        this.context = null;
    }

    @Override
    public VardeObserver observer() {
        return new VardeObserver() {
            @Override
            public void onEvent(TaskEvent event) {
                if (event instanceof TaskEvent.DeadLettered dead) {
                    deadLettered(dead);
                }
            }
        };
    }

    /** How many dead letters within the window {@code topic} has now, by this node's count. */
    public int count(String topic) {
        Window counted = windows.get(Objects.requireNonNull(topic, "topic"));
        return counted == null ? 0 : counted.count(clock.instant());
    }

    /** How many dead letters within the window {@code topic} has now, by this node's count. */
    public int count(Class<? extends TopicSpec<?>> topic) {
        return count(SpecResolver.topicName(Objects.requireNonNull(topic, "topic")));
    }

    @Override
    public Map<String, String> diagnostics() {
        Instant now = clock.instant();
        Map<String, String> out = new LinkedHashMap<>();
        windows.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(e ->
            out.put(e.getKey(), e.getValue().count(now) + "/" + threshold + " dead letters within " + window));
        return out;
    }

    private void deadLettered(TaskEvent.DeadLettered event) {
        String topic = event.run().topic();
        ExtensionContext started = context;
        if (started == null || !guarded.contains(topic) || !countWhen.test(event.error())) {
            return;
        }
        Instant now = clock.instant();
        Window counted = windows.computeIfAbsent(topic, _ -> new Window());
        if (!counted.add(now)) {
            return;
        }
        String reason = "Dead-letter guard '" + name + "': " + threshold + " dead letters within " + window + ", the last: "
            + shorten(event.error().toString());
        try {
            if (started.admin().by(name).topic(topic).pause(reason, name)) {
                log.warn("Paused topic '{}': {}", topic, reason);
                if (listener != null) {
                    listener.onTrip(topic, threshold, window, reason);
                }
            }
        } catch (RuntimeException e) { // an observer must not fail what it observes; the next dead letter tries again
            counted.retry(now);
            log.warn("Dead-letter guard '{}' could not pause topic '{}': {}", name, topic, e.toString());
        }
    }

    private static String shorten(String text) {
        return text.length() <= MAX_ERROR ? text : text.substring(0, MAX_ERROR) + "…";
    }

    /** The times of a topic's recent dead letters. */
    private final class Window {
        private final ArrayDeque<Instant> times = new ArrayDeque<>();

        /** Returns true when this dead letter reaches the threshold; the count then starts over. */
        synchronized boolean add(Instant now) {
            drop(now);
            times.addLast(now);
            if (times.size() < threshold) {
                return false;
            }
            times.clear();
            return true;
        }

        /** A pause that failed: the next dead letter tries again. */
        synchronized void retry(Instant now) {
            while (times.size() < threshold - 1) {
                times.addLast(now);
            }
        }

        synchronized int count(Instant now) {
            drop(now);
            return times.size();
        }

        private void drop(Instant now) {
            Instant from = now.minus(window);
            while (!times.isEmpty() && !times.peekFirst().isAfter(from)) {
                times.removeFirst();
            }
        }
    }

    public static final class Builder {
        private String name = "dead-letter-guard";
        private BiPredicate<String, TopicOptions> appliesTo = (topic, options) -> true;
        private int threshold = 10;
        private Duration window = Duration.ofMinutes(1);
        private Predicate<Throwable> countWhen = _ -> true;
        private @Nullable TripListener listener;

        private Builder() {}

        /** Name in logs, diagnostics, the pause and {@code VardeAdmin.history()} (default {@code dead-letter-guard}). */
        public Builder name(String name) {
            Objects.requireNonNull(name, "name");
            if (name.isBlank()) {
                throw new IllegalArgumentException("name must not be blank");
            }
            this.name = name;
            return this;
        }

        /** Only these topics are guarded (default: every topic this node processes). */
        @SafeVarargs
        public final Builder topics(Class<? extends TopicSpec<?>>... topics) {
            Objects.requireNonNull(topics, "topics");
            String[] names = new String[topics.length];
            for (int i = 0; i < topics.length; i++) {
                names[i] = SpecResolver.topicName(Objects.requireNonNull(topics[i], "topic"));
            }
            return topicNames(names);
        }

        /** Only these topic names are guarded (default: every topic this node processes). */
        public Builder topicNames(String... topicNames) {
            return appliesTo(TopicSelection.ofNames(topicNames));
        }

        /** Only topics matching this predicate are guarded. */
        public Builder appliesTo(BiPredicate<String, TopicOptions> appliesTo) {
            this.appliesTo = Objects.requireNonNull(appliesTo, "appliesTo");
            return this;
        }

        /** How many dead letters within {@link #window} pause the topic (default 10). */
        public Builder threshold(int threshold) {
            if (threshold < 1) {
                throw new IllegalArgumentException("threshold must be >= 1");
            }
            this.threshold = threshold;
            return this;
        }

        /** The sliding window that the dead letters are counted in (default 1 minute). */
        public Builder window(Duration window) {
            Objects.requireNonNull(window, "window");
            if (window.isNegative() || window.isZero()) {
                throw new IllegalArgumentException("window must be > 0");
            }
            this.window = window;
            return this;
        }

        /** Which dead letters count, by the error that made them (default: all). */
        public Builder countWhen(Predicate<Throwable> countWhen) {
            this.countWhen = Objects.requireNonNull(countWhen, "countWhen");
            return this;
        }

        /** Called after the guard has paused a topic. */
        public Builder onTrip(TripListener listener) {
            this.listener = Objects.requireNonNull(listener, "listener");
            return this;
        }

        public DeadLetterGuard build() {
            return new DeadLetterGuard(this);
        }
    }
}
