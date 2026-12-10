package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.Predicate;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;

/**
 * Deterministic test helpers for one or more {@link Varde} engines sharing a Postgres database:
 *
 * <ul>
 *   <li>{@link #awaitIdle()} waits until no unheld topic has ready or active work in flight.</li>
 *   <li>{@link #drain(TopicRef)} loops {@code awaitIdle} and advances the simulated DB clock past
 *       delays and retry backoffs until nothing runnable remains on the topic.</li>
 *   <li>{@link #claimOnly(TopicRef)} and {@link #drainOnly(TopicRef)} hold back all other topics
 *       in memory so tests can verify one hop of a multi-topic pipeline in isolation.</li>
 *   <li>{@link #deliverTwice(TopicRef)} simulates a pre-commit crash (rolling back completion,
 *       {@code CommitHook}s, and staged pushes) to prove idempotency under at-least-once delivery.</li>
 *   <li>{@link #pushed(TopicRef)}, {@link #assertPushed(TopicRef, int)}, and
 *       {@link #assertNothingPushed(TopicRef)} assert on committed pushes (direct and staged).</li>
 * </ul>
 */
public final class VardeTester {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

    /** One committed push captured by {@link VardeTester}. */
    public record CapturedPush<T>(TopicRef<T> topic, TaskDraft<T> draft, PushResult result) {}

    private final List<VardeEngine> engines;
    private final @Nullable Consumer<Duration> clockAdvancer;
    private final List<CapturedPush<?>> captured = new CopyOnWriteArrayList<>();
    private final Set<String> deliverTwiceTopics = ConcurrentHashMap.newKeySet();
    private final Set<Long> alreadyLostTaskIds = ConcurrentHashMap.newKeySet();

    private VardeTester(List<VardeEngine> engines, @Nullable Consumer<Duration> clockAdvancer) {
        if (engines.isEmpty()) {
            throw new IllegalArgumentException("VardeTester requires at least one Varde engine");
        }
        this.engines = List.copyOf(engines);
        this.clockAdvancer = clockAdvancer;
        for (VardeEngine engine : this.engines) {
            engine.addPushCaptureListener(this::capture);
            engine.setLoseCommitPredicate(this::shouldLoseCommit);
        }
    }

    /** Creates a tester for one or more running {@link Varde} engines (without a clock advancer). */
    public static VardeTester of(Varde... engines) {
        return of(List.of(engines), null);
    }

    /** Creates a tester with a custom clock advancer (used by {@link VardeExtension#tester()}). */
    public static VardeTester of(List<? extends Varde> engines, @Nullable Consumer<Duration> clockAdvancer) {
        List<VardeEngine> concrete = new ArrayList<>(engines.size());
        for (Varde v : engines) {
            if (!(v instanceof VardeEngine engine)) {
                throw new IllegalArgumentException("Expected VardeEngine instance, got " + v.getClass().getName());
            }
            concrete.add(engine);
        }
        return new VardeTester(concrete, clockAdvancer);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void capture(TopicRef<?> topic, List<? extends TaskDraft<?>> drafts, List<PushResult> results) {
        for (int i = 0; i < drafts.size(); i++) {
            captured.add(new CapturedPush(topic, drafts.get(i), results.get(i)));
        }
    }

    private boolean shouldLoseCommit(String topic, List<Long> taskIds) {
        if (!deliverTwiceTopics.contains(topic)) {
            return false;
        }
        boolean anyFirstTime = false;
        for (Long id : taskIds) {
            anyFirstTime |= alreadyLostTaskIds.add(id);
        }
        return anyFirstTime;
    }

    /** Waits up to 30 s until no unheld topic with local workers has ready or active tasks. */
    public void awaitIdle() {
        awaitIdle(DEFAULT_TIMEOUT);
    }

    /** Waits until no unheld topic with local workers has ready or active tasks and all workers are quiet. */
    public void awaitIdle(Duration timeout) {
        awaitIdleInternal(null, timeout);
    }

    /**
     * Runs until nothing runnable remains on {@code topic}, advancing the simulated DB clock past
     * delays and retry backoffs when attached to {@link VardeExtension}. Dead letters and paused
     * topics stay as they are.
     */
    public VardeAdmin.TopicStats drain(TopicRef<?> topic) {
        return drain(topic, DEFAULT_TIMEOUT);
    }

    /** Like {@link #drain(TopicRef)} with a custom real-time timeout. */
    public VardeAdmin.TopicStats drain(TopicRef<?> topic, Duration timeout) {
        Objects.requireNonNull(topic, "topic");
        long deadline = System.nanoTime() + timeout.toNanos();
        VardeEngine primary = engines.getFirst();
        VardeAdmin admin = primary.admin();

        while (true) {
            long remainingNanos = Math.max(1L, deadline - System.nanoTime());
            awaitIdleInternal(topic.name(), Duration.ofNanos(remainingNanos));

            VardeAdmin.TopicStats stats = admin.stats(topic);
            if (isPaused(admin, topic.name())) {
                return stats;
            }
            if (stats.ready() == 0 && stats.active() == 0 && stats.scheduled() == 0) {
                return stats;
            }
            if (stats.ready() > 0 && stats.active() == 0) {
                Optional<Duration> gateDefer = earliestGateDeferDelay(topic.name());
                if (gateDefer.isPresent()) {
                    if (System.nanoTime() > deadline) {
                        throw new AssertionError("Timed out draining claim-gated tasks on " + topic.name() + ": " + stats);
                    }
                    Duration delta = gateDefer.get();
                    if (clockAdvancer != null) {
                        clockAdvancer.accept(delta.plusMillis(1));
                        runHousekeepingAll();
                        wakeAll();
                    } else {
                        long sleepMs = Math.min(Math.max(10L, delta.toMillis() + 5L),
                            Math.max(10L, (deadline - System.nanoTime()) / 1_000_000L));
                        sleepQuietly(sleepMs);
                        wakeAll();
                    }
                    continue;
                }
            }
            if (stats.ready() > 0 || stats.active() > 0) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out draining " + topic.name() + ": " + stats);
                }
                primary.wakeAllWorkers();
                sleepQuietly(10);
                continue;
            }

            Optional<VardeEngine.NextScheduledRun> nextOpt = primary.nextScheduledRun(topic.name());
            if (nextOpt.isEmpty()) {
                continue;
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out draining scheduled tasks on " + topic.name() + ": " + stats);
            }
            VardeEngine.NextScheduledRun next = nextOpt.get();
            Duration delta = Duration.between(next.dbNow(), next.nextRunAt());
            if (clockAdvancer != null) {
                clockAdvancer.accept(delta.isNegative() ? Duration.ofMillis(1) : delta.plusMillis(1));
                runHousekeepingAll();
                wakeAll();
            } else {
                long sleepMs = Math.min(Math.max(10L, delta.toMillis() + 5L),
                    Math.max(10L, (deadline - System.nanoTime()) / 1_000_000L));
                sleepQuietly(sleepMs);
                runHousekeepingAll();
                wakeAll();
            }
        }
    }

    /** Drains only {@code topic}, holding all other topics back in memory so downstream pushes remain queued. */
    public VardeAdmin.TopicStats drainOnly(TopicRef<?> topic) {
        return drainOnly(topic, DEFAULT_TIMEOUT);
    }

    /** Like {@link #drainOnly(TopicRef)} with a custom real-time timeout. */
    public VardeAdmin.TopicStats drainOnly(TopicRef<?> topic, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        try (Hold _ = claimOnly(topic, deadline, timeout)) {
            return drain(topic, Duration.ofNanos(Math.max(1L, deadline - System.nanoTime())));
        }
    }

    /**
     * Holds back every topic's workers except {@code topic} in memory until the returned
     * {@link Hold} is closed. Downstream tasks pushed by {@code topic} stay queued for assertions.
     */
    public Hold claimOnly(TopicRef<?> topic) {
        return claimOnly(Objects.requireNonNull(topic, "topic"),
            System.nanoTime() + DEFAULT_TIMEOUT.toNanos(), DEFAULT_TIMEOUT);
    }

    /** Handle releasing a {@link #claimOnly(TopicRef)} hold when closed. */
    public static final class Hold implements AutoCloseable {
        private final Runnable release;
        private boolean closed;

        private Hold(Runnable release) {
            this.release = release;
        }

        @Override
        public synchronized void close() {
            if (!closed) {
                closed = true;
                release.run();
            }
        }
    }

    private Hold claimOnly(TopicRef<?> topic, long deadline, Duration timeout) {
        String allowed = topic.name();
        Map<VardeEngine, @Nullable Predicate<String>> previous = new HashMap<>(engines.size() * 2);
        Hold hold = new Hold(() -> {
            for (VardeEngine engine : engines) {
                engine.setTopicHold(previous.get(engine));
            }
        });
        try {
            // First hold every topic until any in-flight work on other topics finishes, then release allowed
            for (VardeEngine engine : engines) {
                previous.put(engine, engine.setTopicHold(_ -> true));
            }
            while (anyInFlightOtherThan(allowed)) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out holding back topics other than " + allowed + " after " + timeout);
                }
                sleepQuietly(5);
            }
            for (VardeEngine engine : engines) {
                engine.setTopicHold(name -> !name.equals(allowed));
            }
            return hold;
        } catch (RuntimeException | Error e) {
            hold.close();
            throw e;
        }
    }

    /**
     * Simulates a pre-commit crash on every task's first completion on {@code topic}: the handler
     * runs, {@code CommitHook}s and staged pushes execute, then the completion transaction is rolled
     * back and the task is immediately redelivered uncounted so the second execution commits.
     */
    public void deliverTwice(TopicRef<?> topic) {
        deliverTwiceTopics.add(Objects.requireNonNull(topic, "topic").name());
    }

    /** Stops delivering {@code topic}'s tasks twice; see {@link #deliverTwice(TopicRef)}. */
    public void deliverOnce(TopicRef<?> topic) {
        deliverTwiceTopics.remove(Objects.requireNonNull(topic, "topic").name());
    }

    /** Every committed push captured so far across all topics, in commit order. */
    public List<CapturedPush<?>> captured() {
        return List.copyOf(captured);
    }

    /** Committed push drafts targeting {@code topic}, in commit order. */
    @SuppressWarnings("unchecked")
    public <T> List<TaskDraft<T>> pushed(TopicRef<T> topic) {
        Objects.requireNonNull(topic, "topic");
        List<TaskDraft<T>> out = new ArrayList<>();
        for (CapturedPush<?> c : captured) {
            if (c.topic().name().equals(topic.name())) {
                out.add((TaskDraft<T>) c.draft());
            }
        }
        return List.copyOf(out);
    }

    /** Committed payloads pushed to {@code topic}, in commit order. */
    public <T> List<@Nullable T> pushedPayloads(TopicRef<T> topic) {
        List<TaskDraft<T>> drafts = pushed(topic);
        List<@Nullable T> out = new ArrayList<>(drafts.size());
        for (TaskDraft<T> d : drafts) {
            out.add(d.payload());
        }
        return out;
    }

    /** Committed identifiers pushed to {@code topic}, in commit order. */
    public List<String> pushedIdentifiers(TopicRef<?> topic) {
        return pushed(topic).stream().map(TaskDraft::identifier).toList();
    }

    /** Asserts that exactly {@code expectedCount} committed pushes targeted {@code topic}. */
    public void assertPushed(TopicRef<?> topic, int expectedCount) {
        List<String> idents = pushedIdentifiers(topic);
        if (idents.size() != expectedCount) {
            throw new AssertionError("Expected " + expectedCount + " committed push(es) to '" + topic.name()
                + "', but got " + idents.size() + (idents.isEmpty() ? "" : " (identifiers: " + idents + ")"));
        }
    }

    /** Asserts that no committed push targeted {@code topic}. */
    public void assertNothingPushed(TopicRef<?> topic) {
        assertPushed(topic, 0);
    }

    /** Clears all captured push records. */
    public void clearCaptured() {
        captured.clear();
    }

    private void awaitIdleInternal(@Nullable String focusedTopic, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        VardeAdmin admin = engines.getFirst().admin();

        while (true) {
            long claimsBefore = totalClaims();
            runHousekeepingAll();
            wakeAll();

            while (anyInFlight() || hasRunnableWork(admin, focusedTopic)) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out waiting for Varde to become idle"
                        + (focusedTopic != null ? " on topic " + focusedTopic : "") + " after " + timeout);
                }
                wakeAll();
                sleepQuietly(10);
            }

            if (totalClaims() == claimsBefore) {
                return;
            }
        }
    }

    private boolean hasRunnableWork(VardeAdmin admin, @Nullable String focusedTopic) {
        if (focusedTopic != null) {
            if (isHeldEverywhere(focusedTopic) || isPaused(admin, focusedTopic)) {
                return false;
            }
            VardeAdmin.TopicStats stats = admin.stats(focusedTopic);
            if (stats.active() > 0) {
                return true;
            }
            return stats.ready() > 0 && !isDeferredEverywhere(focusedTopic);
        }
        for (VardeAdmin.TopicInfo info : admin.topics()) {
            if (info.paused() || !hasUnheldWorker(info.name())) {
                continue;
            }
            VardeAdmin.TopicStats stats = admin.stats(info.name());
            if (stats.active() > 0) {
                return true;
            }
            if (stats.ready() > 0 && !isDeferredEverywhere(info.name())) {
                return true;
            }
        }
        return false;
    }

    private boolean isDeferredEverywhere(String topicName) {
        boolean hasUnheld = false;
        for (VardeEngine engine : engines) {
            if (engine.processingTopicNames().contains(topicName) && !engine.isTopicHeld(topicName)) {
                hasUnheld = true;
                if (engine.claimGateDeferDelay(topicName).isEmpty()) {
                    return false;
                }
            }
        }
        return hasUnheld;
    }

    private Optional<Duration> earliestGateDeferDelay(String topicName) {
        Duration earliest = null;
        for (VardeEngine engine : engines) {
            if (engine.processingTopicNames().contains(topicName) && !engine.isTopicHeld(topicName)) {
                Optional<Duration> delay = engine.claimGateDeferDelay(topicName);
                if (delay.isEmpty()) {
                    return Optional.empty();
                }
                if (earliest == null || delay.get().compareTo(earliest) < 0) {
                    earliest = delay.get();
                }
            }
        }
        return Optional.ofNullable(earliest);
    }

    private boolean hasUnheldWorker(String topicName) {
        for (VardeEngine engine : engines) {
            if (engine.processingTopicNames().contains(topicName) && !engine.isTopicHeld(topicName)) {
                return true;
            }
        }
        return false;
    }

    private boolean isHeldEverywhere(String topicName) {
        for (VardeEngine engine : engines) {
            if (!engine.isTopicHeld(topicName)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isPaused(VardeAdmin admin, String topicName) {
        for (VardeAdmin.TopicInfo info : admin.topics()) {
            if (info.name().equals(topicName)) {
                return info.paused();
            }
        }
        return false;
    }

    private boolean anyInFlight() {
        for (VardeEngine engine : engines) {
            if (engine.hasInFlightWorkers()) {
                return true;
            }
        }
        return false;
    }

    private boolean anyInFlightOtherThan(String allowedTopic) {
        for (VardeEngine engine : engines) {
            if (engine.hasInFlightWorkersOtherThan(allowedTopic)) {
                return true;
            }
        }
        return false;
    }

    private long totalClaims() {
        long sum = 0;
        for (VardeEngine engine : engines) {
            sum += engine.totalClaimsCount();
        }
        return sum;
    }

    private void runHousekeepingAll() {
        for (VardeEngine engine : engines) {
            engine.runHousekeepingOnce();
        }
    }

    private void wakeAll() {
        for (VardeEngine engine : engines) {
            engine.wakeAllWorkers();
        }
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting in VardeTester", e);
        }
    }
}
