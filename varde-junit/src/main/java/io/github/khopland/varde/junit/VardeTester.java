package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Predicate;

import io.github.khopland.varde.KeyTopic;
import io.github.khopland.varde.KeyTopicFamily;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicFamily;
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
 *   <li>{@link #step(TopicRef)} runs exactly one claimed batch; {@link #failNext} fails the next
 *       executions without touching the handler.</li>
 *   <li>{@link #assertSucceeded}, {@link #assertDeadLettered}, {@link #assertFiltered},
 *       {@link #assertNoDeadLetters()} and {@link #lineage(long)} assert on where tasks ended up.</li>
 *   <li>{@link #advanceClock(Duration)} moves the simulated DB clock when one is attached;
 *       {@link #onClockMove} keeps add-ons such as recurring schedules in step.</li>
 *   <li>{@link #reset()} quiesces workers and wipes queued, dead-lettered and completed tasks, captured
 *       pushes, {@code deliverTwice} state and the clock offset, so one engine can serve many tests.</li>
 *   <li>{@link #setManualProcessing(boolean)} holds every topic so work only runs inside {@code drain} /
 *       {@code drainOnly} / {@code claimOnly}, which makes intermediate-state assertions race-free.</li>
 * </ul>
 */
public final class VardeTester {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

    /** One committed push captured by {@link VardeTester}. */
    public record CapturedPush<T>(TopicRef<T> topic, TaskDraft<T> draft, PushResult result) {}

    private final List<VardeEngine> engines;
    private final @Nullable Consumer<Duration> clockAdvancer;
    private final @Nullable Runnable clockResetter;
    private final List<Runnable> resetHooks = new CopyOnWriteArrayList<>();
    private volatile boolean manualProcessing;
    private final List<CapturedPush<?>> captured = new CopyOnWriteArrayList<>();
    private final Set<String> deliverTwiceTopics = ConcurrentHashMap.newKeySet();
    private final Set<Long> alreadyLostTaskIds = ConcurrentHashMap.newKeySet();
    private final Map<String, Queue<Throwable>> injectedFailures = new ConcurrentHashMap<>();
    private final List<Runnable> clockListeners = new CopyOnWriteArrayList<>();

    private VardeTester(
        List<VardeEngine> engines,
        @Nullable Consumer<Duration> clockAdvancer,
        @Nullable Runnable clockResetter
    ) {
        if (engines.isEmpty()) {
            throw new IllegalArgumentException("VardeTester requires at least one Varde engine");
        }
        this.engines = List.copyOf(engines);
        this.clockAdvancer = clockAdvancer;
        this.clockResetter = clockResetter;
        for (VardeEngine engine : this.engines) {
            engine.testHooks().addPushCaptureListener(this::capture);
            engine.testHooks().setFailureInjector(this::nextInjectedFailure);
        }
    }

    /** Creates a tester for one or more running {@link Varde} engines (without a clock advancer). */
    public static VardeTester of(Varde... engines) {
        return of(List.of(engines), null);
    }

    /** Creates a tester with a custom clock advancer (used by {@link VardeExtension#tester()}). */
    public static VardeTester of(List<? extends Varde> engines, @Nullable Consumer<Duration> clockAdvancer) {
        return of(engines, clockAdvancer, null);
    }

    /**
     * Creates a tester with a clock advancer and a clock resetter that {@link #reset()} uses to move
     * the simulated clock back to real time (see {@link VardeTestClock}).
     */
    public static VardeTester of(
        List<? extends Varde> engines,
        @Nullable Consumer<Duration> clockAdvancer,
        @Nullable Runnable clockResetter
    ) {
        List<VardeEngine> concrete = new ArrayList<>(engines.size());
        for (Varde v : engines) {
            if (!(v instanceof VardeEngine engine)) {
                throw new IllegalArgumentException("Expected VardeEngine instance, got " + v.getClass().getName());
            }
            concrete.add(engine);
        }
        return new VardeTester(concrete, clockAdvancer, clockResetter);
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

    private @Nullable Throwable nextInjectedFailure(String topic) {
        Queue<Throwable> queue = injectedFailures.get(topic);
        return queue == null ? null : queue.poll();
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
        return manualProcessing ? drainOnly(topic, timeout) : drainUnheld(topic, timeout);
    }

    private VardeAdmin.TopicStats drainUnheld(TopicRef<?> topic, Duration timeout) {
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
                        moveClock(clockAdvancer, delta.plusMillis(1));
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
                primary.testHooks().wakeAllWorkers();
                sleepQuietly(10);
                continue;
            }

            Optional<VardeEngine.NextScheduledRun> nextOpt = primary.testHooks().nextScheduledRun(topic.name());
            if (nextOpt.isEmpty()) {
                continue;
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out draining scheduled tasks on " + topic.name() + ": " + stats);
            }
            VardeEngine.NextScheduledRun next = nextOpt.get();
            Duration delta = Duration.between(next.dbNow(), next.nextRunAt());
            if (clockAdvancer != null) {
                moveClock(clockAdvancer, delta.isNegative() ? Duration.ofMillis(1) : delta.plusMillis(1));
            } else {
                long sleepMs = Math.min(Math.max(10L, delta.toMillis() + 5L),
                    Math.max(10L, (deadline - System.nanoTime()) / 1_000_000L));
                sleepQuietly(sleepMs);
                runHousekeepingAll();
                wakeAll();
            }
        }
    }

    /**
     * Runs every topic processed by these engines until fan-in batch {@code batchId}
     * ({@link io.github.khopland.varde.Varde#pushBatch}) has finished and its released callback has
     * run. Returns the finished batch. Fails if the batch is unknown or does not finish in 30 s.
     */
    public VardeAdmin.BatchInfo drainBatch(long batchId) {
        return drainBatch(batchId, DEFAULT_TIMEOUT);
    }

    /** Like {@link #drainBatch(long)} with a custom real-time timeout. */
    public VardeAdmin.BatchInfo drainBatch(long batchId, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        VardeAdmin admin = engines.getFirst().admin();
        while (true) {
            VardeAdmin.BatchInfo info = admin.batch(batchId)
                .orElseThrow(() -> new AssertionError("Unknown batch " + batchId));
            if (info.isFinished() && !callbackQueued(admin, info)) {
                return info;
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out draining batch " + batchId + ": " + info);
            }
            Set<String> topics = new java.util.LinkedHashSet<>();
            for (VardeEngine engine : engines) {
                topics.addAll(engine.processingTopicNames());
            }
            for (String topic : topics) {
                long remaining = Math.max(1L, deadline - System.nanoTime());
                drain(TopicRef.of(topic, Object.class), Duration.ofNanos(remaining));
            }
            sleepQuietly(5);
        }
    }

    private static boolean callbackQueued(VardeAdmin admin, VardeAdmin.BatchInfo info) {
        Long callback = info.callbackTaskId();
        if (callback == null) {
            return false;
        }
        return admin.find(callback)
            .map(t -> t.completedAt() == null && !"dead_letter".equals(t.state()))
            .orElse(false);
    }

    /** Drains only {@code topic}, holding all other topics back in memory so downstream pushes remain queued. */
    public VardeAdmin.TopicStats drainOnly(TopicRef<?> topic) {
        return drainOnly(topic, DEFAULT_TIMEOUT);
    }

    /** Like {@link #drainOnly(TopicRef)} with a custom real-time timeout. */
    public VardeAdmin.TopicStats drainOnly(TopicRef<?> topic, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        try (Hold _ = claimOnly(topic, deadline, timeout)) {
            return drainUnheld(topic, Duration.ofNanos(Math.max(1L, deadline - System.nanoTime())));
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
                engine.testHooks().setTopicHold(previous.get(engine));
            }
            // A slot that passed its hold check while `allowed` was released may still be about to claim.
            // Wait for it before returning, so nothing claims `allowed` after the hold is back in place
            // (e.g. a retry that a later advanceClock makes due).
            if (isHeldEverywhere(allowed)) {
                long releaseDeadline = System.nanoTime() + timeout.toNanos();
                while (anyBusy(allowed)) {
                    if (System.nanoTime() > releaseDeadline) {
                        throw new AssertionError("Timed out re-holding topic " + allowed + " after " + timeout);
                    }
                    sleepQuietly(1);
                }
            }
        });
        try {
            // First hold every topic until any in-flight work on other topics finishes, then release allowed
            for (VardeEngine engine : engines) {
                previous.put(engine, engine.testHooks().setTopicHold(_ -> true));
            }
            while (anyInFlightOtherThan(allowed)) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out holding back topics other than " + allowed + " after " + timeout);
                }
                sleepQuietly(5);
            }
            for (VardeEngine engine : engines) {
                engine.testHooks().setTopicHold(name -> !name.equals(allowed));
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
        updateLoseCommitPredicate();
    }

    /** Stops delivering {@code topic}'s tasks twice; see {@link #deliverTwice(TopicRef)}. */
    public void deliverOnce(TopicRef<?> topic) {
        deliverTwiceTopics.remove(Objects.requireNonNull(topic, "topic").name());
        updateLoseCommitPredicate();
    }

    /**
     * Installs the crash simulation only while some topic delivers twice: an installed predicate makes
     * every completion take the general transaction path, so tests would otherwise never exercise the
     * production complete-and-claim fast path.
     */
    private void updateLoseCommitPredicate() {
        BiPredicate<String, List<Long>> predicate = deliverTwiceTopics.isEmpty() ? null : this::shouldLoseCommit;
        for (VardeEngine engine : engines) {
            engine.testHooks().setLoseCommitPredicate(predicate);
        }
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

    // ---------------------------------------------------------------------------------------------
    // Fault injection and stepping
    // ---------------------------------------------------------------------------------------------

    /**
     * Fails the next {@code count} executions on {@code topic} with {@code failure}, as if the handler
     * had thrown it, without running the handler. The failure goes through the topic's
     * {@link io.github.khopland.varde.RetryPolicy} like a real one, so it can retry, back off or
     * dead-letter. Use it to test retry, dead-letter and circuit-breaker behaviour without mocking
     * production handlers. Calls add up; {@link #reset()} clears what is left.
     */
    public VardeTester failNext(TopicRef<?> topic, int count, Throwable failure) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(failure, "failure");
        if (count < 0) {
            throw new IllegalArgumentException("count must be >= 0");
        }
        Queue<Throwable> queue = injectedFailures.computeIfAbsent(topic.name(), _ -> new ConcurrentLinkedQueue<>());
        for (int i = 0; i < count; i++) {
            queue.add(failure);
        }
        return this;
    }

    /** {@link #failNext(TopicRef, int, Throwable)} with a generic injected failure. */
    public VardeTester failNext(TopicRef<?> topic, int count) {
        return failNext(topic, count, new IllegalStateException("failure injected by VardeTester.failNext"));
    }

    /** Injected failures not used yet on {@code topic}. */
    public int pendingInjectedFailures(TopicRef<?> topic) {
        Queue<Throwable> queue = injectedFailures.get(Objects.requireNonNull(topic, "topic").name());
        return queue == null ? 0 : queue.size();
    }

    /** {@link #step(TopicRef, Duration)} with a 30 s timeout. */
    public int step(TopicRef<?> topic) {
        return step(topic, DEFAULT_TIMEOUT);
    }

    /**
     * Claims and runs exactly one batch of ready tasks on {@code topic}, commits it, and returns how
     * many tasks it claimed (0 when nothing was ready). A batch is what one worker claims at once:
     * up to {@code batchSize} for a batch handler, up to {@code min(batchSize, concurrency)} for a
     * task handler.
     * Every other topic, and anything the batch pushes, stays queued. Delayed tasks and backoffs are
     * not skipped; call {@link #advanceClock} first to make them due.
     *
     * <p>Waits for in-flight work on all topics to finish first. Workers keep their holds afterwards,
     * so in {@link #setManualProcessing manual mode} nothing else runs between steps.
     */
    public int step(TopicRef<?> topic, Duration timeout) {
        String name = Objects.requireNonNull(topic, "topic").name();
        long deadline = System.nanoTime() + timeout.toNanos();
        VardeEngine runner = null;
        for (VardeEngine engine : engines) {
            if (engine.processingTopicNames().contains(name)) {
                runner = engine;
                break;
            }
        }
        if (runner == null) {
            throw new IllegalStateException("No engine processes topic " + name);
        }
        Map<VardeEngine, @Nullable Predicate<String>> previous = new HashMap<>(engines.size() * 2);
        for (VardeEngine engine : engines) {
            previous.put(engine, engine.testHooks().setTopicHold(_ -> true));
        }
        try {
            while (!allQuiescent()) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out waiting for in-flight Varde work before stepping " + name);
                }
                wakeAll();
                sleepQuietly(2);
            }
            runHousekeepingAll();
            if (runner.admin().stats(name).ready() == 0) {
                return 0;
            }
            long before = runner.testHooks().claimedCount(name);
            runner.testHooks().grantStepPermit(name);
            while (runner.testHooks().stepPermitsLeft(name) > 0 || !allQuiescent()) {
                if (System.nanoTime() > deadline) {
                    runner.testHooks().revokeStepPermits(name);
                    throw new AssertionError("Timed out stepping " + name + " after " + timeout);
                }
                sleepQuietly(1);
            }
            return Math.toIntExact(runner.testHooks().claimedCount(name) - before);
        } finally {
            for (VardeEngine engine : engines) {
                engine.testHooks().setTopicHold(previous.get(engine));
            }
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Outcome and lineage assertions
    // ---------------------------------------------------------------------------------------------

    /**
     * The most recent task with this identifier on {@code topic}, wherever it is now (queued, active,
     * dead-lettered or finished). {@link VardeAdmin.TaskSummary#state()} is one of {@code ready},
     * {@code active}, {@code scheduled}, {@code held}, {@code dead_letter}, {@code succeeded},
     * {@code cancelled}, {@code expired}, {@code discarded} or {@code filtered}.
     *
     * @throws AssertionError if there is no such task
     */
    public VardeAdmin.TaskSummary task(TopicRef<?> topic, String identifier) {
        return findTask(topic, identifier).orElseThrow(() -> new AssertionError(
            "No task '" + identifier + "' on topic '" + topic.name() + "'"));
    }

    /** Like {@link #task} but empty when there is no such task. */
    public Optional<VardeAdmin.TaskSummary> findTask(TopicRef<?> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(identifier, "identifier");
        for (VardeAdmin.TaskSummary t : engines.getFirst().admin().searchByIdentifier(identifier, 1_000)) {
            if (t.topic().equals(topic.name())) {
                return Optional.of(t);
            }
        }
        return Optional.empty();
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} succeeded. */
    public VardeAdmin.TaskSummary assertSucceeded(TopicRef<?> topic, String identifier) {
        return assertState(topic, identifier, "succeeded");
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was dead-lettered. */
    public VardeAdmin.TaskSummary assertDeadLettered(TopicRef<?> topic, String identifier) {
        return assertState(topic, identifier, "dead_letter");
    }

    /**
     * Asserts that the latest task {@code identifier} on {@code topic} was dead-lettered with a last
     * error matching {@code error} (the error is stored as {@code ExceptionClass: message}).
     */
    public VardeAdmin.TaskSummary assertDeadLettered(TopicRef<?> topic, String identifier, Predicate<String> error) {
        Objects.requireNonNull(error, "error");
        VardeAdmin.TaskSummary t = assertDeadLettered(topic, identifier);
        String lastError = t.lastError();
        if (lastError == null || !error.test(lastError)) {
            throw new AssertionError("Task '" + identifier + "' on '" + topic.name()
                + "' was dead-lettered, but its error did not match: " + lastError);
        }
        return t;
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was filtered. */
    public VardeAdmin.TaskSummary assertFiltered(TopicRef<?> topic, String identifier) {
        return assertState(topic, identifier, "filtered");
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was filtered with this reason. */
    public VardeAdmin.TaskSummary assertFiltered(TopicRef<?> topic, String identifier, String reason) {
        Objects.requireNonNull(reason, "reason");
        VardeAdmin.TaskSummary t = assertFiltered(topic, identifier);
        if (!reason.equals(t.lastError())) {
            throw new AssertionError("Task '" + identifier + "' on '" + topic.name()
                + "' was filtered with reason '" + t.lastError() + "', expected '" + reason + "'");
        }
        return t;
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was cancelled. */
    public VardeAdmin.TaskSummary assertCancelled(TopicRef<?> topic, String identifier) {
        return assertState(topic, identifier, "cancelled");
    }

    private VardeAdmin.TaskSummary assertState(TopicRef<?> topic, String identifier, String expected) {
        VardeAdmin.TaskSummary t = task(topic, identifier);
        if (!expected.equals(t.state())) {
            throw new AssertionError("Expected task '" + identifier + "' on '" + topic.name() + "' to be " + expected
                + " but it is " + t.state() + " (failures=" + t.failures() + ", claims=" + t.claims()
                + (t.lastError() != null ? ", lastError=" + t.lastError() : "") + ")");
        }
        return t;
    }

    /** Asserts that no topic has dead-lettered tasks, listing the first few if any do. */
    public void assertNoDeadLetters() {
        VardeAdmin admin = engines.getFirst().admin();
        List<String> found = new ArrayList<>();
        for (VardeAdmin.TopicInfo info : admin.topics()) {
            collectDeadLetters(admin, info.name(), found);
        }
        if (!found.isEmpty()) {
            throw new AssertionError("Expected no dead letters, but found: " + found);
        }
    }

    /** Asserts that {@code topic} has no dead-lettered tasks. */
    public void assertNoDeadLetters(TopicRef<?> topic) {
        List<String> found = new ArrayList<>();
        collectDeadLetters(engines.getFirst().admin(), Objects.requireNonNull(topic, "topic").name(), found);
        if (!found.isEmpty()) {
            throw new AssertionError("Expected no dead letters on '" + topic.name() + "', but found: " + found);
        }
    }

    private static void collectDeadLetters(VardeAdmin admin, String topic, List<String> out) {
        for (VardeAdmin.DeadLetterTask d : admin.deadLetters(topic, 10)) {
            out.add(topic + "/" + d.identifier() + " (" + d.lastError() + ")");
        }
    }

    /**
     * The task {@code rootTaskId} and every task pushed from it, directly or further down
     * ({@link Task#push} records the root), in id order, with their current state. Use it to assert
     * on a multi-hop task tree. Tasks whose body retention already dropped are missing.
     */
    public List<VardeAdmin.TaskSummary> lineage(long rootTaskId) {
        return engines.getFirst().testHooks().lineage(rootTaskId);
    }

    /** Convenience overload for {@link #lineage(long)} starting from the latest task {@code identifier} on {@code topic}. */
    public List<VardeAdmin.TaskSummary> lineage(TopicRef<?> topic, String identifier) {
        return lineage(task(topic, identifier).taskId());
    }

    // ---------------------------------------------------------------------------------------------
    // v2 Topic, KeyTopic, TopicFamily, and KeyTopicFamily handle overloads
    // ---------------------------------------------------------------------------------------------

    /** Convenience overload of {@link #drain(TopicRef)} for a bound {@link Topic} handle. */
    public VardeAdmin.TopicStats drain(Topic<?> topic) {
        return drain(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload of {@link #drain(TopicRef, Duration)} for a bound {@link Topic} handle. */
    public VardeAdmin.TopicStats drain(Topic<?> topic, Duration timeout) {
        return drain(Objects.requireNonNull(topic, "topic").ref(), timeout);
    }

    /** Convenience overload of {@link #drain(TopicRef)} for a bound {@link KeyTopic} handle. */
    public VardeAdmin.TopicStats drain(KeyTopic topic) {
        return drain(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload of {@link #drain(TopicRef, Duration)} for a bound {@link KeyTopic} handle. */
    public VardeAdmin.TopicStats drain(KeyTopic topic, Duration timeout) {
        return drain(Objects.requireNonNull(topic, "topic").ref(), timeout);
    }

    /** Drains the topic for {@code key} in {@code family}. */
    public <K> VardeAdmin.TopicStats drain(TopicFamily<K, ?> family, K key) {
        return drain(Objects.requireNonNull(family, "family").ref(key));
    }

    /** Drains the topic for {@code key} in {@code family} with a custom timeout. */
    public <K> VardeAdmin.TopicStats drain(TopicFamily<K, ?> family, K key, Duration timeout) {
        return drain(Objects.requireNonNull(family, "family").ref(key), timeout);
    }

    /** Drains the topic for {@code key} in {@code family}. */
    public <K> VardeAdmin.TopicStats drain(KeyTopicFamily<K> family, K key) {
        return drain(Objects.requireNonNull(family, "family").ref(key));
    }

    /** Drains the topic for {@code key} in {@code family} with a custom timeout. */
    public <K> VardeAdmin.TopicStats drain(KeyTopicFamily<K> family, K key, Duration timeout) {
        return drain(Objects.requireNonNull(family, "family").ref(key), timeout);
    }

    /** Drains every currently active key in {@code family}. */
    public <K> Map<K, VardeAdmin.TopicStats> drainAll(TopicFamily<K, ?> family) {
        return drainAll(family, DEFAULT_TIMEOUT);
    }

    /** Drains every currently active key in {@code family} within {@code timeout}. */
    public <K> Map<K, VardeAdmin.TopicStats> drainAll(TopicFamily<K, ?> family, Duration timeout) {
        Objects.requireNonNull(family, "family");
        long deadline = System.nanoTime() + Objects.requireNonNull(timeout, "timeout").toNanos();
        Map<K, VardeAdmin.TopicStats> stats = new LinkedHashMap<>();
        for (K key : family.activeKeys()) {
            long remaining = Math.max(1L, deadline - System.nanoTime());
            stats.put(key, drain(family.ref(key), Duration.ofNanos(remaining)));
        }
        return Map.copyOf(stats);
    }

    /** Drains every currently active key in {@code family}. */
    public <K> Map<K, VardeAdmin.TopicStats> drainAll(KeyTopicFamily<K> family) {
        return drainAll(family, DEFAULT_TIMEOUT);
    }

    /** Drains every currently active key in {@code family} within {@code timeout}. */
    public <K> Map<K, VardeAdmin.TopicStats> drainAll(KeyTopicFamily<K> family, Duration timeout) {
        Objects.requireNonNull(family, "family");
        long deadline = System.nanoTime() + Objects.requireNonNull(timeout, "timeout").toNanos();
        Map<K, VardeAdmin.TopicStats> stats = new LinkedHashMap<>();
        for (K key : family.activeKeys()) {
            long remaining = Math.max(1L, deadline - System.nanoTime());
            stats.put(key, drain(family.ref(key), Duration.ofNanos(remaining)));
        }
        return Map.copyOf(stats);
    }

    /** Convenience overload of {@link #drainOnly(TopicRef)} for a bound {@link Topic} handle. */
    public VardeAdmin.TopicStats drainOnly(Topic<?> topic) {
        return drainOnly(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload of {@link #drainOnly(TopicRef, Duration)} for a bound {@link Topic} handle. */
    public VardeAdmin.TopicStats drainOnly(Topic<?> topic, Duration timeout) {
        return drainOnly(Objects.requireNonNull(topic, "topic").ref(), timeout);
    }

    /** Convenience overload of {@link #drainOnly(TopicRef)} for a bound {@link KeyTopic} handle. */
    public VardeAdmin.TopicStats drainOnly(KeyTopic topic) {
        return drainOnly(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload of {@link #drainOnly(TopicRef, Duration)} for a bound {@link KeyTopic} handle. */
    public VardeAdmin.TopicStats drainOnly(KeyTopic topic, Duration timeout) {
        return drainOnly(Objects.requireNonNull(topic, "topic").ref(), timeout);
    }

    /** Convenience overload of {@link #claimOnly(TopicRef)} for a bound {@link Topic} handle. */
    public Hold claimOnly(Topic<?> topic) {
        return claimOnly(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload of {@link #claimOnly(TopicRef)} for a bound {@link KeyTopic} handle. */
    public Hold claimOnly(KeyTopic topic) {
        return claimOnly(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload of {@link #deliverTwice(TopicRef)} for a bound {@link Topic} handle. */
    public void deliverTwice(Topic<?> topic) {
        deliverTwice(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload of {@link #deliverOnce(TopicRef)} for a bound {@link Topic} handle. */
    public void deliverOnce(Topic<?> topic) {
        deliverOnce(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload of {@link #deliverTwice(TopicRef)} for a bound {@link KeyTopic} handle. */
    public void deliverTwice(KeyTopic topic) {
        deliverTwice(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload of {@link #deliverOnce(TopicRef)} for a bound {@link KeyTopic} handle. */
    public void deliverOnce(KeyTopic topic) {
        deliverOnce(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Committed push drafts targeting {@code topic}, in commit order. */
    public <T> List<TaskDraft<T>> pushed(Topic<T> topic) {
        return pushed(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Committed push drafts targeting {@code topic}, in commit order. */
    public List<TaskDraft<Void>> pushed(KeyTopic topic) {
        return pushed(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Committed push drafts targeting {@code key} in {@code family}, in commit order. */
    public <K, T> List<TaskDraft<T>> pushed(TopicFamily<K, T> family, K key) {
        return pushed(Objects.requireNonNull(family, "family").ref(key));
    }

    /** Committed payloads pushed to {@code topic}, in commit order. */
    public <T> List<@Nullable T> pushedPayloads(Topic<T> topic) {
        return pushedPayloads(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Committed payloads pushed to {@code key} in {@code family}, in commit order. */
    public <K, T> List<@Nullable T> pushedPayloads(TopicFamily<K, T> family, K key) {
        return pushedPayloads(Objects.requireNonNull(family, "family").ref(key));
    }

    /** Committed identifiers pushed to {@code topic}, in commit order. */
    public List<String> pushedIdentifiers(Topic<?> topic) {
        return pushedIdentifiers(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Committed identifiers pushed to {@code topic}, in commit order. */
    public List<String> pushedIdentifiers(KeyTopic topic) {
        return pushedIdentifiers(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Committed identifiers pushed to {@code key} in {@code family}, in commit order. */
    public <K> List<String> pushedIdentifiers(TopicFamily<K, ?> family, K key) {
        return pushedIdentifiers(Objects.requireNonNull(family, "family").ref(key));
    }

    /** Committed identifiers pushed to {@code key} in {@code family}, in commit order. */
    public <K> List<String> pushedIdentifiers(KeyTopicFamily<K> family, K key) {
        return pushedIdentifiers(Objects.requireNonNull(family, "family").ref(key));
    }

    /** Asserts that exactly {@code expectedCount} committed pushes targeted {@code topic}. */
    public void assertPushed(Topic<?> topic, int expectedCount) {
        assertPushed(Objects.requireNonNull(topic, "topic").ref(), expectedCount);
    }

    /** Asserts that no committed push targeted {@code topic}. */
    public void assertNothingPushed(Topic<?> topic) {
        assertNothingPushed(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Asserts that exactly {@code expectedCount} committed pushes targeted {@code topic}. */
    public void assertPushed(KeyTopic topic, int expectedCount) {
        assertPushed(Objects.requireNonNull(topic, "topic").ref(), expectedCount);
    }

    /** Asserts that no committed push targeted {@code topic}. */
    public void assertNothingPushed(KeyTopic topic) {
        assertNothingPushed(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Asserts that exactly {@code expectedCount} committed pushes targeted {@code key} in {@code family}. */
    public <K> void assertPushed(TopicFamily<K, ?> family, K key, int expectedCount) {
        assertPushed(Objects.requireNonNull(family, "family").ref(key), expectedCount);
    }

    /** Asserts that no committed push targeted {@code key} in {@code family}. */
    public <K> void assertNothingPushed(TopicFamily<K, ?> family, K key) {
        assertNothingPushed(Objects.requireNonNull(family, "family").ref(key));
    }

    /** Asserts that exactly {@code expectedCount} committed pushes targeted {@code key} in {@code family}. */
    public <K> void assertPushed(KeyTopicFamily<K> family, K key, int expectedCount) {
        assertPushed(Objects.requireNonNull(family, "family").ref(key), expectedCount);
    }

    /** Asserts that no committed push targeted {@code key} in {@code family}. */
    public <K> void assertNothingPushed(KeyTopicFamily<K> family, K key) {
        assertNothingPushed(Objects.requireNonNull(family, "family").ref(key));
    }

    /** Convenience overload of {@link #failNext(TopicRef, int, Throwable)} for a bound {@link Topic} handle. */
    public VardeTester failNext(Topic<?> topic, int count, Throwable failure) {
        return failNext(Objects.requireNonNull(topic, "topic").ref(), count, failure);
    }

    /** Convenience overload of {@link #failNext(TopicRef, int)} for a bound {@link Topic} handle. */
    public VardeTester failNext(Topic<?> topic, int count) {
        return failNext(Objects.requireNonNull(topic, "topic").ref(), count);
    }

    /** Convenience overload of {@link #failNext(TopicRef, int, Throwable)} for a bound {@link KeyTopic} handle. */
    public VardeTester failNext(KeyTopic topic, int count, Throwable failure) {
        return failNext(Objects.requireNonNull(topic, "topic").ref(), count, failure);
    }

    /** Convenience overload of {@link #failNext(TopicRef, int)} for a bound {@link KeyTopic} handle. */
    public VardeTester failNext(KeyTopic topic, int count) {
        return failNext(Objects.requireNonNull(topic, "topic").ref(), count);
    }

    /** Convenience overload of {@link #pendingInjectedFailures(TopicRef)} for a bound {@link Topic} handle. */
    public int pendingInjectedFailures(Topic<?> topic) {
        return pendingInjectedFailures(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload of {@link #pendingInjectedFailures(TopicRef)} for a bound {@link KeyTopic} handle. */
    public int pendingInjectedFailures(KeyTopic topic) {
        return pendingInjectedFailures(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload of {@link #step(TopicRef)} for a bound {@link Topic} handle. */
    public int step(Topic<?> topic) {
        return step(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload of {@link #step(TopicRef, Duration)} for a bound {@link Topic} handle. */
    public int step(Topic<?> topic, Duration timeout) {
        return step(Objects.requireNonNull(topic, "topic").ref(), timeout);
    }

    /** Convenience overload of {@link #step(TopicRef)} for a bound {@link KeyTopic} handle. */
    public int step(KeyTopic topic) {
        return step(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload of {@link #step(TopicRef, Duration)} for a bound {@link KeyTopic} handle. */
    public int step(KeyTopic topic, Duration timeout) {
        return step(Objects.requireNonNull(topic, "topic").ref(), timeout);
    }

    /** Convenience overload of {@link #task(TopicRef, String)} for a bound {@link Topic} handle. */
    public VardeAdmin.TaskSummary task(Topic<?> topic, String identifier) {
        return task(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Convenience overload of {@link #findTask(TopicRef, String)} for a bound {@link Topic} handle. */
    public Optional<VardeAdmin.TaskSummary> findTask(Topic<?> topic, String identifier) {
        return findTask(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Convenience overload of {@link #task(TopicRef, String)} for a bound {@link KeyTopic} handle. */
    public VardeAdmin.TaskSummary task(KeyTopic topic, String identifier) {
        return task(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Convenience overload of {@link #findTask(TopicRef, String)} for a bound {@link KeyTopic} handle. */
    public Optional<VardeAdmin.TaskSummary> findTask(KeyTopic topic, String identifier) {
        return findTask(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} succeeded. */
    public VardeAdmin.TaskSummary assertSucceeded(Topic<?> topic, String identifier) {
        return assertSucceeded(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} succeeded. */
    public VardeAdmin.TaskSummary assertSucceeded(KeyTopic topic, String identifier) {
        return assertSucceeded(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code key} in {@code family} succeeded. */
    public <K> VardeAdmin.TaskSummary assertSucceeded(TopicFamily<K, ?> family, K key, String identifier) {
        return assertSucceeded(Objects.requireNonNull(family, "family").ref(key), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code key} in {@code family} succeeded. */
    public <K> VardeAdmin.TaskSummary assertSucceeded(KeyTopicFamily<K> family, K key, String identifier) {
        return assertSucceeded(Objects.requireNonNull(family, "family").ref(key), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was dead-lettered. */
    public VardeAdmin.TaskSummary assertDeadLettered(Topic<?> topic, String identifier) {
        return assertDeadLettered(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was dead-lettered with a matching error. */
    public VardeAdmin.TaskSummary assertDeadLettered(Topic<?> topic, String identifier, Predicate<String> error) {
        return assertDeadLettered(Objects.requireNonNull(topic, "topic").ref(), identifier, error);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was dead-lettered. */
    public VardeAdmin.TaskSummary assertDeadLettered(KeyTopic topic, String identifier) {
        return assertDeadLettered(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was dead-lettered with a matching error. */
    public VardeAdmin.TaskSummary assertDeadLettered(KeyTopic topic, String identifier, Predicate<String> error) {
        return assertDeadLettered(Objects.requireNonNull(topic, "topic").ref(), identifier, error);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was filtered. */
    public VardeAdmin.TaskSummary assertFiltered(Topic<?> topic, String identifier) {
        return assertFiltered(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was filtered with {@code reason}. */
    public VardeAdmin.TaskSummary assertFiltered(Topic<?> topic, String identifier, String reason) {
        return assertFiltered(Objects.requireNonNull(topic, "topic").ref(), identifier, reason);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was filtered. */
    public VardeAdmin.TaskSummary assertFiltered(KeyTopic topic, String identifier) {
        return assertFiltered(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was filtered with {@code reason}. */
    public VardeAdmin.TaskSummary assertFiltered(KeyTopic topic, String identifier, String reason) {
        return assertFiltered(Objects.requireNonNull(topic, "topic").ref(), identifier, reason);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was cancelled. */
    public VardeAdmin.TaskSummary assertCancelled(Topic<?> topic, String identifier) {
        return assertCancelled(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was cancelled. */
    public VardeAdmin.TaskSummary assertCancelled(KeyTopic topic, String identifier) {
        return assertCancelled(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Asserts that {@code topic} has no dead-lettered tasks. */
    public void assertNoDeadLetters(Topic<?> topic) {
        assertNoDeadLetters(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Asserts that {@code topic} has no dead-lettered tasks. */
    public void assertNoDeadLetters(KeyTopic topic) {
        assertNoDeadLetters(Objects.requireNonNull(topic, "topic").ref());
    }

    /** Convenience overload for {@link #lineage(long)} starting from {@code identifier} on {@code topic}. */
    public List<VardeAdmin.TaskSummary> lineage(Topic<?> topic, String identifier) {
        return lineage(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Convenience overload for {@link #lineage(long)} starting from {@code identifier} on {@code topic}. */
    public List<VardeAdmin.TaskSummary> lineage(KeyTopic topic, String identifier) {
        return lineage(Objects.requireNonNull(topic, "topic").ref(), identifier);
    }

    /** Asserts that {@code family}'s currently active keys match {@code expectedKeys} exactly (order-independent). */
    public <K> void assertActiveKeys(TopicFamily<K, ?> family, Collection<K> expectedKeys) {
        Objects.requireNonNull(family, "family");
        Objects.requireNonNull(expectedKeys, "expectedKeys");
        Set<K> expected = new LinkedHashSet<>(expectedKeys);
        Set<K> actual = family.activeKeys();
        if (!actual.equals(expected)) {
            throw new AssertionError("Expected active keys on family '" + family.name()
                + "' to be " + expected + ", but got " + actual);
        }
    }

    /** Varargs overload of {@link #assertActiveKeys(TopicFamily, Collection)}. */
    @SafeVarargs
    @SuppressWarnings("varargs")
    public final <K> void assertActiveKeys(TopicFamily<K, ?> family, K... expectedKeys) {
        assertActiveKeys(family, List.of(Objects.requireNonNull(expectedKeys, "expectedKeys")));
    }

    /** Asserts that {@code family}'s currently active keys match {@code expectedKeys} exactly (order-independent). */
    public <K> void assertActiveKeys(KeyTopicFamily<K> family, Collection<K> expectedKeys) {
        Objects.requireNonNull(family, "family");
        Objects.requireNonNull(expectedKeys, "expectedKeys");
        Set<K> expected = new LinkedHashSet<>(expectedKeys);
        Set<K> actual = family.activeKeys();
        if (!actual.equals(expected)) {
            throw new AssertionError("Expected active keys on family '" + family.name()
                + "' to be " + expected + ", but got " + actual);
        }
    }

    /** Varargs overload of {@link #assertActiveKeys(KeyTopicFamily, Collection)}. */
    @SafeVarargs
    @SuppressWarnings("varargs")
    public final <K> void assertActiveKeys(KeyTopicFamily<K> family, K... expectedKeys) {
        assertActiveKeys(family, List.of(Objects.requireNonNull(expectedKeys, "expectedKeys")));
    }

    /**
     * Advances the simulated DB clock by {@code delta}, then runs housekeeping and wakes workers so
     * delayed tasks and retry backoffs that became due are promoted.
     *
     * @throws IllegalStateException if this tester has no movable clock attached
     */
    public void advanceClock(Duration delta) {
        Objects.requireNonNull(delta, "delta");
        Consumer<Duration> advancer = clockAdvancer;
        if (advancer == null) {
            throw new IllegalStateException("This VardeTester has no movable clock attached");
        }
        moveClock(advancer, delta);
    }

    private void moveClock(Consumer<Duration> advancer, Duration delta) {
        advancer.accept(delta);
        for (Runnable listener : clockListeners) {
            listener.run();
        }
        runHousekeepingAll();
        wakeAll();
    }

    /**
     * Runs {@code listener} every time this tester moves the simulated clock ({@link #advanceClock} and
     * the clock jumps inside {@link #drain}), before due work is promoted. Use it to keep time-driven
     * add-ons in step with the clock, for example a {@code VardeScheduler}:
     *
     * <pre>{@code
     * tester.onClockMove(scheduler::fireDueOnce);
     * tester.advanceClock(Duration.ofHours(1)); // fires the hourly schedule, no Thread.sleep
     * }</pre>
     */
    public VardeTester onClockMove(Runnable listener) {
        clockListeners.add(Objects.requireNonNull(listener, "listener"));
        return this;
    }

    /** True when {@link #advanceClock(Duration)} can move the simulated DB clock. */
    public boolean hasMovableClock() {
        return clockAdvancer != null;
    }

    /**
     * Registers a step {@link #reset()} runs after the clock is reset and before tasks are wiped,
     * e.g. to recompute recurring schedules.
     */
    public VardeTester addResetHook(Runnable hook) {
        resetHooks.add(Objects.requireNonNull(hook, "hook"));
        return this;
    }

    /**
     * Switches manual processing on or off. In manual mode every topic is held, so workers never pick
     * up tasks on their own: work only runs inside {@link #drain(TopicRef)} (which then behaves like
     * {@link #drainOnly(TopicRef)}), {@link #drainOnly(TopicRef)} or an open {@link #claimOnly(TopicRef)}
     * hold, and every topic is held again when those return. State between two calls cannot change
     * under the test, so "nothing ran" and "still queued" assertions are exact instead of timing-based.
     *
     * <p>Pushes, housekeeping (promoting due delayed tasks to ready) and admin actions still happen;
     * only claiming is held. Switching it on waits until in-flight work has finished.
     */
    public VardeTester setManualProcessing(boolean enabled) {
        this.manualProcessing = enabled;
        for (VardeEngine engine : engines) {
            engine.testHooks().setTopicHold(baseHold());
        }
        if (enabled) {
            long deadline = System.nanoTime() + DEFAULT_TIMEOUT.toNanos();
            while (!allQuiescent()) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out waiting for in-flight Varde work before manual processing");
                }
                wakeAll();
                sleepQuietly(5);
            }
        }
        return this;
    }

    /** True when workers only run inside {@code drain}, {@code drainOnly} or a {@code claimOnly} hold. */
    public boolean isManualProcessing() {
        return manualProcessing;
    }

    private @Nullable Predicate<String> baseHold() {
        return manualProcessing ? _ -> true : null;
    }

    /** {@link #reset(Duration)} with a 30 s timeout. */
    public void reset() {
        reset(DEFAULT_TIMEOUT);
    }

    /**
     * Returns the engines and database to a clean state between tests without restarting anything:
     *
     * <ol>
     *   <li>holds every topic and waits (up to {@code timeout}) until no worker is claiming,
     *       executing or committing;</li>
     *   <li>moves the simulated clock back to real time, shifting the live node lease with it;</li>
     *   <li>runs reset hooks (such as recomputing recurring schedules);</li>
     *   <li>deletes all queued, scheduled, active, dead-lettered and completed tasks and resumes
     *       paused topics, keeping {@code varde.topic} and {@code varde.node} rows;</li>
     *   <li>clears captured pushes, {@code deliverTwice} and {@code failNext} state, and releases every topic hold.</li>
     * </ol>
     */
    public void reset(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        deliverTwiceTopics.clear();
        injectedFailures.clear();
        updateLoseCommitPredicate();
        for (VardeEngine engine : engines) {
            engine.testHooks().setTopicHold(_ -> true);
        }
        try {
            while (!allQuiescent()) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out waiting for in-flight Varde work to finish before reset after " + timeout);
                }
                wakeAll();
                sleepQuietly(5);
            }
            if (clockResetter != null) {
                clockResetter.run();
            }
            for (Runnable hook : resetHooks) {
                hook.run();
            }
            engines.getFirst().testHooks().purgeTaskStateForTests();
            alreadyLostTaskIds.clear();
            captured.clear();
        } finally {
            for (VardeEngine engine : engines) {
                engine.testHooks().setTopicHold(baseHold());
            }
        }
    }

    private boolean allQuiescent() {
        for (VardeEngine engine : engines) {
            if (!engine.testHooks().isQuiescent()) {
                return false;
            }
        }
        return true;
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
                if (engine.testHooks().claimGateDeferDelay(topicName).isEmpty()) {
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
                Optional<Duration> delay = engine.testHooks().claimGateDeferDelay(topicName);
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
            if (engine.testHooks().hasInFlightWorkers()) {
                return true;
            }
        }
        return false;
    }

    private boolean anyBusy(String topicName) {
        for (VardeEngine engine : engines) {
            if (engine.testHooks().hasBusyWorkers(topicName)) {
                return true;
            }
        }
        return false;
    }

    private boolean anyInFlightOtherThan(String allowedTopic) {
        for (VardeEngine engine : engines) {
            if (engine.testHooks().hasInFlightWorkersOtherThan(allowedTopic)) {
                return true;
            }
        }
        return false;
    }

    private long totalClaims() {
        long sum = 0;
        for (VardeEngine engine : engines) {
            sum += engine.testHooks().totalClaimsCount();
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
            engine.testHooks().wakeAllWorkers();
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
