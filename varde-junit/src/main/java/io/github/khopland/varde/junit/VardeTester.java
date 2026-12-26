package io.github.khopland.varde.junit;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Predicate;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.EngineTestHooks;
import io.github.khopland.varde.engine.TaskProbe;
import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.function.Executable;
import org.opentest4j.TestAbortedException;

/**
 * Deterministic test helpers for one or more {@link Varde} engines sharing a Postgres database:
 *
 * <ul>
 *   <li>{@link #awaitIdle()} waits until no unheld topic has ready or active work in flight.</li>
 *   <li>{@link #drain(Class)} loops {@code awaitIdle} and advances the simulated DB clock past
 *       delays and retry backoffs until nothing runnable remains on the topic.</li>
 *   <li>{@link #claimOnly(Class)} and {@link #drainOnly(Class)} hold back all other topics
 *       in memory so tests can verify one hop of a multi-topic pipeline in isolation.</li>
 *   <li>{@link #deliverTwice(Class)} simulates a pre-commit crash (rolling back completion,
 *       {@code CommitHook}s, and staged pushes) to prove idempotency under at-least-once delivery;
 *       {@link #assertIdempotent(Class, String, Object, Executable)} does it for one task and checks its effects.</li>
 *   <li>{@link #assertSurvivesEveryCrash} crashes a task at every place where its node could die, and
 *       {@link #withChaos} runs a test with random duplicates, delays, lost leases and JDBC errors.</li>
 *   <li>{@link #pushed(Class)}, {@link #assertPushed(Class, int)}, and
 *       {@link #assertNothingPushed(Class)} assert on committed pushes (direct and staged).</li>
 *   <li>{@link #step(Class)} runs exactly one claimed batch; {@link #failNext} fails the next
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
 *
 * <p>A tester captures pushes and injects failures through hooks on each engine; {@link #close()} removes them, so
 * testers made one after another on a long-lived engine don't pile up.
 */
public final class VardeTester implements AutoCloseable {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

    /** One committed push captured by {@link VardeTester}. */
    public record CapturedPush<T>(String topicName, TaskDraft<T> draft, PushResult result) {}

    private final List<VardeEngine> engines;
    private final @Nullable Consumer<Duration> clockAdvancer;
    private final @Nullable Runnable clockResetter;
    private final List<Runnable> resetHooks = new CopyOnWriteArrayList<>();
    private final List<Runnable> afterResetHooks = new CopyOnWriteArrayList<>();
    private volatile boolean manualProcessing;
    private final List<CapturedPush<?>> captured = new CopyOnWriteArrayList<>();
    private final Set<String> deliverTwiceTopics = ConcurrentHashMap.newKeySet();
    private final Set<Long> alreadyLostTaskIds = ConcurrentHashMap.newKeySet();
    private final Map<String, Queue<Throwable>> injectedFailures = new ConcurrentHashMap<>();
    private final List<Runnable> clockListeners = new CopyOnWriteArrayList<>();
    private final VardeEngine.PushCaptureListener captureListener = this::capture;
    private final Function<String, @Nullable Throwable> failureInjector = this::nextInjectedFailure;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean probing = new AtomicBoolean();
    private final AtomicInteger runs = new AtomicInteger();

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
            engine.testHooks().addPushCaptureListener(captureListener);
            engine.testHooks().setFailureInjector(failureInjector);
        }
    }

    /**
     * Detaches this tester from its engines: it stops capturing their pushes and removes its {@link #failNext}
     * injector, unless another tester has installed its own since. The engines keep running. Idempotent.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        for (VardeEngine engine : engines) {
            engine.testHooks().removePushCaptureListener(captureListener);
            engine.testHooks().clearFailureInjector(failureInjector);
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

    private static String topicName(Class<? extends TopicSpec<?>> topic) {
        return SpecResolver.topicName(Objects.requireNonNull(topic, "topic"));
    }

    VardeEngine primaryEngine() {
        return engines.getFirst();
    }

    VardeAdmin admin() {
        return engines.getFirst().admin();
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void capture(String topicName, List<? extends TaskDraft<?>> drafts, List<PushResult> results) {
        for (int i = 0; i < drafts.size(); i++) {
            captured.add(new CapturedPush(topicName, drafts.get(i), results.get(i)));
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

    // ---------------------------------------------------------------------------------------------
    // Draining & isolation
    // ---------------------------------------------------------------------------------------------

    /**
     * Runs until nothing runnable remains on {@code topic}, advancing the simulated DB clock past
     * delays and retry backoffs when attached to {@link VardeExtension}. Dead letters and paused
     * topics stay as they are.
     */
    public VardeAdmin.TopicStats drain(Class<? extends TopicSpec<?>> topic) {
        return drain(topicName(topic), DEFAULT_TIMEOUT);
    }

    /** Like {@link #drain(Class)} with a custom real-time timeout. */
    public VardeAdmin.TopicStats drain(Class<? extends TopicSpec<?>> topic, Duration timeout) {
        return drain(topicName(topic), timeout);
    }

    /** Convenience overload of {@link #drain(String)} for a bound {@link Topic} handle. */
    public VardeAdmin.TopicStats drain(Topic<?> topic) {
        return drain(Objects.requireNonNull(topic, "topic").name(), DEFAULT_TIMEOUT);
    }

    /** Convenience overload of {@link #drain(String, Duration)} for a bound {@link Topic} handle. */
    public VardeAdmin.TopicStats drain(Topic<?> topic, Duration timeout) {
        return drain(Objects.requireNonNull(topic, "topic").name(), timeout);
    }

    /** Drains the named topic until nothing runnable remains. */
    public VardeAdmin.TopicStats drain(String topicName) {
        return drain(topicName, DEFAULT_TIMEOUT);
    }

    /** Drains the named topic until nothing runnable remains, within {@code timeout}. */
    public VardeAdmin.TopicStats drain(String topicName, Duration timeout) {
        Objects.requireNonNull(topicName, "topicName");
        return manualProcessing ? drainOnly(topicName, timeout) : drainUnheld(topicName, timeout);
    }

    private VardeAdmin.TopicStats drainUnheld(String topicName, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        VardeEngine primary = engines.getFirst();
        VardeAdmin admin = primary.admin();

        while (true) {
            long remainingNanos = Math.max(1L, deadline - System.nanoTime());
            awaitIdleInternal(topicName, Duration.ofNanos(remainingNanos));

            VardeAdmin.TopicStats stats = admin.topic(topicName).stats();
            if (isPaused(admin, topicName)) {
                return stats;
            }
            boolean hasClaimable = stats.ready() > 0 && primary.testHooks().hasClaimableReadyWork(topicName);
            if (!hasClaimable && stats.active() == 0 && stats.scheduled() == 0) {
                if (stats.ready() > 0) {
                    // Ready tasks may have been claimed or completed between admin.stats() and
                    // hasClaimableReadyWork(); re-read so we never return a stale ready > 0 snapshot.
                    VardeAdmin.TopicStats recheck = admin.topic(topicName).stats();
                    if (!recheck.equals(stats)) {
                        continue;
                    }
                }
                return stats;
            }
            if (hasClaimable && stats.active() == 0) {
                Optional<Duration> gateDefer = earliestGateDeferDelay(topicName);
                if (gateDefer.isPresent()) {
                    if (System.nanoTime() > deadline) {
                        throw new AssertionError("Timed out draining claim-gated tasks on " + topicName + ": " + stats);
                    }
                    Duration delta = gateDefer.get();
                    passTime(delta, delta.plusMillis(1), deadline, false);
                    continue;
                }
            }
            if (hasClaimable || stats.active() > 0) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out draining " + topicName + ": " + stats);
                }
                wakeAll();
                sleepQuietly(10);
                continue;
            }

            Optional<VardeEngine.NextScheduledRun> nextOpt = primary.testHooks().nextScheduledRun(topicName);
            if (nextOpt.isEmpty()) {
                continue;
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out draining scheduled tasks on " + topicName + ": " + stats);
            }
            VardeEngine.NextScheduledRun next = nextOpt.get();
            Duration delta = Duration.between(next.dbNow(), next.nextRunAt());
            passTime(delta, delta.isNegative() ? Duration.ofMillis(1) : delta.plusMillis(1), deadline, true);
        }
    }

    /**
     * Lets {@code delta} pass for due work: moves the simulated clock by {@code clockStep} when one is attached,
     * otherwise sleeps about {@code delta} (at least 10 ms, at most until {@code deadline}) and wakes the workers,
     * running housekeeping first if {@code housekeeping}.
     */
    private void passTime(Duration delta, Duration clockStep, long deadline, boolean housekeeping) {
        Consumer<Duration> advancer = clockAdvancer;
        if (advancer != null) {
            moveClock(advancer, clockStep);
            return;
        }
        long sleepMs = Math.min(Math.max(10L, delta.toMillis() + 5L),
            Math.max(10L, (deadline - System.nanoTime()) / 1_000_000L));
        sleepQuietly(sleepMs);
        if (housekeeping) {
            runHousekeepingAll();
        }
        wakeAll();
    }

    /** Drains only {@code topic}, holding all other topics back in memory so downstream pushes remain queued. */
    public VardeAdmin.TopicStats drainOnly(Class<? extends TopicSpec<?>> topic) {
        return drainOnly(topicName(topic), DEFAULT_TIMEOUT);
    }

    /** Like {@link #drainOnly(Class)} with a custom real-time timeout. */
    public VardeAdmin.TopicStats drainOnly(Class<? extends TopicSpec<?>> topic, Duration timeout) {
        return drainOnly(topicName(topic), timeout);
    }

    /** Convenience overload of {@link #drainOnly(String)} for a bound {@link Topic} handle. */
    public VardeAdmin.TopicStats drainOnly(Topic<?> topic) {
        return drainOnly(Objects.requireNonNull(topic, "topic").name(), DEFAULT_TIMEOUT);
    }

    /** Convenience overload of {@link #drainOnly(String, Duration)} for a bound {@link Topic} handle. */
    public VardeAdmin.TopicStats drainOnly(Topic<?> topic, Duration timeout) {
        return drainOnly(Objects.requireNonNull(topic, "topic").name(), timeout);
    }

    /** Drains only the named topic, holding all other topics back in memory. */
    public VardeAdmin.TopicStats drainOnly(String topicName) {
        return drainOnly(topicName, DEFAULT_TIMEOUT);
    }

    /** Drains only the named topic within {@code timeout}, holding all other topics back in memory. */
    public VardeAdmin.TopicStats drainOnly(String topicName, Duration timeout) {
        Objects.requireNonNull(topicName, "topicName");
        long deadline = System.nanoTime() + timeout.toNanos();
        try (Hold _ = claimOnly(topicName, deadline, timeout)) {
            return drainUnheld(topicName, Duration.ofNanos(Math.max(1L, deadline - System.nanoTime())));
        }
    }

    /**
     * Holds back every topic's workers except {@code topic} in memory until the returned
     * {@link Hold} is closed. Downstream tasks pushed by {@code topic} stay queued for assertions.
     */
    public Hold claimOnly(Class<? extends TopicSpec<?>> topic) {
        return claimOnly(topicName(topic));
    }

    /** Convenience overload of {@link #claimOnly(String)} for a bound {@link Topic} handle. */
    public Hold claimOnly(Topic<?> topic) {
        return claimOnly(Objects.requireNonNull(topic, "topic").name());
    }

    /** Holds back every topic's workers except {@code topicName} in memory until closed. */
    public Hold claimOnly(String topicName) {
        return claimOnly(Objects.requireNonNull(topicName, "topicName"),
            System.nanoTime() + DEFAULT_TIMEOUT.toNanos(), DEFAULT_TIMEOUT);
    }

    /** Handle releasing a {@link #claimOnly(Class)} hold when closed. */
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

    private Hold claimOnly(String allowed, long deadline, Duration timeout) {
        Map<VardeEngine, @Nullable Predicate<String>> previous = new HashMap<>(engines.size() * 2);
        Hold hold = new Hold(() -> {
            for (VardeEngine engine : engines) {
                engine.testHooks().setTopicHold(previous.get(engine));
            }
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

    // ---------------------------------------------------------------------------------------------
    // At-least-once redelivery simulation
    // ---------------------------------------------------------------------------------------------

    /**
     * Simulates a pre-commit crash on every task's first completion on {@code topic}: the handler
     * runs, {@code CommitHook}s and staged pushes execute, then the completion transaction is rolled
     * back and the task is immediately redelivered uncounted so the second execution commits.
     */
    public void deliverTwice(Class<? extends TopicSpec<?>> topic) {
        deliverTwice(topicName(topic));
    }

    /** Convenience overload of {@link #deliverTwice(String)} for a bound {@link Topic} handle. */
    public void deliverTwice(Topic<?> topic) {
        deliverTwice(Objects.requireNonNull(topic, "topic").name());
    }

    /** Simulates a pre-commit crash on every task's first completion on the named topic. */
    public void deliverTwice(String topicName) {
        deliverTwiceTopics.add(Objects.requireNonNull(topicName, "topicName"));
        updateLoseCommitPredicate();
    }

    /** Stops delivering {@code topic}'s tasks twice; see {@link #deliverTwice(Class)}. */
    public void deliverOnce(Class<? extends TopicSpec<?>> topic) {
        deliverOnce(topicName(topic));
    }

    /** Convenience overload of {@link #deliverOnce(String)} for a bound {@link Topic} handle. */
    public void deliverOnce(Topic<?> topic) {
        deliverOnce(Objects.requireNonNull(topic, "topic").name());
    }

    /** Stops delivering the named topic's tasks twice. */
    public void deliverOnce(String topicName) {
        deliverTwiceTopics.remove(Objects.requireNonNull(topicName, "topicName"));
        updateLoseCommitPredicate();
    }

    private void updateLoseCommitPredicate() {
        BiPredicate<String, List<Long>> predicate = deliverTwiceTopics.isEmpty() ? null : this::shouldLoseCommit;
        for (VardeEngine engine : engines) {
            engine.testHooks().setLoseCommitPredicate(predicate);
        }
    }

    /**
     * Pushes task {@code identifier} on {@code topic}, crashes it just before its first commit and delivers it again, as
     * {@link #deliverTwice(Class)} does for one task: the handler runs twice with the same {@link Task#idempotencyKey()},
     * and only the second run's commit, {@code onCommit} hooks and pushes take effect. Then it drains the topic, so check
     * your own side effects afterwards, or use {@link #assertIdempotent(TaskDraft, Executable)}.
     *
     * @return the task, which succeeded
     * @throws AssertionError if the push was deduplicated or coalesced, the task never reached its commit, or it did not
     *     succeed in the end
     */
    public <T> VardeAdmin.TaskSummary runWithSimulatedCrashBeforeCommit(
        Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload
    ) {
        return runWithSimulatedCrashBeforeCommit(TaskDraft.of(topic, identifier, payload));
    }

    /** Like {@link #runWithSimulatedCrashBeforeCommit(Class, String, Object)}, for a draft with options of its own. */
    public <T> VardeAdmin.TaskSummary runWithSimulatedCrashBeforeCommit(TaskDraft<T> draft) {
        Objects.requireNonNull(draft, "draft");
        String topic = draft.topicName();
        boolean alreadyTwice = !deliverTwiceTopics.add(topic);
        updateLoseCommitPredicate();
        PushResult pushed;
        try {
            pushed = engines.getFirst().push(draft);
            if (pushed.status() != PushResult.Status.ENQUEUED) {
                throw new AssertionError("Task '" + draft.identifier() + "' on '" + topic + "' was " + pushed.status()
                    + " with a task that was there already, so it can't be checked for idempotency; push a new identifier");
            }
            drain(topic);
        } finally {
            if (!alreadyTwice) {
                deliverOnce(topic);
            }
        }
        VardeAdmin.TaskSummary task = task(topic, draft.identifier());
        if (!alreadyLostTaskIds.contains(pushed.taskId())) {
            throw new AssertionError("Task '" + draft.identifier() + "' on '" + topic + "' never reached its commit, so "
                + "no crash could be simulated; it is " + task.state()
                + (task.lastError() != null ? " (lastError=" + task.lastError() + ")" : ""));
        }
        return assertState(topic, draft.identifier(), "succeeded");
    }

    /**
     * Runs task {@code identifier} as {@link #runWithSimulatedCrashBeforeCommit(Class, String, Object)} does, and then
     * {@code check}, which should assert that the task's effects happened once, for example that one row was written or
     * one email sent. A failure of {@code check} says that the handler is not idempotent.
     *
     * {@snippet :
     * tester.assertIdempotent(ChargeHandler.class, "order-42", charge,
     *     () -> assertThat(payments.chargesFor("order-42")).hasSize(1));
     * }
     */
    public <T> VardeAdmin.TaskSummary assertIdempotent(
        Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload, Executable check
    ) {
        return assertIdempotent(TaskDraft.of(topic, identifier, payload), check);
    }

    /** Like {@link #assertIdempotent(Class, String, Object, Executable)}, for a draft with options of its own. */
    public <T> VardeAdmin.TaskSummary assertIdempotent(TaskDraft<T> draft, Executable check) {
        Objects.requireNonNull(check, "check");
        VardeAdmin.TaskSummary task = runWithSimulatedCrashBeforeCommit(draft);
        try {
            check.execute();
        } catch (Throwable failure) {
            AssertionError error = new AssertionError("Task '" + draft.identifier() + "' on '" + draft.topicName()
                + "' is not idempotent: after a crash just before its commit and a second delivery, " + failure.getMessage(),
                failure);
            throw error;
        }
        return task;
    }

    /**
     * Runs a task once for each place where its node could die, lets the node die there, and runs {@code check} after Varde
     * has run the task again. {@link CrashTest} says which places those are. Each run gets a number, to make a task and data
     * of its own from:
     *
     * {@snippet :
     * tester.assertSurvivesEveryCrash(
     *     run -> TaskDraft.of(ChargeHandler.class, "order-" + run, new Charge("order-" + run, 100)),
     *     run -> assertThat(payments.chargesFor("order-" + run)).hasSize(1));
     * }
     *
     * @throws AssertionError if the task does not survive a crash. It names the places
     */
    public <T> CrashReport assertSurvivesEveryCrash(IntFunction<TaskDraft<T>> draft, CrashTest.Step check) {
        return crashTest().assertTask(draft, check);
    }

    /** {@link #assertSurvivesEveryCrash} with settings, or for work that takes more than one task. */
    public CrashTest crashTest() {
        return new CrashTest(this);
    }

    /** Another number each time, for tests that do the same several times with data of their own. */
    public int nextRun() {
        return runs.incrementAndGet();
    }

    /**
     * Runs a part of a test while tasks are delivered twice, start late, lose their node and get errors from the database.
     * The test must pass all the same:
     *
     * {@snippet :
     * tester.withChaos(Chaos.seeded(42), () -> {
     *     orders.place("order-1");
     *     tester.drain(ChargeHandler.class);
     *     assertThat(payments.chargesFor("order-1")).hasSize(1);
     * });
     * }
     *
     * @return what was done to which tasks
     * @throws AssertionError if {@code test} throws anything. It has the seed and what was done to which tasks
     */
    public ChaosReport withChaos(Chaos chaos, Executable test) {
        ChaosProbe.State state = new ChaosProbe.State(Objects.requireNonNull(chaos, "chaos"));
        try {
            probed(node -> new ChaosProbe(state, node), Objects.requireNonNull(test, "test"));
        } catch (TestAbortedException e) {
            throw e;
        } catch (Throwable t) {
            throw new AssertionError(t.getMessage() + "\n\n" + state.report() + "\nTo repeat it, use Chaos.seeded(" + chaos.seed
                + "L) or -D" + Chaos.SEED_PROPERTY + "=" + chaos.seed, t);
        }
        return state.report();
    }

    void probed(Function<EngineTestHooks, TaskProbe> probe, Executable work) throws Throwable {
        if (!probing.compareAndSet(false, true)) {
            throw new IllegalStateException("A crash test or withChaos(...) is at work already, and one can't run in another");
        }
        JdbcObserver.begin();
        try {
            engines.forEach(engine -> engine.testHooks().setProbe(probe.apply(engine.testHooks())));
            work.execute();
        } finally {
            engines.forEach(engine -> engine.testHooks().setProbe(null));
            JdbcObserver.end();
            probing.set(false);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Push capture & assertions
    // ---------------------------------------------------------------------------------------------

    /** Every committed push captured so far across all topics, in commit order. */
    public List<CapturedPush<?>> captured() {
        return List.copyOf(captured);
    }

    /** Committed push drafts targeting {@code topic}, in commit order. */
    public <T> List<TaskDraft<T>> pushed(Class<? extends TopicSpec<T>> topic) {
        return pushedTo(topicName(topic));
    }

    /** Committed push drafts targeting {@code topic}, in commit order. */
    public <T> List<TaskDraft<T>> pushed(Topic<T> topic) {
        return pushedTo(Objects.requireNonNull(topic, "topic").name());
    }

    /** Committed push drafts targeting the named topic, in commit order. */
    public List<TaskDraft<?>> pushed(String topicName) {
        return List.copyOf(pushedTo(Objects.requireNonNull(topicName, "topicName")));
    }

    /** The drafts captured for {@code topicName}, typed as its payload, which every push to it had. */
    @SuppressWarnings("unchecked")
    private <T> List<TaskDraft<T>> pushedTo(String topicName) {
        List<TaskDraft<T>> out = new ArrayList<>();
        for (CapturedPush<?> c : captured) {
            if (c.topicName().equals(topicName)) {
                out.add((TaskDraft<T>) c.draft());
            }
        }
        return List.copyOf(out);
    }

    /** Committed payloads pushed to {@code topic}, in commit order. */
    public <T> List<@Nullable T> pushedPayloads(Class<? extends TopicSpec<T>> topic) {
        return payloads(pushed(topic));
    }

    /** Committed payloads pushed to {@code topic}, in commit order. */
    public <T> List<@Nullable T> pushedPayloads(Topic<T> topic) {
        return payloads(pushed(topic));
    }

    private static <T> List<@Nullable T> payloads(List<TaskDraft<T>> drafts) {
        List<@Nullable T> out = new ArrayList<>(drafts.size());
        for (TaskDraft<T> d : drafts) {
            out.add(d.payload());
        }
        return out;
    }

    /** Committed identifiers pushed to {@code topic}, in commit order. */
    public List<String> pushedIdentifiers(Class<? extends TopicSpec<?>> topic) {
        return pushedIdentifiers(topicName(topic));
    }

    /** Committed identifiers pushed to {@code topic}, in commit order. */
    public List<String> pushedIdentifiers(Topic<?> topic) {
        return pushedIdentifiers(Objects.requireNonNull(topic, "topic").name());
    }

    /** Committed identifiers pushed to the named topic, in commit order. */
    public List<String> pushedIdentifiers(String topicName) {
        return pushed(topicName).stream().map(TaskDraft::identifier).toList();
    }

    /** Asserts that exactly {@code expectedCount} committed pushes targeted {@code topic}. */
    public void assertPushed(Class<? extends TopicSpec<?>> topic, int expectedCount) {
        assertPushed(topicName(topic), expectedCount);
    }

    /** Asserts that exactly {@code expectedCount} committed pushes targeted {@code topic}. */
    public void assertPushed(Topic<?> topic, int expectedCount) {
        assertPushed(Objects.requireNonNull(topic, "topic").name(), expectedCount);
    }

    /** Asserts that exactly {@code expectedCount} committed pushes targeted the named topic. */
    public void assertPushed(String topicName, int expectedCount) {
        List<String> idents = pushedIdentifiers(topicName);
        if (idents.size() != expectedCount) {
            throw new AssertionError("Expected " + expectedCount + " committed push(es) to '" + topicName
                + "', but got " + idents.size() + (idents.isEmpty() ? "" : " (identifiers: " + idents + ")"));
        }
    }

    /** Asserts that no committed push targeted {@code topic}. */
    public void assertNothingPushed(Class<? extends TopicSpec<?>> topic) {
        assertPushed(topicName(topic), 0);
    }

    /** Asserts that no committed push targeted {@code topic}. */
    public void assertNothingPushed(Topic<?> topic) {
        assertPushed(Objects.requireNonNull(topic, "topic").name(), 0);
    }

    /** Asserts that no committed push targeted the named topic. */
    public void assertNothingPushed(String topicName) {
        assertPushed(topicName, 0);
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
     * had thrown it, without running the handler.
     */
    public VardeTester failNext(Class<? extends TopicSpec<?>> topic, int count, Throwable failure) {
        return failNext(topicName(topic), count, failure);
    }

    /** {@link #failNext(Class, int, Throwable)} with a generic injected failure. */
    public VardeTester failNext(Class<? extends TopicSpec<?>> topic, int count) {
        return failNext(topicName(topic), count);
    }

    /** Convenience overload of {@link #failNext(String, int, Throwable)} for a bound {@link Topic} handle. */
    public VardeTester failNext(Topic<?> topic, int count, Throwable failure) {
        return failNext(Objects.requireNonNull(topic, "topic").name(), count, failure);
    }

    /** Convenience overload of {@link #failNext(String, int)} for a bound {@link Topic} handle. */
    public VardeTester failNext(Topic<?> topic, int count) {
        return failNext(Objects.requireNonNull(topic, "topic").name(), count);
    }

    /** Fails the next {@code count} executions on the named topic with {@code failure}. */
    public VardeTester failNext(String topicName, int count, Throwable failure) {
        Objects.requireNonNull(topicName, "topicName");
        Objects.requireNonNull(failure, "failure");
        if (count < 0) {
            throw new IllegalArgumentException("count must be >= 0");
        }
        Queue<Throwable> queue = injectedFailures.computeIfAbsent(topicName, _ -> new ConcurrentLinkedQueue<>());
        for (int i = 0; i < count; i++) {
            queue.add(failure);
        }
        return this;
    }

    /** {@link #failNext(String, int, Throwable)} with a generic injected failure. */
    public VardeTester failNext(String topicName, int count) {
        return failNext(topicName, count, new IllegalStateException("failure injected by VardeTester.failNext"));
    }

    /** Injected failures not used yet on {@code topic}. */
    public int pendingInjectedFailures(Class<? extends TopicSpec<?>> topic) {
        return pendingInjectedFailures(topicName(topic));
    }

    /** Convenience overload of {@link #pendingInjectedFailures(String)} for a bound {@link Topic} handle. */
    public int pendingInjectedFailures(Topic<?> topic) {
        return pendingInjectedFailures(Objects.requireNonNull(topic, "topic").name());
    }

    /** Injected failures not used yet on the named topic. */
    public int pendingInjectedFailures(String topicName) {
        Queue<Throwable> queue = injectedFailures.get(Objects.requireNonNull(topicName, "topicName"));
        return queue == null ? 0 : queue.size();
    }

    /** {@link #step(Class, Duration)} with a 30 s timeout. */
    public int step(Class<? extends TopicSpec<?>> topic) {
        return step(topicName(topic), DEFAULT_TIMEOUT);
    }

    /** Claims and runs exactly one batch of ready tasks on {@code topic}, commits it, and returns claimed count. */
    public int step(Class<? extends TopicSpec<?>> topic, Duration timeout) {
        return step(topicName(topic), timeout);
    }

    /** Convenience overload of {@link #step(String)} for a bound {@link Topic} handle. */
    public int step(Topic<?> topic) {
        return step(Objects.requireNonNull(topic, "topic").name(), DEFAULT_TIMEOUT);
    }

    /** Convenience overload of {@link #step(String, Duration)} for a bound {@link Topic} handle. */
    public int step(Topic<?> topic, Duration timeout) {
        return step(Objects.requireNonNull(topic, "topic").name(), timeout);
    }

    /** {@link #step(String, Duration)} with a 30 s timeout. */
    public int step(String topicName) {
        return step(topicName, DEFAULT_TIMEOUT);
    }

    /**
     * Claims and runs exactly one batch of ready tasks on the named topic, commits it, and returns how
     * many tasks it claimed (0 when nothing was ready).
     */
    public int step(String name, Duration timeout) {
        Objects.requireNonNull(name, "topicName");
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
            if (runner.admin().topic(name).stats().ready() == 0) {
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

    /** The most recent task with this identifier on {@code topic}. */
    public VardeAdmin.TaskSummary task(Class<? extends TopicSpec<?>> topic, String identifier) {
        return task(topicName(topic), identifier);
    }

    /** Convenience overload of {@link #task(String, String)} for a bound {@link Topic} handle. */
    public VardeAdmin.TaskSummary task(Topic<?> topic, String identifier) {
        return task(Objects.requireNonNull(topic, "topic").name(), identifier);
    }

    /**
     * The most recent task with this identifier on the named topic, wherever it is now (queued, active,
     * dead-lettered or finished).
     *
     * @throws AssertionError if there is no such task
     */
    public VardeAdmin.TaskSummary task(String topicName, String identifier) {
        return findTask(topicName, identifier).orElseThrow(() -> new AssertionError(
            "No task '" + identifier + "' on topic '" + topicName + "'"));
    }

    /** Like {@link #task(Class, String)} but empty when there is no such task. */
    public Optional<VardeAdmin.TaskSummary> findTask(Class<? extends TopicSpec<?>> topic, String identifier) {
        return findTask(topicName(topic), identifier);
    }

    /** Convenience overload of {@link #findTask(String, String)} for a bound {@link Topic} handle. */
    public Optional<VardeAdmin.TaskSummary> findTask(Topic<?> topic, String identifier) {
        return findTask(Objects.requireNonNull(topic, "topic").name(), identifier);
    }

    /** Like {@link #task(String, String)} but empty when there is no such task. */
    public Optional<VardeAdmin.TaskSummary> findTask(String topicName, String identifier) {
        Objects.requireNonNull(topicName, "topicName");
        Objects.requireNonNull(identifier, "identifier");
        for (VardeAdmin.TaskSummary t : engines.getFirst().admin().searchByIdentifier(identifier, 1_000)) {
            if (t.topic().equals(topicName)) {
                return Optional.of(t);
            }
        }
        return Optional.empty();
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} succeeded. */
    public VardeAdmin.TaskSummary assertSucceeded(Class<? extends TopicSpec<?>> topic, String identifier) {
        return assertSucceeded(topicName(topic), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} succeeded. */
    public VardeAdmin.TaskSummary assertSucceeded(Topic<?> topic, String identifier) {
        return assertSucceeded(Objects.requireNonNull(topic, "topic").name(), identifier);
    }

    /** Asserts that the latest task {@code identifier} on the named topic succeeded. */
    public VardeAdmin.TaskSummary assertSucceeded(String topicName, String identifier) {
        return assertState(topicName, identifier, "succeeded");
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was dead-lettered. */
    public VardeAdmin.TaskSummary assertDeadLettered(Class<? extends TopicSpec<?>> topic, String identifier) {
        return assertDeadLettered(topicName(topic), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was dead-lettered. */
    public VardeAdmin.TaskSummary assertDeadLettered(Topic<?> topic, String identifier) {
        return assertDeadLettered(Objects.requireNonNull(topic, "topic").name(), identifier);
    }

    /** Asserts that the latest task {@code identifier} on the named topic was dead-lettered. */
    public VardeAdmin.TaskSummary assertDeadLettered(String topicName, String identifier) {
        return assertState(topicName, identifier, "dead_letter");
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was dead-lettered with a matching error. */
    public VardeAdmin.TaskSummary assertDeadLettered(Class<? extends TopicSpec<?>> topic, String identifier, Predicate<String> error) {
        return assertDeadLettered(topicName(topic), identifier, error);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was dead-lettered with a matching error. */
    public VardeAdmin.TaskSummary assertDeadLettered(Topic<?> topic, String identifier, Predicate<String> error) {
        return assertDeadLettered(Objects.requireNonNull(topic, "topic").name(), identifier, error);
    }

    /** Asserts that the latest task {@code identifier} on the named topic was dead-lettered with a matching error. */
    public VardeAdmin.TaskSummary assertDeadLettered(String topicName, String identifier, Predicate<String> error) {
        Objects.requireNonNull(error, "error");
        VardeAdmin.TaskSummary t = assertDeadLettered(topicName, identifier);
        String lastError = t.lastError();
        if (lastError == null || !error.test(lastError)) {
            throw new AssertionError("Task '" + identifier + "' on '" + topicName
                + "' was dead-lettered, but its error did not match: " + lastError);
        }
        return t;
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was filtered. */
    public VardeAdmin.TaskSummary assertFiltered(Class<? extends TopicSpec<?>> topic, String identifier) {
        return assertFiltered(topicName(topic), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was filtered. */
    public VardeAdmin.TaskSummary assertFiltered(Topic<?> topic, String identifier) {
        return assertFiltered(Objects.requireNonNull(topic, "topic").name(), identifier);
    }

    /** Asserts that the latest task {@code identifier} on the named topic was filtered. */
    public VardeAdmin.TaskSummary assertFiltered(String topicName, String identifier) {
        return assertState(topicName, identifier, "filtered");
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was filtered with this reason. */
    public VardeAdmin.TaskSummary assertFiltered(Class<? extends TopicSpec<?>> topic, String identifier, String reason) {
        return assertFiltered(topicName(topic), identifier, reason);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was filtered with {@code reason}. */
    public VardeAdmin.TaskSummary assertFiltered(Topic<?> topic, String identifier, String reason) {
        return assertFiltered(Objects.requireNonNull(topic, "topic").name(), identifier, reason);
    }

    /** Asserts that the latest task {@code identifier} on the named topic was filtered with {@code reason}. */
    public VardeAdmin.TaskSummary assertFiltered(String topicName, String identifier, String reason) {
        Objects.requireNonNull(reason, "reason");
        return assertReason(assertFiltered(topicName, identifier), topicName, identifier, "was filtered", reason);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was cancelled. */
    public VardeAdmin.TaskSummary assertCancelled(Class<? extends TopicSpec<?>> topic, String identifier) {
        return assertCancelled(topicName(topic), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was cancelled. */
    public VardeAdmin.TaskSummary assertCancelled(Topic<?> topic, String identifier) {
        return assertCancelled(Objects.requireNonNull(topic, "topic").name(), identifier);
    }

    /** Asserts that the latest task {@code identifier} on the named topic was cancelled. */
    public VardeAdmin.TaskSummary assertCancelled(String topicName, String identifier) {
        return assertState(topicName, identifier, "cancelled");
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} is suspended. */
    public VardeAdmin.TaskSummary assertSuspended(Class<? extends TopicSpec<?>> topic, String identifier) {
        return assertSuspended(topicName(topic), identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} is suspended. */
    public VardeAdmin.TaskSummary assertSuspended(Topic<?> topic, String identifier) {
        return assertSuspended(Objects.requireNonNull(topic, "topic").name(), identifier);
    }

    /** Asserts that the latest task {@code identifier} on the named topic is suspended. */
    public VardeAdmin.TaskSummary assertSuspended(String topicName, String identifier) {
        return assertState(topicName, identifier, "suspended");
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} is suspended with this reason. */
    public VardeAdmin.TaskSummary assertSuspended(Class<? extends TopicSpec<?>> topic, String identifier, String reason) {
        return assertSuspended(topicName(topic), identifier, reason);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} is suspended with {@code reason}. */
    public VardeAdmin.TaskSummary assertSuspended(Topic<?> topic, String identifier, String reason) {
        return assertSuspended(Objects.requireNonNull(topic, "topic").name(), identifier, reason);
    }

    /** Asserts that the latest task {@code identifier} on the named topic is suspended with {@code reason}. */
    public VardeAdmin.TaskSummary assertSuspended(String topicName, String identifier, String reason) {
        Objects.requireNonNull(reason, "reason");
        return assertReason(assertSuspended(topicName, identifier), topicName, identifier, "is suspended", reason);
    }

    /** Checks the reason a filtered or suspended task keeps as its last error; {@code state} says which it is. */
    private static VardeAdmin.TaskSummary assertReason(
        VardeAdmin.TaskSummary t, String topicName, String identifier, String state, String reason
    ) {
        if (!reason.equals(t.lastError())) {
            throw new AssertionError("Task '" + identifier + "' on '" + topicName
                + "' " + state + " with reason '" + t.lastError() + "', expected '" + reason + "'");
        }
        return t;
    }

    private VardeAdmin.TaskSummary assertState(String topicName, String identifier, String expected) {
        VardeAdmin.TaskSummary t = task(topicName, identifier);
        if (!expected.equals(t.state())) {
            throw new AssertionError("Expected task '" + identifier + "' on '" + topicName + "' to be " + expected
                + " but it is " + t.state() + " (failures=" + t.failures() + ", claims=" + t.claims()
                + (t.lastError() != null ? ", lastError=" + t.lastError() : "") + ")");
        }
        return t;
    }

    /** Asserts that no topic has dead-lettered tasks, listing the first few if any do. */
    public void assertNoDeadLetters() {
        VardeAdmin admin = engines.getFirst().admin();
        List<String> found = new ArrayList<>();
        for (VardeAdmin.TopicInfo info : admin.cluster().topics()) {
            collectDeadLetters(admin, info.name(), found);
        }
        if (!found.isEmpty()) {
            throw new AssertionError("Expected no dead letters, but found: " + found);
        }
    }

    /** Asserts that {@code topic} has no dead-lettered tasks. */
    public void assertNoDeadLetters(Class<? extends TopicSpec<?>> topic) {
        assertNoDeadLetters(topicName(topic));
    }

    /** Asserts that {@code topic} has no dead-lettered tasks. */
    public void assertNoDeadLetters(Topic<?> topic) {
        assertNoDeadLetters(Objects.requireNonNull(topic, "topic").name());
    }

    /** Asserts that the named topic has no dead-lettered tasks. */
    public void assertNoDeadLetters(String topicName) {
        List<String> found = new ArrayList<>();
        collectDeadLetters(engines.getFirst().admin(), Objects.requireNonNull(topicName, "topicName"), found);
        if (!found.isEmpty()) {
            throw new AssertionError("Expected no dead letters on '" + topicName + "', but found: " + found);
        }
    }

    private static void collectDeadLetters(VardeAdmin admin, String topic, List<String> out) {
        for (VardeAdmin.DeadLetterTask d : admin.topic(topic).deadLetters(10)) {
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
    public List<VardeAdmin.TaskSummary> lineage(Class<? extends TopicSpec<?>> topic, String identifier) {
        return lineage(task(topic, identifier).taskId());
    }

    /** Convenience overload for {@link #lineage(long)} starting from {@code identifier} on {@code topic}. */
    public List<VardeAdmin.TaskSummary> lineage(Topic<?> topic, String identifier) {
        return lineage(task(topic, identifier).taskId());
    }

    /** Convenience overload for {@link #lineage(long)} starting from {@code identifier} on the named topic. */
    public List<VardeAdmin.TaskSummary> lineage(String topicName, String identifier) {
        return lineage(task(topicName, identifier).taskId());
    }

    // ---------------------------------------------------------------------------------------------
    // Clock, manual processing, and reset
    // ---------------------------------------------------------------------------------------------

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

    /**
     * Moves the simulated DB clock to {@code target} (forward or backward), then runs housekeeping and wakes workers.
     *
     * @throws IllegalStateException if this tester has no movable clock attached
     */
    public void setClock(Instant target) {
        Objects.requireNonNull(target, "target");
        Duration delta = Duration.between(primaryEngine().testHooks().now(), target);
        if (!delta.isZero()) {
            advanceClock(delta);
        }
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
     * the clock jumps inside {@link #drain}), before due work is promoted.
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
     * Deletes every row of {@code tables}, plain names of tables in the engine's schema, in one transaction and in
     * the given order (children before parents). For reset hooks that wipe a companion module's own tables, such as
     * {@code varde-workflow}'s runs.
     */
    public VardeTester wipeTables(List<String> tables) {
        engines.getFirst().testHooks().deleteAllRowsForTests(List.copyOf(tables));
        return this;
    }

    /**
     * Registers a step {@link #reset()} runs after tasks are wiped, while workers still claim nothing, e.g. to
     * seed the first tasks of a module whose state the reset hooks wiped.
     */
    public VardeTester addAfterResetHook(Runnable hook) {
        afterResetHooks.add(Objects.requireNonNull(hook, "hook"));
        return this;
    }

    /**
     * Switches manual processing on or off. In manual mode every topic is held, so workers never pick
     * up tasks on their own: work only runs inside {@link #drain(Class)} (which then behaves like
     * {@link #drainOnly(Class)}), {@link #drainOnly(Class)} or an open {@link #claimOnly(Class)}
     * hold, and every topic is held again when those return.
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
     * Returns the engines and database to a clean state between tests without restarting anything.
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
            for (Runnable hook : afterResetHooks) {
                hook.run();
            }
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
            long activityBefore = totalActivity();
            runHousekeepingAll();
            wakeAll();
            // A worker that is woken before it is done looking for tasks starts over. Where that takes longer than the time
            // between two wake-ups it would never be idle, so that time doubles as long as nothing happens
            long activity = activityBefore;
            long pauseMs = 10;
            long nextWake = System.nanoTime();

            while (anyBusyUnheld(focusedTopic) || hasRunnableWork(admin, focusedTopic)) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out waiting for Varde to become idle"
                        + (focusedTopic != null ? " on topic " + focusedTopic : "") + " after " + timeout);
                }
                if (totalActivity() != activity) {
                    activity = totalActivity();
                    pauseMs = 10;
                }
                if (System.nanoTime() - nextWake >= 0) {
                    wakeAll();
                    nextWake = System.nanoTime() + pauseMs * 1_000_000;
                    pauseMs = Math.min(2 * pauseMs, 1_000);
                }
                sleepQuietly(10);
            }

            if (totalActivity() == activityBefore && !anyBusyUnheld(focusedTopic)) {
                return;
            }
        }
    }

    private boolean hasRunnableWork(VardeAdmin admin, @Nullable String focusedTopic) {
        if (focusedTopic != null) {
            if (isHeldEverywhere(focusedTopic) || isPaused(admin, focusedTopic)) {
                return false;
            }
            VardeAdmin.TopicStats stats = admin.topic(focusedTopic).stats();
            if (stats.active() > 0) {
                return true;
            }
            if (stats.ready() == 0) {
                return false;
            }
            if (!hasUnheldWorker(focusedTopic) && admin.cluster().nodes().stream()
                .noneMatch(node -> node.alive() && node.topics().contains(focusedTopic))) {
                throw new AssertionError("No running node handles topic " + focusedTopic + ", so its " + stats.ready()
                    + " ready task(s) would never run. Register a handler for it, or use assertPushed to check what was pushed.");
            }
            return hasClaimableOrClaimedWork(admin, focusedTopic);
        }
        for (VardeAdmin.TopicInfo info : admin.cluster().topics()) {
            if (info.paused() || !hasUnheldWorker(info.name())) {
                continue;
            }
            VardeAdmin.TopicStats stats = admin.topic(info.name()).stats();
            if (stats.active() > 0 || (stats.ready() > 0 && hasClaimableOrClaimedWork(admin, info.name()))) {
                return true;
            }
        }
        return false;
    }

    /** For a topic that had ready tasks a moment ago. */
    private boolean hasClaimableOrClaimedWork(VardeAdmin admin, String topicName) {
        return (!isDeferredEverywhere(topicName) && engines.getFirst().testHooks().hasClaimableReadyWork(topicName))
            // Nothing to claim may mean that a worker has just claimed it, and has not counted that yet
            || admin.topic(topicName).stats().active() > 0;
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
        for (VardeAdmin.TopicInfo info : admin.cluster().topics()) {
            if (info.name().equals(topicName)) {
                return info.paused();
            }
        }
        return false;
    }

    private boolean anyBusyUnheld(@Nullable String focusedTopic) {
        for (VardeEngine engine : engines) {
            if (engine.testHooks().hasBusyUnheldWorkers(focusedTopic)) {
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

    private long totalActivity() {
        long sum = 0;
        for (VardeEngine engine : engines) {
            sum += engine.testHooks().totalActivityCount();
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
