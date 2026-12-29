package io.github.khopland.varde.junit;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Predicate;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskExport;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.EngineTestHooks;
import io.github.khopland.varde.engine.TaskProbe;
import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.function.Executable;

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
 *       {@code CommitHook}s, and staged pushes) to prove idempotency under at-least-once delivery;
 *       {@link #assertIdempotent(TopicRef, String, Object, Executable)} does it for one task and checks its effects.</li>
 *   <li>{@link #assertSurvivesEveryCrash} crashes a task at every place where its node could die, and
 *       {@link #withChaos} runs a test with random duplicates, delays, lost leases and JDBC errors.</li>
 *   <li>{@link #pushed(TopicRef)}, {@link #assertPushed(TopicRef, int)}, and
 *       {@link #assertNothingPushed(TopicRef)} assert on committed pushes (direct and staged).</li>
 *   <li>{@link #step(TopicRef)} runs exactly one claimed batch; {@link #failNext} fails the next
 *       executions without touching the handler.</li>
 *   <li>{@link #assertSucceeded}, {@link #assertDeadLettered}, {@link #assertFiltered},
 *       {@link #assertNoDeadLetters()} and {@link #lineage(long)} assert on where tasks ended up.</li>
 *   <li>{@link #advanceClock(Duration)} moves the simulated DB clock when one is attached;
 *       {@link #onClockMove} keeps add-ons such as recurring schedules in step.</li>
 *   <li>{@link #reset()} quiesces workers and wipes queued, dead-lettered and completed tasks, pauses, limits set
 *       by hand, captured pushes, {@code deliverTwice} state and the clock offset, so one engine can serve many tests.</li>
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

    /** Handle releasing a {@link #claimOnly(TopicRef)} hold when closed. */
    public static final class Hold implements AutoCloseable {
        private final Runnable release;
        private boolean closed;

        Hold(Runnable release) {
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

    private final List<VardeEngine> engines;
    private final TesterDrainer drainer;
    private final TesterAssertions assertions;
    private final TesterFaults faults;
    private final List<Runnable> resetHooks = new CopyOnWriteArrayList<>();
    private final List<Runnable> afterResetHooks = new CopyOnWriteArrayList<>();
    private final AtomicBoolean closed = new AtomicBoolean();

    private VardeTester(
        List<VardeEngine> engines,
        @Nullable Consumer<Duration> clockAdvancer,
        @Nullable Runnable clockResetter
    ) {
        if (engines.isEmpty()) {
            throw new IllegalArgumentException("VardeTester requires at least one Varde engine");
        }
        this.engines = List.copyOf(engines);
        this.drainer = new TesterDrainer(this.engines, clockAdvancer, clockResetter);
        this.assertions = new TesterAssertions(this.engines);
        this.faults = new TesterFaults(this.engines);
        this.assertions.attach();
        this.faults.attach();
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
        assertions.detach();
        faults.detach();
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

    private static String topicName(TopicRef<?> topic) {
        return Objects.requireNonNull(topic, "topic").name();
    }

    VardeEngine primaryEngine() {
        return engines.getFirst();
    }

    VardeAdmin admin() {
        return engines.getFirst().admin();
    }

    void probed(Function<EngineTestHooks, TaskProbe> probe, Executable work) throws Throwable {
        faults.probed(probe, work);
    }

    // ---------------------------------------------------------------------------------------------
    // Draining, isolation, and stepping
    // ---------------------------------------------------------------------------------------------

    /** Waits up to 30 s until no unheld topic with local workers has ready or active tasks. */
    public void awaitIdle() {
        awaitIdle(DEFAULT_TIMEOUT);
    }

    /** Waits until no unheld topic with local workers has ready or active tasks and all workers are quiet. */
    public void awaitIdle(Duration timeout) {
        drainer.awaitIdle(timeout);
    }

    /**
     * Runs until nothing runnable remains on {@code topic}, advancing the simulated DB clock past
     * delays and retry backoffs when attached to {@link VardeExtension}. Dead letters, paused
     * topics and tasks that {@link io.github.khopland.varde.Decision#waitFor wait for a signal} stay as they are: signal the
     * task, or {@link #advanceClock} past its timeout.
     */
    public VardeAdmin.TopicStats drain(TopicRef<?> topic) {
        return drain(topicName(topic), DEFAULT_TIMEOUT);
    }

    /** Like {@link #drain(TopicRef)} with a custom real-time timeout. */
    public VardeAdmin.TopicStats drain(TopicRef<?> topic, Duration timeout) {
        return drain(topicName(topic), timeout);
    }

    /** Drains the named topic until nothing runnable remains. */
    public VardeAdmin.TopicStats drain(String topicName) {
        return drain(topicName, DEFAULT_TIMEOUT);
    }

    /** Drains the named topic until nothing runnable remains, within {@code timeout}. */
    public VardeAdmin.TopicStats drain(String topicName, Duration timeout) {
        return drainer.drain(topicName, timeout);
    }

    /** Drains only {@code topic}, holding all other topics back in memory so downstream pushes remain queued. */
    public VardeAdmin.TopicStats drainOnly(TopicRef<?> topic) {
        return drainOnly(topicName(topic), DEFAULT_TIMEOUT);
    }

    /** Like {@link #drainOnly(TopicRef)} with a custom real-time timeout. */
    public VardeAdmin.TopicStats drainOnly(TopicRef<?> topic, Duration timeout) {
        return drainOnly(topicName(topic), timeout);
    }

    /** Drains only the named topic, holding all other topics back in memory. */
    public VardeAdmin.TopicStats drainOnly(String topicName) {
        return drainOnly(topicName, DEFAULT_TIMEOUT);
    }

    /** Drains only the named topic within {@code timeout}, holding all other topics back in memory. */
    public VardeAdmin.TopicStats drainOnly(String topicName, Duration timeout) {
        return drainer.drainOnly(topicName, timeout);
    }

    /**
     * Holds back every topic's workers except {@code topic} in memory until the returned
     * {@link Hold} is closed. Downstream tasks pushed by {@code topic} stay queued for assertions.
     */
    public Hold claimOnly(TopicRef<?> topic) {
        return claimOnly(topicName(topic));
    }

    /** Holds back every topic's workers except {@code topicName} in memory until closed. */
    public Hold claimOnly(String topicName) {
        return drainer.claimOnly(topicName, DEFAULT_TIMEOUT);
    }

    /** {@link #step(TopicRef, Duration)} with a 30 s timeout. */
    public int step(TopicRef<?> topic) {
        return step(topicName(topic), DEFAULT_TIMEOUT);
    }

    /** Claims and runs exactly one batch of ready tasks on {@code topic}, commits it, and returns claimed count. */
    public int step(TopicRef<?> topic, Duration timeout) {
        return step(topicName(topic), timeout);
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
        return drainer.step(name, timeout);
    }

    // ---------------------------------------------------------------------------------------------
    // Fault injection, redelivery, crash testing, and chaos
    // ---------------------------------------------------------------------------------------------

    /**
     * Simulates a pre-commit crash on every task's first completion on {@code topic}: the handler
     * runs, {@code CommitHook}s and staged pushes execute, then the completion transaction is rolled
     * back and the task is immediately redelivered uncounted so the second execution commits.
     */
    public void deliverTwice(TopicRef<?> topic) {
        deliverTwice(topicName(topic));
    }

    /** Simulates a pre-commit crash on every task's first completion on the named topic. */
    public void deliverTwice(String topicName) {
        faults.deliverTwice(topicName);
    }

    /** Stops delivering {@code topic}'s tasks twice; see {@link #deliverTwice(TopicRef)}. */
    public void deliverOnce(TopicRef<?> topic) {
        deliverOnce(topicName(topic));
    }

    /** Stops delivering the named topic's tasks twice. */
    public void deliverOnce(String topicName) {
        faults.deliverOnce(topicName);
    }

    /**
     * Pushes task {@code identifier} on {@code topic}, crashes it just before its first commit and delivers it again, as
     * {@link #deliverTwice(TopicRef)} does for one task: the handler runs twice with the same {@link Task#idempotencyKey()},
     * and only the second run's commit, {@code onCommit} hooks and pushes take effect. Then it drains the topic, so check
     * your own side effects afterwards, or use {@link #assertIdempotent(TaskDraft, Executable)}.
     *
     * @return the task, which succeeded
     * @throws AssertionError if the push was deduplicated or coalesced, the task never reached its commit, or it did not
     *     succeed in the end
     */
    public <T> VardeAdmin.TaskSummary runWithSimulatedCrashBeforeCommit(
        TopicRef<T> topic, String identifier, @Nullable T payload
    ) {
        return runWithSimulatedCrashBeforeCommit(TaskDraft.of(topic, identifier, payload));
    }

    /** Like {@link #runWithSimulatedCrashBeforeCommit(TopicRef, String, Object)}, for a draft with options of its own. */
    public <T> VardeAdmin.TaskSummary runWithSimulatedCrashBeforeCommit(TaskDraft<T> draft) {
        return faults.runWithSimulatedCrashBeforeCommit(this, assertions, draft);
    }

    /**
     * Runs task {@code identifier} as {@link #runWithSimulatedCrashBeforeCommit(TopicRef, String, Object)} does, and then
     * {@code check}, which should assert that the task's effects happened once, for example that one row was written or
     * one email sent. A failure of {@code check} says that the handler is not idempotent.
     *
     * {@snippet :
     * tester.assertIdempotent(CHARGES, "order-42", charge,
     *     () -> assertThat(payments.chargesFor("order-42")).hasSize(1));
     * }
     */
    public <T> VardeAdmin.TaskSummary assertIdempotent(
        TopicRef<T> topic, String identifier, @Nullable T payload, Executable check
    ) {
        return assertIdempotent(TaskDraft.of(topic, identifier, payload), check);
    }

    /** Like {@link #assertIdempotent(TopicRef, String, Object, Executable)}, for a draft with options of its own. */
    public <T> VardeAdmin.TaskSummary assertIdempotent(TaskDraft<T> draft, Executable check) {
        return faults.assertIdempotent(this, assertions, draft, check);
    }

    /**
     * Runs a task once for each place where its node could die, lets the node die there, and runs {@code check} after Varde
     * has run the task again. {@link CrashTest} says which places those are. Each run gets a number, to make a task and data
     * of its own from:
     *
     * {@snippet :
     * tester.assertSurvivesEveryCrash(
     *     run -> TaskDraft.of(CHARGES, "order-" + run, new Charge("order-" + run, 100)),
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
        return faults.nextRun();
    }

    /**
     * Runs a part of a test while tasks are delivered twice, start late, lose their node and get errors from the database.
     * The test must pass all the same:
     *
     * {@snippet :
     * tester.withChaos(Chaos.seeded(42), () -> {
     *     orders.place("order-1");
     *     tester.drain(CHARGES);
     *     assertThat(payments.chargesFor("order-1")).hasSize(1);
     * });
     * }
     *
     * @return what was done to which tasks
     * @throws AssertionError if {@code test} throws anything. It has the seed and what was done to which tasks
     */
    public ChaosReport withChaos(Chaos chaos, Executable test) {
        return faults.withChaos(chaos, test);
    }

    /**
     * Fails the next {@code count} executions on {@code topic} with {@code failure}, as if the handler
     * had thrown it, without running the handler.
     */
    public VardeTester failNext(TopicRef<?> topic, int count, Throwable failure) {
        return failNext(topicName(topic), count, failure);
    }

    /** {@link #failNext(TopicRef, int, Throwable)} with a generic injected failure. */
    public VardeTester failNext(TopicRef<?> topic, int count) {
        return failNext(topicName(topic), count);
    }

    /** Fails the next {@code count} executions on the named topic with {@code failure}. */
    public VardeTester failNext(String topicName, int count, Throwable failure) {
        faults.failNext(topicName, count, failure);
        return this;
    }

    /** {@link #failNext(String, int, Throwable)} with a generic injected failure. */
    public VardeTester failNext(String topicName, int count) {
        return failNext(topicName, count, new IllegalStateException("failure injected by VardeTester.failNext"));
    }

    /** Injected failures not used yet on {@code topic}. */
    public int pendingInjectedFailures(TopicRef<?> topic) {
        return pendingInjectedFailures(topicName(topic));
    }

    /** Injected failures not used yet on the named topic. */
    public int pendingInjectedFailures(String topicName) {
        return faults.pendingInjectedFailures(topicName);
    }

    // ---------------------------------------------------------------------------------------------
    // Repro bundle seeding
    // ---------------------------------------------------------------------------------------------

    /**
     * Seeds a task exported via {@link VardeAdmin#exportTask(long)} directly into this test database's queue,
     * preserving payload, headers, {@code cursor}, saved {@code once} results, {@code signals},
     * {@code idempotencyKey}, {@code scheduledFor}, and {@code batchSummary}.
     *
     * <p>Drain the topic afterwards or run it inside {@link #crashTest()} ({@code crashTest().assertScenario(...)})
     * to verify crash safety against embedded Postgres.
     *
     * @return the newly assigned task id in this test database
     */
    public long seedExport(TaskExport export) {
        return primaryEngine().testHooks().seedExportedTask(Objects.requireNonNull(export, "export"));
    }

    /** Parses exported JSON and seeds the task; see {@link #seedExport(TaskExport)}. */
    public long seedExport(String json) {
        return seedExport(TaskExport.fromJson(json));
    }

    /** Reads an exported JSON file and seeds the task; see {@link #seedExport(TaskExport)}. */
    public long seedExport(Path file) throws IOException {
        return seedExport(TaskExport.fromFile(file));
    }

    // ---------------------------------------------------------------------------------------------
    // Push capture & assertions
    // ---------------------------------------------------------------------------------------------

    /** Every committed push captured so far across all topics, in commit order. */
    public List<CapturedPush<?>> captured() {
        return assertions.captured();
    }

    /** Committed push drafts targeting {@code topic}, in commit order. */
    public <T> List<TaskDraft<T>> pushed(TopicRef<T> topic) {
        return assertions.pushedTo(topicName(topic));
    }

    /** Committed push drafts targeting the named topic, in commit order. */
    public List<TaskDraft<?>> pushed(String topicName) {
        return List.copyOf(assertions.pushedTo(topicName));
    }

    /** Committed payloads pushed to {@code topic}, in commit order. */
    public <T> List<@Nullable T> pushedPayloads(TopicRef<T> topic) {
        return assertions.pushedPayloads(topicName(topic));
    }

    /** Committed identifiers pushed to {@code topic}, in commit order. */
    public List<String> pushedIdentifiers(TopicRef<?> topic) {
        return pushedIdentifiers(topicName(topic));
    }

    /** Committed identifiers pushed to the named topic, in commit order. */
    public List<String> pushedIdentifiers(String topicName) {
        return assertions.pushedIdentifiers(topicName);
    }

    /** Asserts that exactly {@code expectedCount} committed pushes targeted {@code topic}. */
    public void assertPushed(TopicRef<?> topic, int expectedCount) {
        assertPushed(topicName(topic), expectedCount);
    }

    /** Asserts that exactly {@code expectedCount} committed pushes targeted the named topic. */
    public void assertPushed(String topicName, int expectedCount) {
        assertions.assertPushed(topicName, expectedCount);
    }

    /** Asserts that no committed push targeted {@code topic}. */
    public void assertNothingPushed(TopicRef<?> topic) {
        assertPushed(topicName(topic), 0);
    }

    /** Asserts that no committed push targeted the named topic. */
    public void assertNothingPushed(String topicName) {
        assertPushed(topicName, 0);
    }

    /** Clears all captured push records. */
    public void clearCaptured() {
        assertions.clearCaptured();
    }

    // ---------------------------------------------------------------------------------------------
    // Outcome and lineage assertions
    // ---------------------------------------------------------------------------------------------

    /** The most recent task with this identifier on {@code topic}. */
    public VardeAdmin.TaskSummary task(TopicRef<?> topic, String identifier) {
        return task(topicName(topic), identifier);
    }

    /**
     * The most recent task with this identifier on the named topic, wherever it is now (queued, active,
     * dead-lettered or finished).
     *
     * @throws AssertionError if there is no such task
     */
    public VardeAdmin.TaskSummary task(String topicName, String identifier) {
        return assertions.task(topicName, identifier);
    }

    /** Like {@link #task(TopicRef, String)} but empty when there is no such task. */
    public Optional<VardeAdmin.TaskSummary> findTask(TopicRef<?> topic, String identifier) {
        return findTask(topicName(topic), identifier);
    }

    /** Like {@link #task(String, String)} but empty when there is no such task. */
    public Optional<VardeAdmin.TaskSummary> findTask(String topicName, String identifier) {
        return assertions.findTask(topicName, identifier);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} succeeded. */
    public VardeAdmin.TaskSummary assertSucceeded(TopicRef<?> topic, String identifier) {
        return assertSucceeded(topicName(topic), identifier);
    }

    /** Asserts that the latest task {@code identifier} on the named topic succeeded. */
    public VardeAdmin.TaskSummary assertSucceeded(String topicName, String identifier) {
        return assertions.assertState(topicName, identifier, "succeeded");
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was dead-lettered. */
    public VardeAdmin.TaskSummary assertDeadLettered(TopicRef<?> topic, String identifier) {
        return assertDeadLettered(topicName(topic), identifier);
    }

    /** Asserts that the latest task {@code identifier} on the named topic was dead-lettered. */
    public VardeAdmin.TaskSummary assertDeadLettered(String topicName, String identifier) {
        return assertions.assertState(topicName, identifier, "dead_letter");
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was dead-lettered with a matching error. */
    public VardeAdmin.TaskSummary assertDeadLettered(TopicRef<?> topic, String identifier, Predicate<String> error) {
        return assertDeadLettered(topicName(topic), identifier, error);
    }

    /** Asserts that the latest task {@code identifier} on the named topic was dead-lettered with a matching error. */
    public VardeAdmin.TaskSummary assertDeadLettered(String topicName, String identifier, Predicate<String> error) {
        return assertions.assertDeadLettered(topicName, identifier, error);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was filtered. */
    public VardeAdmin.TaskSummary assertFiltered(TopicRef<?> topic, String identifier) {
        return assertFiltered(topicName(topic), identifier);
    }

    /** Asserts that the latest task {@code identifier} on the named topic was filtered. */
    public VardeAdmin.TaskSummary assertFiltered(String topicName, String identifier) {
        return assertions.assertState(topicName, identifier, "filtered");
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was filtered with this reason. */
    public VardeAdmin.TaskSummary assertFiltered(TopicRef<?> topic, String identifier, String reason) {
        return assertFiltered(topicName(topic), identifier, reason);
    }

    /** Asserts that the latest task {@code identifier} on the named topic was filtered with {@code reason}. */
    public VardeAdmin.TaskSummary assertFiltered(String topicName, String identifier, String reason) {
        return assertions.assertFiltered(topicName, identifier, reason);
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} was cancelled. */
    public VardeAdmin.TaskSummary assertCancelled(TopicRef<?> topic, String identifier) {
        return assertCancelled(topicName(topic), identifier);
    }

    /** Asserts that the latest task {@code identifier} on the named topic was cancelled. */
    public VardeAdmin.TaskSummary assertCancelled(String topicName, String identifier) {
        return assertions.assertState(topicName, identifier, "cancelled");
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} is suspended. */
    public VardeAdmin.TaskSummary assertSuspended(TopicRef<?> topic, String identifier) {
        return assertSuspended(topicName(topic), identifier);
    }

    /** Asserts that the latest task {@code identifier} on the named topic is suspended. */
    public VardeAdmin.TaskSummary assertSuspended(String topicName, String identifier) {
        return assertions.assertState(topicName, identifier, "suspended");
    }

    /** Asserts that the latest task {@code identifier} on {@code topic} is suspended with this reason. */
    public VardeAdmin.TaskSummary assertSuspended(TopicRef<?> topic, String identifier, String reason) {
        return assertSuspended(topicName(topic), identifier, reason);
    }

    /** Asserts that the latest task {@code identifier} on the named topic is suspended with {@code reason}. */
    public VardeAdmin.TaskSummary assertSuspended(String topicName, String identifier, String reason) {
        return assertions.assertSuspended(topicName, identifier, reason);
    }

    /** Asserts that no topic has dead-lettered tasks, listing the first few if any do. */
    public void assertNoDeadLetters() {
        assertions.assertNoDeadLetters();
    }

    /** Asserts that {@code topic} has no dead-lettered tasks. */
    public void assertNoDeadLetters(TopicRef<?> topic) {
        assertNoDeadLetters(topicName(topic));
    }

    /** Asserts that the named topic has no dead-lettered tasks. */
    public void assertNoDeadLetters(String topicName) {
        assertions.assertNoDeadLetters(topicName);
    }

    /**
     * The task {@code rootTaskId} and every task pushed from it, directly or further down
     * ({@link Task#push} records the root), in id order, with their current state. Use it to assert
     * on a multi-hop task tree. Tasks whose body retention already dropped are missing.
     */
    public List<VardeAdmin.TaskSummary> lineage(long rootTaskId) {
        return assertions.lineage(rootTaskId);
    }

    /** Convenience overload for {@link #lineage(long)} starting from the latest task {@code identifier} on {@code topic}. */
    public List<VardeAdmin.TaskSummary> lineage(TopicRef<?> topic, String identifier) {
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
        drainer.advanceClock(delta);
    }

    /**
     * Runs {@code listener} every time this tester moves the simulated clock ({@link #advanceClock} and
     * the clock jumps inside {@link #drain}), before due work is promoted.
     */
    public VardeTester onClockMove(Runnable listener) {
        drainer.onClockMove(listener);
        return this;
    }

    /** True when {@link #advanceClock(Duration)} can move the simulated DB clock. */
    public boolean hasMovableClock() {
        return drainer.hasMovableClock();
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
     * Registers a step {@link #reset()} runs after tasks are wiped, while workers still claim nothing, e.g. to
     * seed the first tasks of a module whose state the reset hooks wiped.
     */
    public VardeTester addAfterResetHook(Runnable hook) {
        afterResetHooks.add(Objects.requireNonNull(hook, "hook"));
        return this;
    }

    /**
     * Switches manual processing on or off. In manual mode every topic is held, so workers never pick
     * up tasks on their own: work only runs inside {@link #drain(TopicRef)} (which then behaves like
     * {@link #drainOnly(TopicRef)}), {@link #drainOnly(TopicRef)} or an open {@link #claimOnly(TopicRef)}
     * hold, and every topic is held again when those return.
     */
    public VardeTester setManualProcessing(boolean enabled) {
        drainer.setManualProcessing(enabled, DEFAULT_TIMEOUT);
        return this;
    }

    /** True when workers only run inside {@code drain}, {@code drainOnly} or a {@code claimOnly} hold. */
    public boolean isManualProcessing() {
        return drainer.isManualProcessing();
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
        faults.clearBeforeReset();
        drainer.holdAll();
        try {
            drainer.waitUntilQuiescent(deadline, timeout);
            drainer.resetClock();
            for (Runnable hook : resetHooks) {
                hook.run();
            }
            engines.getFirst().testHooks().purgeTaskStateForTests();
            engines.forEach(engine -> engine.testHooks().followTopics());
            faults.clearAlreadyLost();
            for (Runnable hook : afterResetHooks) {
                hook.run();
            }
            assertions.clearCaptured();
        } finally {
            drainer.restoreBaseHold();
        }
    }
}
