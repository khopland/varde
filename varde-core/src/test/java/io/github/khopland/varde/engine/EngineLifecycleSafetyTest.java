package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TopicExtension;

import com.zaxxer.hikari.HikariDataSource;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Starting, staying alive and shutting down: the self-fencing limit at the shortest allowed lease, completions
 * that race with a graceful drain, claim gate permits of released tasks, concurrent {@code close()} calls, forced
 * shutdown, what a failed {@code start()} leaves behind, and nodes that start together.
 */
class EngineLifecycleSafetyTest {

    private static HikariDataSource ds;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(12);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    // -----------------------------------------------------------------------
    // Self-fencing limit
    // -----------------------------------------------------------------------

    @Test
    void silenceLimitLeavesRoomAboveTheIntervalAndBelowTheLease() {
        // The shortest allowed lease: half an interval of slack on both sides
        assertThat(limit(Duration.ofSeconds(1), Duration.ofSeconds(2))).isEqualTo(Duration.ofMillis(1500));
        // From three intervals up the margin is an interval or a quarter of the lease, whichever is longer
        assertThat(limit(Duration.ofSeconds(10), Duration.ofSeconds(30))).isEqualTo(Duration.ofSeconds(20));
        assertThat(limit(Duration.ofSeconds(5), Duration.ofSeconds(30))).isEqualTo(Duration.ofMillis(22_500));
        for (int tenths = 20; tenths <= 100; tenths++) {
            Duration lease = Duration.ofMillis(100L * tenths);
            assertThat(limit(Duration.ofSeconds(1), lease))
                .isGreaterThanOrEqualTo(Duration.ofMillis(1500))
                .isLessThan(lease);
        }
    }

    private static Duration limit(Duration interval, Duration lease) {
        return Duration.ofNanos(NodeLease.maxSilentNanos(interval, lease));
    }

    @Test
    void healthyNodeWithTheShortestAllowedLeaseNeverFencesItself() throws Exception {
        JdbcProbe slow = new JdbcProbe();
        AtomicInteger ticks = new AtomicInteger();
        slow.before = _ -> {
            ticks.incrementAndGet();
            Thread.sleep(50);
        };
        try (Varde varde = builder("life-lease")
            .heartbeatInterval(Duration.ofSeconds(1))
            .nodeLease(Duration.ofSeconds(2))
            .heartbeatDataSource(slow.wrap(ds))
            .internalTopic(InternalTopic.of("life-lease", String.class, options(Ordering.FIFO, 1), _ -> Decision.success()))
            .build()) {
            varde.start();
            long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(3_600);
            while (System.nanoTime() < until) {
                assertThat(engine(varde).lease.isFenced()).isFalse();
                Thread.sleep(20);
            }
            assertThat(ticks.get()).as("one tick per interval").isGreaterThanOrEqualTo(3);
            assertThat(varde.health().status()).isEqualTo(VardeHealth.Status.UP);
        }
    }

    @Test
    void heartbeatsGoOnAfterAnErrorInTheDataSource() throws Exception {
        JdbcProbe probe = new JdbcProbe();
        AtomicBoolean started = new AtomicBoolean();
        probe.before = _ -> {
            if (started.getAndSet(false)) {
                throw new NoClassDefFoundError("com/example/Missing");
            }
        };
        List<Boolean> beats = new CopyOnWriteArrayList<>();
        try (Varde varde = builder("life-error")
            .heartbeatInterval(Duration.ofMillis(100))
            .heartbeatDataSource(probe.wrap(ds))
            .observer(new VardeObserver() {
                @Override
                public void onHeartbeat(boolean alive, Duration duration) {
                    beats.add(alive);
                }
            })
            .build()) {
            varde.start();
            started.set(true);
            await(() -> beats.contains(false) && beats.getLast());
            assertThat(varde.health().status()).isEqualTo(VardeHealth.Status.UP);
        }
    }

    // -----------------------------------------------------------------------
    // Graceful drain
    // -----------------------------------------------------------------------

    @ParameterizedTest(name = "{0}, batch of {1}")
    @CsvSource({ "FIFO, 1", "FIFO, 3", "SINGULAR, 1", "SINGULAR, 3" })
    void tasksThatRanAreCompletedWhenDrainingInterruptsCompleteAndClaim(Ordering ordering, int batch) throws Exception {
        String topic = "life-drain-" + ordering.name().toLowerCase(java.util.Locale.ROOT) + "-" + batch;
        TopicOptions options = options(ordering, batch);
        List<Long> first = TestDb.seed(ds, topic, options, keys(batch));

        AtomicInteger handled = new AtomicInteger();
        AtomicReference<Varde> ref = new AtomicReference<>();
        AtomicReference<Thread> closer = new AtomicReference<>();
        JdbcProbe probe = new JdbcProbe();
        probe.before = sql -> {
            if (isCompleteAndClaim(sql) && closer.compareAndSet(null, new Thread(ref.get()::close, "closer"))) {
                // The statement hits a transient error just as shutdown starts: its retry is refused
                closer.get().start();
                await(() -> engine(ref.get()).lifecycle.draining);
                throw new SQLTransientConnectionException("connection reset", "08006");
            }
        };
        Varde varde = builder(probe.wrap(ds), "life-drain")
            .internalTopic(InternalTopic.of(topic, String.class, options, _ -> {
                handled.incrementAndGet();
                return Decision.success();
            }))
            .build();
        ref.set(varde);
        varde.start();

        // Published before it is started, and a thread that has not started cannot be joined
        await(() -> closer.get() != null && closer.get().getState() != Thread.State.NEW);
        closer.get().join(Duration.ofSeconds(20));
        assertThat(closer.get().isAlive()).isFalse();

        assertThat(handled).hasValue(batch);
        for (long id : first) {
            assertThat(query("SELECT count(*) FROM varde.run_queue WHERE task_id = " + id))
                .as("task %d ran, so it must not run again", id).isZero();
        }
    }

    @Test
    void releasingPrefetchedTasksOnDrainReturnsTheirGatePermits() throws Exception {
        String topic = "life-gate";
        TopicOptions options = options(Ordering.FIFO, 3);
        TestDb.seed(ds, topic, options, keys(9));

        CountingGate gate = new CountingGate();
        AtomicReference<Varde> ref = new AtomicReference<>();
        AtomicReference<Thread> closer = new AtomicReference<>();
        JdbcProbe probe = new JdbcProbe();
        probe.after = sql -> {
            if (isCompleteAndClaim(sql) && closer.compareAndSet(null, new Thread(ref.get()::close, "closer"))) {
                // The next batch is claimed, but shutdown starts before the worker runs it
                closer.get().start();
                await(() -> engine(ref.get()).lifecycle.draining);
            }
        };
        AtomicInteger handled = new AtomicInteger();
        Varde varde = builder(probe.wrap(ds), "life-gate")
            .extension(gateExtension(gate))
            .internalTopic(InternalTopic.of(topic, String.class, options, _ -> {
                handled.incrementAndGet();
                return Decision.success();
            }))
            .build();
        ref.set(varde);
        varde.start();

        // Published before it is started, and a thread that has not started cannot be joined
        await(() -> closer.get() != null && closer.get().getState() != Thread.State.NEW);
        closer.get().join(Duration.ofSeconds(20));
        assertThat(closer.get().isAlive()).isFalse();

        assertThat(handled).hasValue(3);
        // Fewer than a whole batch when some of the first were not committed with the others
        assertThat(gate.claimed).as("a batch and what was prefetched").hasValueBetween(4, 6);
        assertThat(gate.finished).as("every claimed task gives its permit back").hasValue(gate.claimed.get());
        assertThat(query("SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id"
            + " WHERE t.name = 'life-gate' AND q.stage = 0 AND q.node_id IS NULL")).isEqualTo(6);
    }

    @Test
    void everyConcurrentCloseWaitsForTheShutdown() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Varde varde = builder("life-close")
            .internalTopic(InternalTopic.of("life-close", String.class, options(Ordering.FIFO, 1), _ -> {
                running.countDown();
                release.await();
                return Decision.success();
            }))
            .build();
        varde.start();
        long id = push(varde, "life-close", "k");
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();

        AtomicInteger closedTooEarly = new AtomicInteger();
        List<Thread> closers = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            closers.add(Thread.ofPlatform().start(() -> {
                varde.close();
                if (!engine(varde).closed || release.getCount() > 0) {
                    closedTooEarly.incrementAndGet();
                }
            }));
        }
        await(() -> engine(varde).lifecycle.draining);
        Thread.sleep(200);
        assertThat(closers).as("the handler still runs").allMatch(Thread::isAlive);
        release.countDown();
        for (Thread closer : closers) {
            closer.join(Duration.ofSeconds(20));
            assertThat(closer.isAlive()).isFalse();
        }
        assertThat(closedTooEarly).hasValue(0);
        assertThat(query("SELECT count(*) FROM varde.run_queue WHERE task_id = " + id)).isZero();
        varde.close(); // still idempotent once finished
    }

    @Test
    void closeCalledFromAnExtensionBeingClosedReturnsAtOnce() {
        AtomicReference<Varde> ref = new AtomicReference<>();
        AtomicBoolean closed = new AtomicBoolean();
        Varde varde = builder("life-reentrant")
            .extension(new TopicExtension() {
                @Override
                public String name() {
                    return "closes-again";
                }

                @Override
                public void onClose() {
                    ref.get().close();
                    closed.set(true);
                }
            })
            .internalTopic(InternalTopic.of("life-reentrant", String.class, options(Ordering.FIFO, 1), _ -> Decision.success()))
            .build();
        ref.set(varde);
        varde.start();
        org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(Duration.ofSeconds(20), varde::close);
        assertThat(closed).isTrue();
    }

    @Test
    void forcedShutdownWaitsForInterruptedHandlersToCommit() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        AtomicBoolean committed = new AtomicBoolean();
        Varde varde = builder("life-forced")
            .shutdownDrainTimeout(Duration.ofMillis(100))
            .internalTopic(InternalTopic.of("life-forced", String.class, options(Ordering.FIFO, 1), task -> {
                task.onCommit(_ -> committed.set(true));
                running.countDown();
                try {
                    Thread.sleep(60_000);
                } catch (InterruptedException e) {
                    // Finishes what it was doing, a little after the interrupt
                    Thread.sleep(200);
                }
                return Decision.success();
            }))
            .build();
        varde.start();
        long id = push(varde, "life-forced", "k");
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
        long node = engine(varde).nodeId();

        varde.close();

        assertThat(committed).isTrue();
        assertThat(query("SELECT count(*) FROM varde.run_queue WHERE task_id = " + id)).isZero();
        assertThat(query("SELECT count(*) FROM varde.node WHERE stopped_at IS NOT NULL AND id = " + node)).isEqualTo(1);
    }

    /** How a handler may pass on the interrupt of a forced stop. */
    enum Reaction { THROWS, WRAPS, RETURNS_RETRY, SWALLOWS_THEN_FAILS }

    @ParameterizedTest
    @EnumSource
    void aForcedShutdownDoesNotUseUpAnAttempt(Reaction reaction) throws Exception {
        String topic = "life-forced-" + reaction.name().toLowerCase(java.util.Locale.ROOT);
        CountDownLatch running = new CountDownLatch(1);
        TaskHandler<String> handler = _ -> {
            running.countDown();
            try {
                Thread.sleep(60_000);
            } catch (InterruptedException e) {
                switch (reaction) {
                    case THROWS -> throw e;
                    case WRAPS -> throw new IllegalStateException("wrapped", e);
                    case RETURNS_RETRY -> {
                        return Decision.retry(e);
                    }
                    case SWALLOWS_THEN_FAILS -> throw new IllegalStateException("closed");
                }
            }
            return Decision.success();
        };
        assertRunsAgain(topic, running, InternalTopic.of(topic, String.class, onlyAttempt(), handler));
    }

    @Test
    void aForcedShutdownDoesNotUseUpAnAttemptOfABatch() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        assertRunsAgain("life-forced-batch", running, InternalTopic.batch("life-forced-batch", TestDb.STRING, onlyAttempt(), _ -> {
            running.countDown();
            Thread.sleep(60_000);
            return java.util.Map.of();
        }));
    }

    @Test
    void aForcedShutdownDoesNotUseUpAnAttemptInACommitHook() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        assertRunsAgain("life-forced-hook", running, InternalTopic.of("life-forced-hook", String.class, onlyAttempt(), task -> {
            task.onCommit(_ -> {
                running.countDown();
                try {
                    Thread.sleep(60_000);
                } catch (InterruptedException e) {
                    throw new IllegalStateException("wrapped", e);
                }
            });
            return Decision.success();
        }));
    }

    /** They run on threads of their own here, because the slot has room for two. */
    @Test
    void aForcedShutdownKeepsTheDelayThatAHandlerAsksFor() throws Exception {
        String topic = "life-forced-delay";
        TopicOptions options = onlyAttempt().toBuilder().concurrency(2).batchSize(2).build();
        TestDb.seed(ds, topic, options, "a", "b");
        CountDownLatch running = new CountDownLatch(2);
        Varde varde = builder(topic).shutdownDrainTimeout(Duration.ofMillis(100))
            .internalTopic(InternalTopic.of(topic, TestDb.STRING, options, _ -> {
                running.countDown();
                try {
                    Thread.sleep(60_000);
                } catch (InterruptedException e) {
                    return Decision.retryAfter(Duration.ofHours(1), e);
                }
                return Decision.success();
            })).build();
        varde.start();
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
        varde.close();
        assertThat(query("SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id WHERE t.name = '" + topic
            + "' AND q.stage = 2 AND q.failures = 0 AND q.run_at > now() + interval '50 minutes'")).isEqualTo(2);
    }

    /** A handler that finishes after a forced shutdown must not have its ClaimContext.apply() interrupted on re-attach. */
    @Test
    void aForcedShutdownDoesNotInterruptClaimContextAfterHandlerFinishes() throws Exception {
        String topic = "life-forced-context";
        CountDownLatch running = new CountDownLatch(1);
        AtomicBoolean contextApplied = new AtomicBoolean();
        AtomicBoolean contextSawInterrupt = new AtomicBoolean();
        ClaimContextRegistration<ClaimContext> reg = ClaimContextRegistration.<ClaimContext>builder("ctx", (_, _) -> new ClaimContext() {
            @Override
            public java.util.Map<Long, Decision> apply(List<? extends io.github.khopland.varde.Task<?>> tasks, java.util.Map<Long, Decision> decisions)
                    throws Exception {
                if (Thread.currentThread().isInterrupted()) {
                    contextSawInterrupt.set(true);
                    throw new InterruptedException("ClaimContext was interrupted after handler finished");
                }
                contextApplied.set(true);
                return java.util.Map.of();
            }
        }).bind(ClaimContext.class).topicNames(topic).build();
        Varde varde = builder(topic).shutdownDrainTimeout(Duration.ofMillis(100))
            .claimContext(reg)
            .internalTopic(InternalTopic.of(topic, TestDb.STRING, onlyAttempt().toBuilder().succeededRetentionDays(1).build(), _ -> {
                running.countDown();
                try {
                    Thread.sleep(60_000);
                } catch (InterruptedException _) {
                    // Handler finishes cleanly on shutdown interrupt
                }
                return Decision.success();
            })).build();
        varde.start();
        long id = push(varde, topic, "k");
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
        varde.close();
        assertThat(contextSawInterrupt).as("ClaimContext.apply must not be interrupted after handler finished").isFalse();
        assertThat(contextApplied).isTrue();
        assertThat(query("SELECT outcome FROM varde.task_outcome WHERE task_id = " + id)).isEqualTo(1);
    }

    /** A batch handler on a slot thread must be interrupted only once on forced shutdown so clean completion commits. */
    @Test
    void aForcedShutdownInterruptsABatchHandlerOnlyOnceSoCleanCompletionCommits() throws Exception {
        String topic = "life-forced-batch-clean";
        int batchSize = 50;
        // One slot, since of several that claim at once each may get only some of the tasks
        TopicOptions options = onlyAttempt().toBuilder().concurrency(1).batchSize(batchSize)
            .succeededRetentionDays(1).build();
        TestDb.seed(ds, topic, options, keys(batchSize));
        CountDownLatch running = new CountDownLatch(1);
        AtomicInteger interrupts = new AtomicInteger();
        Varde varde = builder(topic).shutdownDrainTimeout(Duration.ofMillis(100))
            .internalTopic(InternalTopic.batch(topic, TestDb.STRING, options, tasks -> {
                running.countDown();
                try {
                    Thread.sleep(60_000);
                } catch (InterruptedException _) {
                    interrupts.incrementAndGet();
                }
                // Finish cleanup after catching the first forced-shutdown interrupt; a second interrupt would break this
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    interrupts.incrementAndGet();
                    throw e;
                }
                java.util.Map<Long, Decision> out = new java.util.HashMap<>();
                for (io.github.khopland.varde.Task<String> task : tasks) {
                    out.put(task.id(), Decision.success());
                }
                return out;
            })).build();
        varde.start();
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
        varde.close();
        assertThat(interrupts).as("batch handler must be interrupted exactly once").hasValue(1);
        assertThat(query("SELECT count(*) FROM varde.task_outcome o JOIN varde.topic t ON t.id = o.topic_id "
            + "WHERE t.name = '" + topic + "' AND o.outcome = 1")).isEqualTo(batchSize);
        assertThat(query("SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id "
            + "WHERE t.name = '" + topic + "'")).isZero();
    }

    /** Multi-task virtual-thread handlers that finish cleanly on forced shutdown must not have ClaimContext interrupted. */
    @Test
    void aForcedShutdownWithMultiTaskBatchAndClaimContextCommitsCleanly() throws Exception {
        String topic = "life-forced-multi-context";
        int batchSize = 4;
        TopicOptions options = onlyAttempt().toBuilder().concurrency(batchSize).batchSize(batchSize)
            .succeededRetentionDays(1).build();
        TestDb.seed(ds, topic, options, keys(batchSize));
        CountDownLatch running = new CountDownLatch(batchSize);
        AtomicBoolean contextSawInterrupt = new AtomicBoolean();
        AtomicBoolean contextApplied = new AtomicBoolean();
        ClaimContextRegistration<ClaimContext> reg = ClaimContextRegistration.<ClaimContext>builder("ctx-multi", (_, _) -> new ClaimContext() {
            @Override
            public java.util.Map<Long, Decision> apply(List<? extends io.github.khopland.varde.Task<?>> tasks, java.util.Map<Long, Decision> decisions)
                    throws Exception {
                if (Thread.currentThread().isInterrupted()) {
                    contextSawInterrupt.set(true);
                    throw new InterruptedException("ClaimContext interrupted after virtual-thread handlers finished");
                }
                contextApplied.set(true);
                return java.util.Map.of();
            }
        }).bind(ClaimContext.class).topicNames(topic).build();
        Varde varde = builder(topic).shutdownDrainTimeout(Duration.ofMillis(100))
            .claimContext(reg)
            .internalTopic(InternalTopic.of(topic, TestDb.STRING, options, _ -> {
                running.countDown();
                try {
                    Thread.sleep(60_000);
                } catch (InterruptedException _) {
                    // Handler finishes cleanly on shutdown interrupt
                }
                return Decision.success();
            })).build();
        varde.start();
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
        varde.close();
        assertThat(contextSawInterrupt).isFalse();
        assertThat(contextApplied).isTrue();
        assertThat(query("SELECT count(*) FROM varde.task_outcome o JOIN varde.topic t ON t.id = o.topic_id "
            + "WHERE t.name = '" + topic + "' AND o.outcome = 1")).isEqualTo(batchSize);
    }

    @Test
    void aFailureBeforeTheForcedShutdownStillCounts() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        AtomicReference<Varde> ref = new AtomicReference<>();
        Varde varde = builder("life-drain-fails").internalTopic(InternalTopic.of("life-drain-fails", String.class, onlyAttempt(), _ -> {
            running.countDown();
            await(() -> engine(ref.get()).lifecycle.draining);
            throw new IllegalStateException("fails while the node drains");
        })).build();
        ref.set(varde);
        varde.start();
        long id = push(varde, "life-drain-fails", "k");
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
        varde.close();
        assertThat(query("SELECT outcome FROM varde.task_outcome WHERE task_id = " + id)).isEqualTo(6);
    }

    private static TopicOptions onlyAttempt() {
        return TopicOptions.builder().concurrency(1).batchSize(1).retryPolicy(RetryPolicy.none()).build();
    }

    private static void assertRunsAgain(String node, CountDownLatch running, InternalTopic<String> topic) throws Exception {
        Varde varde = builder(node).shutdownDrainTimeout(Duration.ofMillis(100)).internalTopic(topic).build();
        varde.start();
        long id = push(varde, node, "k");
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
        varde.close();
        assertThat(query("SELECT count(*) FROM varde.run_queue WHERE stage = 0 AND node_id IS NULL AND failures = 0 AND task_id = " + id))
            .as("ready for another node, with all its attempts left").isEqualTo(1);
    }

    // -----------------------------------------------------------------------
    // Failed start
    // -----------------------------------------------------------------------

    @Test
    void failedStartUnregistersTheNodeAndCanBeRetried() throws Exception {
        AtomicBoolean fail = new AtomicBoolean(true);
        AtomicInteger handled = new AtomicInteger();
        TaskHandler<String> handler = _ -> {
            handled.incrementAndGet();
            return Decision.success();
        };
        Varde varde = builder("life-start")
            .extension(new TopicExtension() {
                @Override
                public String name() {
                    return "fails-once";
                }

                @Override
                public ClaimGate claimGate(String topic, TopicOptions options) {
                    // By now the node is registered and the worker of the first topic may already run
                    if (topic.equals("life-start-b") && fail.getAndSet(false)) {
                        throw new IllegalStateException("no gate today");
                    }
                    return null;
                }
            })
            .internalTopic(InternalTopic.of("life-start-a", String.class, options(Ordering.FIFO, 1), handler))
            .internalTopic(InternalTopic.of("life-start-b", String.class, options(Ordering.FIFO, 1), handler))
            .build();
        VardeEngine engine = engine(varde);

        assertThatThrownBy(varde::start).hasMessageContaining("no gate today");

        assertThat(engine.nodeId()).isEqualTo(-1);
        assertThat(engine.topicIds).isEmpty();
        assertThat(engine.workers).isEmpty();
        assertThat(query("SELECT count(*) FROM varde.node WHERE name = 'life-start'")).isEqualTo(1);
        assertThat(query("SELECT count(*) FROM varde.node WHERE stopped_at IS NULL AND name = 'life-start'"))
            .as("the failed attempt's node is not left to expire").isZero();

        try {
            varde.start();
            push(varde, "life-start-a", "k");
            push(varde, "life-start-b", "k");
            await(() -> handled.get() == 2);
        } finally {
            varde.close();
        }
    }

    @Test
    void startThatRollsBackDoesNotCacheTopicIds() {
        JdbcProbe probe = new JdbcProbe();
        AtomicBoolean failed = new AtomicBoolean();
        probe.before = sql -> {
            if (sql.contains("INSERT INTO varde.node") && failed.compareAndSet(false, true)) {
                throw new SQLException("registration refused", "42501");
            }
        };
        try (Varde varde = builder(probe.wrap(ds), "life-rollback")
            .internalTopic(InternalTopic.of("life-rollback", String.class, options(Ordering.FIFO, 1), _ -> Decision.success()))
            .build()) {
            assertThatThrownBy(varde::start).isInstanceOf(RuntimeException.class);
            assertThat(failed).isTrue();
            assertThat(engine(varde).topicIds).isEmpty();
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /** Counts permits the way a concurrency limiter would: taken in afterClaim, returned in onBatchFinished. */
    private static final class CountingGate implements ClaimGate {
        final AtomicInteger claimed = new AtomicInteger();
        final AtomicInteger finished = new AtomicInteger();

        @Override
        public ClaimPermit beforeClaim(int maxTasks) {
            return ClaimPermit.allow(maxTasks);
        }

        @Override
        public void afterClaim(int allowed, int count) {
            claimed.addAndGet(count);
        }

        @Override
        public void onBatchFinished(int count) {
            finished.addAndGet(count);
        }
    }

    /** Each locks its topics, and the other ones that a node has change the order of a hash map. */
    @Test
    void nodesWithDifferentTopicsCanStartAtTheSameTime() throws Exception {
        List<String> shared = List.of("orders", "payments", "invoices", "emails", "shipping", "refunds", "audit", "search-index");
        List<String> more = Stream.concat(shared.stream(), IntStream.range(0, 6).mapToObj(i -> "own-topic-" + i)).toList();
        for (int round = 0; round < 5; round++) {
            CyclicBarrier together = new CyclicBarrier(2);
            try (ExecutorService nodes = Executors.newVirtualThreadPerTaskExecutor()) {
                for (Future<?> start : List.of(nodes.submit(() -> startNode(shared, together)), nodes.submit(() -> startNode(more, together)))) {
                    start.get();
                }
            }
        }
    }

    private static Void startNode(List<String> topics, CyclicBarrier together) throws Exception {
        Varde.Builder node = builder("node-of-" + topics.size()).producerOnly();
        topics.forEach(topic -> node.internalTopic(InternalTopic.producerOnly(topic, TypeRef.of(String.class), options(Ordering.FIFO, 1))));
        try (Varde varde = node.build()) {
            together.await();
            varde.start();
        }
        return null;
    }

    private static TopicExtension gateExtension(ClaimGate gate) {
        return new TopicExtension() {
            @Override
            public String name() {
                return "gate";
            }

            @Override
            public ClaimGate claimGate(String topic, TopicOptions options) {
                return gate;
            }
        };
    }

    private static boolean isCompleteAndClaim(String sql) {
        return sql.contains("DELETE FROM varde.run_queue") && sql.contains("claims = q.claims + 1");
    }

    private static String[] keys(int count) {
        return IntStream.range(0, count).mapToObj(i -> "k" + i).toArray(String[]::new);
    }

    private static Varde.Builder builder(String node) {
        return builder(ds, node);
    }

    private static Varde.Builder builder(javax.sql.DataSource source, String node) {
        return Varde.builder(source).nodeName(node).migrateSchema(false).listenNotifications(false);
    }

    /** One worker slot that claims up to {@code batch} tasks at a time. */
    private static TopicOptions options(Ordering ordering, int batch) {
        return TopicOptions.builder().ordering(ordering).concurrency(batch).batchSize(batch)
            .pollInterval(Duration.ofMillis(20)).build();
    }

    private static long push(Varde varde, String topic, String key) {
        return varde.push(TaskDraft.ofInternal(topic, TypeRef.of(String.class), key, "v")).taskId();
    }

    private static VardeEngine engine(Varde varde) {
        return (VardeEngine) varde;
    }

    private static long query(String sql) throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("condition was not met in time").isLessThan(deadline);
            Thread.sleep(5);
        }
    }
}
