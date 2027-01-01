package io.github.khopland.varde.engine;

import static io.github.khopland.varde.engine.TestDb.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TopicExtension;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** A node goes on after its database was out of reach, and after errors in the code that it calls. */
class NodeOutageTest {

    private static HikariDataSource ds;

    private final JdbcProbe network = new JdbcProbe();
    private final AtomicInteger starts = new AtomicInteger();
    private final AtomicInteger interrupts = new AtomicInteger();
    private final AtomicInteger commits = new AtomicInteger();
    private final CountDownLatch mayFinish = new CountDownLatch(1);
    private final List<List<Long>> rejoins = new CopyOnWriteArrayList<>();
    private final List<TaskEvent> events = new CopyOnWriteArrayList<>();

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(12);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    @Test
    void aNodeThatLostItsLeaseGoesOnAsANewOne() throws Exception {
        try (Varde varde = node("outage-long", 1, this::waitThenCommit)) {
            long lost = varde.health().nodeId();
            long task = push(varde, "outage-long", "first");
            await(() -> starts.get() == 1);

            cut();
            await(() -> varde.health().fenced());
            assertThat(varde.isRunning()).isFalse();
            assertThat(varde.health().status()).isEqualTo(VardeHealth.Status.DOWN);
            await(() -> count("SELECT count(*) FROM varde.node WHERE expires_at < now() AND id = " + lost) == 1);
            assertThat(interrupts).hasValue(0);
            network.before = JdbcProbe.Hook.NONE;

            await(varde::isHealthy);
            assertThat(varde.health().nodeId()).isPositive().isNotEqualTo(lost);
            await(() -> !rejoins.isEmpty()); // the observer hears of it a moment after the node is healthy
            assertThat(rejoins).containsExactly(List.of(lost, varde.health().nodeId()));
            assertThat(count("SELECT cardinality(topics) FROM varde.node WHERE id = " + varde.health().nodeId())).isEqualTo(1);
            await(() -> interrupts.get() == 1 && starts.get() == 2);
            mayFinish.countDown();
            await(() -> outcome(task) == 1);
            assertThat(commits).as("only the second attempt commits").hasValue(1);
            await(() -> events.stream().anyMatch(TaskEvent.LostClaim.class::isInstance));

            long next = push(varde, "outage-long", "second");
            await(() -> outcome(next) == 1);
        }
    }

    @Test
    void aNodeThatRenewsItsLeaseInTimeKeepsItsIdAndWhatItRuns() throws Exception {
        try (Varde varde = node("outage-short", 1, this::waitThenCommit)) {
            long id = varde.health().nodeId();
            long task = push(varde, "outage-short", "first");
            await(() -> starts.get() == 1);

            cut();
            TestDb.update(ds, "UPDATE varde.node SET expires_at = now() + interval '1 hour' WHERE id = " + id);
            await(() -> varde.health().fenced());
            network.before = JdbcProbe.Hook.NONE;
            await(varde::isHealthy);

            mayFinish.countDown();
            await(() -> outcome(task) == 1);
            assertThat(varde.health().nodeId()).isEqualTo(id);
            assertThat(starts).hasValue(1);
            assertThat(interrupts).hasValue(0);
            assertThat(rejoins).isEmpty();
        }
    }

    @Test
    void aTaskThatFinishesDuringAnOutageRunsAgain() throws Exception {
        try (Varde varde = node("outage-finish", 1, this::waitThenCommit)) {
            long id = varde.health().nodeId();
            long task = push(varde, "outage-finish", "first");
            await(() -> starts.get() == 1);

            cut();
            TestDb.update(ds, "UPDATE varde.node SET expires_at = now() + interval '1 hour' WHERE id = " + id);
            await(() -> varde.health().fenced());
            mayFinish.countDown();
            await(() -> events.stream().anyMatch(TaskEvent.LostClaim.class::isInstance));
            network.before = JdbcProbe.Hook.NONE;

            await(() -> outcome(task) == 1);
            assertThat(starts).hasValue(2);
            assertThat(commits).hasValue(1);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "handler", "commit", "gate", "gate-finished", "observer" })
    void anErrorInUserCodeNeverEndsTheOnlyWorker(String where) throws Exception {
        String topic = "error-" + where;
        AtomicInteger errors = new AtomicInteger();
        ClaimGate gate = new ClaimGate() {
            @Override
            public ClaimPermit beforeClaim(int maxTasks) {
                maybeFail(where, "gate", errors);
                return ClaimPermit.allow(maxTasks);
            }

            @Override
            public void onBatchFinished(int claimed) {
                maybeFail(where, "gate-finished", errors);
            }
        };
        TopicExtension extension = new TopicExtension() {
            @Override
            public String name() {
                return "gate";
            }

            @Override
            public ClaimGate claimGate(String name, TopicOptions options) {
                return gate;
            }
        };
        VardeObserver observer = new VardeObserver() {
            @Override
            public void onEvent(TaskEvent event) {
                maybeFail(where, "observer", errors);
            }
        };
        try (Varde varde = builder(topic, 1, task -> {
            maybeFail(where, "handler", errors);
            task.onCommit(_ -> maybeFail(where, "commit", errors));
            return Decision.success();
        }).extension(extension).observer(observer).build()) {
            varde.start();
            List<Long> tasks = List.of(push(varde, topic, "a"), push(varde, topic, "b"));
            await(() -> tasks.stream().allMatch(task -> outcome(task) == 1));
            assertThat(errors).hasValueGreaterThan(1);
            assertThat(varde.isHealthy()).isTrue();
        }
    }

    private static final TopicRef<String> IMPORT_DONE = TopicRef.of("import-done", String.class);

    /** The last task of a batch commits, and then the database fails the statement that completes the batch. */
    @Test
    void aBatchThatCouldNotBeCompletedIsCompletedLater() throws Exception {
        AtomicInteger refused = new AtomicInteger();
        List<Task<String>> completions = new CopyOnWriteArrayList<>();
        try (Varde varde = builder("outage-batch", 1, _ -> Decision.success()).topic(IMPORT_DONE, task -> {
            completions.add(task);
            return Decision.success();
        }).build(); CapturedLog log = new CapturedLog()) {
            varde.start();
            varde.admin().topic("outage-batch").pause();
            long batch = varde.batches().create("import").onComplete(IMPORT_DONE, "import", "p").open();
            for (int i = 0; i < 3; i++) {
                varde.push(TaskDraft.builderInternal("outage-batch", TestDb.STRING, "row-" + i).payload("v").batch(batch).build());
            }
            varde.batches().seal(batch);
            network.before = sql -> {
                if (sql.contains("UPDATE varde.task_batch b\n    SET state = 2")) {
                    refused.incrementAndGet();
                    throw new SQLException("connection refused", "08001");
                }
            };
            varde.admin().topic("outage-batch").resume();
            await(() -> count("SELECT pending_count FROM varde.task_batch WHERE batch_id = " + batch) == 0);
            await(() -> !log.lines("Could not complete batches").isEmpty());
            network.before = JdbcProbe.Hook.NONE;
            assertThat(refused.get()).isPositive();
            assertThat(varde.batches().get(batch).orElseThrow().state()).isEqualTo(BatchInfo.State.SEALED);

            engine(varde).housekeeper.sweep(); // comes by itself twice a minute
            engine(varde).housekeeper.sweep();
            await(() -> !completions.isEmpty());
            assertThat(varde.batches().get(batch).orElseThrow().state()).isEqualTo(BatchInfo.State.COMPLETED);
            assertThat(completions).hasSize(1).first()
                .satisfies(done -> assertThat(done.batchSummary()).isEqualTo(new BatchSummary(batch, "import", 3, 3, 0, 0, 0, 0)));
        }
    }

    @Test
    void anErrorInARetentionCallbackDoesNotStopHousekeeping() throws Exception {
        AtomicBoolean called = new AtomicBoolean();
        String topic = "error-purge";
        try (Varde varde = builder(topic, 1, _ -> Decision.success())
                .retentionPurgeCallback(topic, (_, _) -> {
                    called.set(true);
                    throw new NoClassDefFoundError("missing");
                }).build()) {
            varde.start();
            long old = push(varde, topic, "old");
            await(() -> outcome(old) == 1);
            TestDb.update(ds, "UPDATE varde.task_outcome SET completed_at = now() - interval '900 days' WHERE task_id = " + old);
            engine(varde).housekeeper.sweep();
            await(called::get); // the node's own first sweep may have got to the task before this one
            long delayed = varde.push(TaskDraft.builderInternal(topic, TestDb.STRING, "later").delay(Duration.ofMillis(200)).build()).taskId();
            await(() -> outcome(delayed) == 1);
        }
    }

    @Test
    void aNodeStartsAgainAfterItWasClosed() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        AtomicBoolean stubborn = new AtomicBoolean(true);
        try (Varde varde = builder("restart", 1, _ -> {
            starts.incrementAndGet();
            while (stubborn.get()) {
                try {
                    never.await();
                } catch (InterruptedException e) {
                    interrupts.incrementAndGet(); // and goes on, as a handler should not
                }
            }
            return Decision.success();
        }).shutdownDrainTimeout(Duration.ofMillis(10)).build()) {
            varde.start();
            long before = varde.health().nodeId();
            long task = push(varde, "restart", "a");
            await(() -> starts.get() == 1);
            varde.close();
            assertThat(varde.isRunning()).isFalse();
            assertThat(interrupts).hasValueGreaterThan(0);

            varde.start();
            varde.start();
            assertThat(varde.isHealthy()).isTrue();
            assertThat(varde.health().nodeId()).isPositive().isNotEqualTo(before);
            assertThat(count("SELECT count(*) FROM varde.node WHERE stopped_at IS NULL AND name = 'restart'")).isEqualTo(1);
            await(() -> starts.get() == 2);
            stubborn.set(false);
            varde.close(); // interrupts the first attempt too, if it still waits
            varde.start();
            await(() -> outcome(task) == 1);
            long next = push(varde, "restart", "b");
            await(() -> outcome(next) == 1);
        }
    }

    /** The first two calls at the chosen place fail: once as the JVM's own trouble, once as a missing class. */
    private static void maybeFail(String where, String here, AtomicInteger errors) {
        if (where.equals(here)) {
            switch (errors.getAndIncrement()) {
                case 0 -> throw new InternalError("simulated");
                case 1 -> throw new NoClassDefFoundError("simulated");
                default -> { }
            }
        }
    }

    private Decision waitThenCommit(Task<String> task) {
        starts.incrementAndGet();
        try {
            mayFinish.await();
        } catch (InterruptedException e) {
            interrupts.incrementAndGet();
        }
        task.onCommit(_ -> commits.incrementAndGet());
        return Decision.success();
    }

    private void cut() {
        network.before = _ -> {
            throw new SQLException("connection refused", "08001");
        };
    }

    private Varde node(String topic, int concurrency, TaskHandler<String> handler) {
        Varde varde = builder(topic, concurrency, handler).observer(new VardeObserver() {
            @Override
            public void onEvent(TaskEvent event) {
                events.add(event);
            }

            @Override
            public void onRejoin(long lostNodeId, long nodeId) {
                rejoins.add(List.of(lostNodeId, nodeId));
            }
        }).build();
        varde.start();
        return varde;
    }

    private Varde.Builder builder(String topic, int concurrency, TaskHandler<String> handler) {
        return Varde.builder(network.wrap(ds)).nodeName(topic).migrateSchema(false).listenNotifications(false)
            .heartbeatInterval(Duration.ofMillis(100)).nodeLease(Duration.ofSeconds(1))
            .internalTopic(InternalTopic.of(topic, String.class, TopicOptions.builder().concurrency(concurrency).batchSize(1)
                .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(10), Duration.ofMillis(10)))
                .retention(Retention.allOutcomes(Duration.ofDays(1))).pollInterval(Duration.ofMillis(20)).build(), handler));
    }

    private static long push(Varde varde, String topic, String key) {
        return varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, key, "v")).taskId();
    }

    private static VardeEngine engine(Varde varde) {
        return (VardeEngine) varde;
    }

    /** The task's outcome, 1 for success, or 0 while it has none. */
    private static long outcome(long task) {
        return count("SELECT COALESCE(max(outcome), 0) FROM varde.task_outcome WHERE task_id = " + task);
    }

    private static long count(String sql) {
        try {
            return TestDb.query(ds, sql);
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }
}
