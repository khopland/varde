package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.ManualTask;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TopicExtension;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Whatever makes a task ready tells the workers so. Here they look by themselves only once an hour, and would come too late. */
class WakeUpTest {

    private static final Duration HOUR = Duration.ofHours(1);
    private static final Duration SOON = Duration.ofMillis(50);

    private HikariDataSource ds;
    private final BlockingQueue<String> ran = new LinkedBlockingQueue<>();
    private volatile TaskHandler<String> handler = _ -> Decision.success();

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(10);
    }

    @AfterEach
    void closePool() {
        ds.close();
    }

    private Varde.Builder node(String name) {
        return Varde.builder(ds).nodeName(name).migrateSchema(false).listenNotifications(false);
    }

    private InternalTopic<String> topic(String name, UnaryOperator<TopicOptions.Builder> options) {
        return InternalTopic.of(name, TestDb.STRING, options.apply(TopicOptions.builder().concurrency(2).pollInterval(HOUR)).build(),
            this::handle);
    }

    private Decision handle(Task<String> task) throws Exception {
        Decision decision = handler.handle(task);
        ran.add(task.identifier());
        return decision;
    }

    private VardeEngine start(Varde.Builder builder) {
        VardeEngine varde = (VardeEngine) builder.build();
        varde.start();
        return varde;
    }

    private static TaskDraft.Builder<String> draft(String topic, String key) {
        return TaskDraft.ofInternal(topic, TestDb.STRING, key, "v").toBuilder();
    }

    private static void awaitIdle(VardeEngine varde) throws InterruptedException {
        TestDb.await(() -> varde.workers.values().stream().noneMatch(TopicWorker::isBusy));
    }

    @FunctionalInterface
    private interface Step {
        void run() throws Exception;
    }

    /** Does something while the workers wait, and expects a task to run because of it. */
    private void runs(VardeEngine varde, String key, Step step) throws Exception {
        awaitIdle(varde);
        ran.clear();
        step.run();
        assertThat(ran.poll(10, TimeUnit.SECONDS)).isEqualTo(key);
    }

    @Test
    void aPush() throws Exception {
        try (VardeEngine varde = start(node("n").internalTopic(topic("mail", o -> o)))) {
            runs(varde, "now", () -> varde.push(draft("mail", "now").build()));
            runs(varde, "late", () -> varde.push(draft("mail", "late").runAt(Instant.now().minusSeconds(5)).build()));
            for (int round = 0; round < 2; round++) { // from the second one on, the housekeeper surely sleeps
                TaskDraft<String> later = draft("mail", "later").delay(HOUR).build();
                TaskDraft<String> soon = draft("mail", "soon").delay(SOON).build();
                runs(varde, "soon", () -> varde.pushAll(List.of(later, soon)));
                runs(varde, "soon", () -> varde.pushAll(List.of(soon, later)));
                TaskDraft<String> at = draft("mail", "at").runAt(Instant.now().plus(HOUR)).build();
                runs(varde, "soon", () -> varde.pushAll(List.of(at, at.toBuilder().identifier("soon").runAt(Instant.now().plus(SOON)).build())));
                runs(varde, "soon", () -> varde.pushAll(List.of(at.toBuilder().identifier("soon").runAt(Instant.now().plus(SOON)).build(), at)));
            }
        }
    }

    /** Such as a command that pushes and is done, before the notification for its second push is due. */
    @Test
    void aPushOnANodeThatStopsAtOnce() throws Exception {
        try (VardeEngine varde = start(node("worker").listenNotifications(true)
                .internalTopic(topic("mail", o -> o.listeningPollInterval(HOUR))).internalTopic(topic("late", o -> o.listeningPollInterval(HOUR))))) {
            TestDb.await(varde::isListening);
            for (int i = 0; i < 20; i++) {
                awaitIdle(varde);
                try (VardeEngine command = start(node("command").listenNotifications(true).producerOnly())) {
                    command.push(draft("mail", "first").build());
                    command.push(draft("late", "second").build());
                }
                assertThat(Arrays.asList(ran.poll(10, TimeUnit.SECONDS), ran.poll(10, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder("first", "second");
            }
        }
    }

    @Test
    void aBatchThatCompletes() throws Exception {
        try (VardeEngine varde = start(node("n").internalTopic(topic("mail", o -> o)).internalTopic(topic("done", o -> o))
                .internalTopic(topic("late", o -> o.replaceable(true))))) {
            long empty = varde.batches().create("b").onComplete(draft("done", "sealed").build()).open();
            runs(varde, "sealed", () -> assertThat(varde.batches().seal(empty)).isTrue());

            runs(varde, "member", () -> varde.batches().pushAll("b", List.of(draft("mail", "member").build()), draft("done", "last").build()));
            assertThat(ran.poll(10, TimeUnit.SECONDS)).as("the last member has finished").isEqualTo("last");

            TaskDraft<String> waiting = draft("late", "k").delay(HOUR).build();
            varde.batches().pushAll("b", List.of(waiting), draft("done", "cancelled").build());
            runs(varde, "cancelled", () -> assertThat(varde.cancelPending("late", "k")).isEqualTo(1));

            varde.batches().pushAll("b", List.of(waiting), draft("done", "replaced").build());
            runs(varde, "replaced", () -> varde.push(waiting.toBuilder().insertion(Insertion.REPLACE).build()));
        }
    }

    @Test
    void aDeadLetter() throws Exception {
        handler = task -> task.topic().equals("undo") ? Decision.success() : Decision.deadLetter("no use");
        try (VardeEngine varde = start(node("n").internalTopic(topic("undo", o -> o))
                .internalTopic(topic("mail", o -> o.onDeadLetter(TopicRef.of("undo", String.class)))))) {
            for (int round = 0; round < 2; round++) {
                runs(varde, "k", () -> varde.push(draft("mail", "k").build()));
                assertThat(ran.poll(10, TimeUnit.SECONDS)).as("the follow-up").isEqualTo("k");
            }
        }
    }

    /** A failed task keeps the key until it runs again, so that cancelling it lets the next one start. */
    @Test
    void aBatchThatIsCancelled() throws Exception {
        try (VardeEngine varde = start(node("n").internalTopic(topic("mail", o -> o.ordering(Ordering.SINGULAR))))) {
            handler = _ -> Decision.retryAfter(HOUR, new IllegalStateException("not yet"));
            long batch = varde.batches().create("b").open();
            runs(varde, "k", () -> varde.push(draft("mail", "k").batch(batch).build()));
            handler = _ -> Decision.success();
            varde.push(draft("mail", "k").build());
            runs(varde, "k", () -> assertThat(varde.batches().cancel(batch)).isTrue());
            assertThat(varde.batches().get(batch).orElseThrow().state()).isEqualTo(BatchInfo.State.CANCELLED);

            handler = _ -> Decision.retryAfter(HOUR, new IllegalStateException("not yet"));
            long other = varde.batches().create("b").open();
            runs(varde, "k", () -> varde.push(draft("mail", "k").batch(other).build()));
            handler = _ -> Decision.success();
            varde.push(draft("mail", "k").build());
            runs(varde, "k", () -> { // as after a node that died halfway
                TestDb.update(ds, "UPDATE varde.task_batch SET state = 3, completed_at = now() WHERE batch_id = " + other);
                assertThat(varde.housekeeper.cancelBatches()).isEqualTo(1);
            });
        }
    }

    @Test
    void anAdmin() throws Exception {
        try (VardeEngine varde = start(node("n").internalTopic(topic("mail", o -> o)))) {
            runs(varde, "raw", () -> varde.admin().topic("mail")
                .pushRaw(ManualTask.builder("raw").contentType("json").payload("\"v\"".getBytes()).build()));
            for (int round = 0; round < 2; round++) {
                long later = varde.push(draft("mail", "k").delay(HOUR).build()).taskId();
                runs(varde, "k", () -> assertThat(varde.admin().tasks(later).reschedule(Instant.now().plus(SOON))).isEqualTo(1));
            }
        }
    }

    @Test
    void aTaskThatIsTriedAgain() throws Exception {
        AtomicBoolean fails = new AtomicBoolean();
        handler = _ -> fails.getAndSet(false) ? Decision.retryAfter(SOON, new IllegalStateException("not yet")) : Decision.success();
        try (VardeEngine varde = start(node("n").internalTopic(topic("mail", o -> o)))) {
            for (int round = 0; round < 2; round++) {
                fails.set(true);
                runs(varde, "k", () -> varde.push(draft("mail", "k").build()));
                assertThat(ran.poll(10, TimeUnit.SECONDS)).as("the retry").isEqualTo("k");
            }
        }
    }

    /**
     * Takes over from nodes that are gone, at once if their lease just ended. Each step has topics of its own, since a worker that
     * has just claimed something looks again by itself.
     */
    @Test
    void housekeeping() throws Exception {
        try (VardeEngine varde = start(node("n").internalTopic(topic("mail", o -> o)).internalTopic(topic("done", o -> o))
                .internalTopic(topic("swept", o -> o)).internalTopic(topic("left", o -> o)))) {
            long gone = TestDb.query(ds, "WITH n AS (INSERT INTO varde.node (name, started_at, heartbeat_at, expires_at) VALUES "
                + "('gone', now(), now(), now() + interval '1 hour') RETURNING id) SELECT id FROM n");
            String expire = "UPDATE varde.node SET expires_at = now() - interval '1 second' WHERE id = " + gone;
            String run = "UPDATE varde.run_queue SET stage = 1, claims = 1, node_id = " + gone;
            runs(varde, "k", () -> {
                pushWithSql("mail", "k", run);
                TestDb.update(ds, expire);
                varde.housekeeper.dueIn(Duration.ZERO);
            });
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.node WHERE id = " + gone + " AND stopped_at IS NOT NULL")).isEqualTo(1);
            runs(varde, "k", () -> {
                pushWithSql("swept", "k", run);
                varde.housekeeper.sweep();
            });

            long batch = varde.batches().create("b").onComplete(draft("done", "last").build()).open();
            runs(varde, "last", () -> {
                pushWithSql("mail", "k", run + ", cancel_requested_at = now(), batch_id = " + batch);
                TestDb.update(ds, "UPDATE varde.task_batch SET state = 1, total_count = 1, pending_count = 1 WHERE batch_id = " + batch);
                varde.housekeeper.sweep();
            });
            long left = varde.batches().create("b").onComplete(draft("left", "left").build()).open();
            runs(varde, "left", () -> {
                TestDb.update(ds, "UPDATE varde.task_batch SET state = 1 WHERE batch_id = " + left);
                assertThat(varde.housekeeper.completeBatches()).isEqualTo(1);
            });
        }
    }

    /** When the node may work again, whatever became due meanwhile is not left until the housekeeper looks by itself. */
    @Test
    void theEndOfAnOutage() throws Exception {
        try (VardeEngine varde = start(node("n").internalTopic(topic("mail", o -> o)))) {
            for (int round = 0; round < 2; round++) {
                runs(varde, "due", () -> {
                    pushWithSql("mail", "due", "UPDATE varde.run_queue SET stage = 2");
                    varde.wakeAll();
                });
            }
        }
    }

    /** Also when a gate holds the workers back. */
    @Test
    void anExtension() throws Exception {
        AtomicReference<ExtensionContext> context = new AtomicReference<>();
        AtomicBoolean closed = new AtomicBoolean();
        TopicExtension extension = new TopicExtension() {
            @Override
            public String name() {
                return "gate";
            }

            @Override
            public void onStart(ExtensionContext started) {
                context.set(started);
            }

            @Override
            public ClaimGate claimGate(String topic, TopicOptions options) {
                return max -> closed.get() ? ClaimGate.ClaimPermit.defer(HOUR) : ClaimGate.ClaimPermit.allow(max);
            }
        };
        try (VardeEngine varde = start(node("n").extension(extension).internalTopic(topic("mail", o -> o)))) {
            runs(varde, "sql", () -> {
                pushWithSql("mail", "sql", "UPDATE varde.run_queue SET stage = 0");
                context.get().announceReady("mail");
            });
            awaitIdle(varde); // or else a worker that the gate has let through takes the next task
            closed.set(true);
            varde.push(draft("mail", "gated").build());
            TestDb.await(() -> varde.testHooks().claimGateDeferDelay("mail").isPresent());
            runs(varde, "gated", () -> { // the gate opens when all wait, or else one that is not there yet would take the task
                closed.set(false);
                context.get().wakeTopic("mail");
            });
            awaitIdle(varde); // or else a worker that the gate has let through takes the next task
            closed.set(true);
            varde.push(draft("mail", "gated too").build());
            TestDb.await(() -> varde.testHooks().claimGateDeferDelay("mail").isPresent());
            runs(varde, "gated too", () -> {
                closed.set(false);
                context.get().announceReady("mail");
            });
            awaitIdle(varde);
            closed.set(true);
            varde.push(draft("mail", "no longer limited").build());
            TestDb.await(() -> varde.testHooks().claimGateDeferDelay("mail").isPresent());
            runs(varde, "no longer limited", () -> {
                closed.set(false);
                varde.announceGate("mail");
            });
            context.get().wakeTopic("unknown"); // nothing to wake
        }
    }

    /** Also on other nodes, once they listen. */
    @Test
    void anExtensionOfAnotherNode() throws Exception {
        AtomicReference<ExtensionContext> context = new AtomicReference<>();
        TopicExtension extension = new TopicExtension() {
            @Override
            public String name() {
                return "outbox";
            }

            @Override
            public void onStart(ExtensionContext started) {
                context.set(started);
            }
        };
        UnaryOperator<TopicOptions.Builder> slow = o -> o.listeningPollInterval(HOUR);
        try (VardeEngine worker = start(node("worker").listenNotifications(true).internalTopic(topic("mail", slow)));
             VardeEngine _ = start(node("other").listenNotifications(true).producerOnly().extension(extension))) {
            TestDb.await(worker::isListening);
            runs(worker, "sql", () -> {
                pushWithSql("mail", "sql", "UPDATE varde.run_queue SET stage = 0");
                context.get().announceReady("mail");
            });
        }
    }

    /** Adds a task that no one hears of, and changes it. */
    private void pushWithSql(String topic, String key, String change) throws Exception {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            conn.setAutoCommit(false);
            st.execute("INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, identifier, content_type, payload)"
                + " SELECT nextval('varde.task_id_seq'), id, now(), now(), '" + key + "', 'json', '\"v\"' FROM varde.topic WHERE name = '" + topic + "'");
            st.execute(change + " WHERE identifier = '" + key + "'");
            conn.commit();
        }
    }

    /** While nobody listened, others may have pushed. */
    @Test
    void aListenConnectionThatEnds() throws Exception {
        try (VardeEngine varde = start(node("n").listenNotifications(true).internalTopic(topic("mail", o -> o.listeningPollInterval(HOUR))))) {
            TestDb.await(varde::isListening);
            runs(varde, "k", () -> {
                pushWithSql("mail", "k", "UPDATE varde.run_queue SET claims = 0");
                assertThat(TestDb.query(ds, "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE query LIKE 'LISTEN %'"
                    + " AND datname = current_database()")).isEqualTo(1);
            });
        }
    }
}
