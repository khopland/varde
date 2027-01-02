package io.github.khopland.varde.engine;

import static io.github.khopland.varde.engine.TestDb.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Another server takes over without the last commits, as an asynchronous standby may, or Postgres crashes before it flushed
 * them, while the nodes live on. The tests undo in the tables what would be missing.
 */
class FailoverTest {

    private static HikariDataSource ds;
    private static FakeServer server;

    private final Map<String, CountDownLatch> mayFinish = new ConcurrentHashMap<>();
    private final List<String> started = new CopyOnWriteArrayList<>();
    private final List<String> committed = new CopyOnWriteArrayList<>();
    private final List<TaskEvent.Outcome> outcomes = new CopyOnWriteArrayList<>();

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(12);
        server = new FakeServer(ds);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    /** The claim is gone, and another node makes the same one. What the first attempt has read may be gone too. */
    @ParameterizedTest
    @ValueSource(strings = { "succeeds", "succeeds-leaving-nothing", "writes", "fails" })
    void onlyTheNodeWithTheClaimFinishesATask(String key) throws Exception {
        String topic = "claimed-elsewhere-" + key;
        try (Varde one = node("one", topic, 1, false)) {
            long task = push(one, topic, key);
            await(() -> started.contains("one " + key));
            try (Varde _ = node("two", topic, 1, false)) {
                TestDb.update(ds, "UPDATE varde.run_queue SET node_id = NULL, claims = 0 WHERE task_id = " + task);
                await(() -> started.contains("two " + key));

                finish("one " + key);
                await(() -> outcomes.stream().anyMatch(TaskEvent.LostClaim.class::isInstance));
                assertThat(count("SELECT claims FROM varde.run_queue WHERE node_id IS NOT NULL AND task_id = " + task)).isEqualTo(1);
            }
        }
    }

    /** The push and the claim are gone, so the sequence gives out the same id again. */
    @ParameterizedTest
    @ValueSource(strings = { "succeeds", "writes", "fails" })
    void anAttemptAtALostTaskDoesNotTouchTheOneThatGotItsId(String old) throws Exception {
        String topic = "reused-" + old;
        try (Varde one = node("one", topic, 1, false)) {
            long lost = push(one, topic, old);
            await(() -> started.contains("one " + old));
            TestDb.update(ds, "DELETE FROM varde.run_queue WHERE task_id = " + lost);
            TestDb.query(ds, "SELECT setval('varde.task_id_seq', " + lost + ", false)");
            assertThat(push(one, topic, "new")).isEqualTo(lost);
            try (Varde _ = node("two", topic, 1, false)) {
                await(() -> started.contains("two new"));

                finish("one " + old);
                await(() -> !outcomes.isEmpty());
                assertThat(outcomes).singleElement().isInstanceOf(TaskEvent.LostClaim.class);
                assertThat(count("SELECT claims FROM varde.run_queue WHERE node_id IS NOT NULL AND task_id = " + lost)).isEqualTo(1);
                finish("two new");
                awaitDone(lost);
                assertThat(committed).containsExactly("two new");
            }
        }
    }

    /** The claim is gone, so the node gets the task again, with the same claim, while the first attempt still runs. */
    @Test
    void aNodeThatClaimsATaskAgainEndsItsFirstAttempt() throws Exception {
        try (Varde varde = node("one", "reclaimed", 4, false)) {
            long task = push(varde, "reclaimed", "k");
            await(() -> started.size() == 1);
            TestDb.update(ds, "UPDATE varde.run_queue SET node_id = NULL, claims = 0 WHERE task_id = " + task);
            await(() -> outcomes.size() == 1);
            assertThat(outcomes).singleElement().isInstanceOf(TaskEvent.LostClaim.class);
            await(() -> started.size() == 2); // it can start after the first has ended
            finish("one k");
            awaitDone(task);
            assertThat(committed).containsExactly("one k");
        }
    }

    /** A handler may catch the interrupt and go on. Its claim looks the same as that of the second attempt. */
    @ParameterizedTest
    @ValueSource(strings = { "saveCursor", "once", "complete" })
    void anAttemptSavesNothingOnceItsNodeHasClaimedTheTaskAgain(String how) throws Exception {
        ThreadLocal<OwnTransaction> transaction = new ThreadLocal<>();
        List<String> refused = new CopyOnWriteArrayList<>();
        TopicOptions options = TopicOptions.builder().concurrency(4).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retention(Retention.allOutcomes(Duration.ofDays(1))).build();
        try (Varde varde = Varde.builder(ds).nodeName("one").migrateSchema(false).listenNotifications(false)
                .transactionBinding(() -> Optional.ofNullable(transaction.get()))
                .internalTopic(InternalTopic.of("old-" + how, TestDb.STRING, options, task -> {
                    String attempt = started.isEmpty() ? "first" : "second";
                    started.add(attempt);
                    awaitUninterrupted(latch(attempt));
                    try (Connection conn = ds.getConnection()) {
                        switch (how) {
                            case "saveCursor" -> task.saveCursor(attempt);
                            case "once" -> task.once(attempt, String.class, () -> "done");
                            default -> {
                                conn.setAutoCommit(false);
                                OwnTransaction own = new OwnTransaction(conn, new ArrayList<>());
                                transaction.set(own);
                                try {
                                    task.complete();
                                } finally {
                                    transaction.remove();
                                    conn.commit(); // also if the handler goes on as if nothing had happened
                                    conn.setAutoCommit(true);
                                }
                                own.completions().forEach(completion -> completion.accept(true));
                            }
                        }
                        committed.add(attempt);
                    } catch (VardeException e) {
                        refused.add(attempt + ": " + e.getMessage());
                    }
                    return Decision.success();
                })).build()) {
            varde.start();
            long task = push(varde, "old-" + how, "k");
            await(() -> started.size() == 1);
            TestDb.update(ds, "UPDATE varde.run_queue SET node_id = NULL, claims = 0 WHERE task_id = " + task);
            await(() -> started.size() == 2);

            finish("first");
            await(() -> refused.size() + committed.size() == 1);
            assertThat(refused).containsExactly("first: Claim fenced: task " + task + " is no longer owned by this node");
            assertThat(count("SELECT count(*) FROM varde.run_queue WHERE claims = 1 AND system_meta IS NULL AND task_id = " + task)).isOne();
            finish("second");
            awaitDone(task);
            await(() -> !committed.isEmpty()); // the handler notes it after its commit
            assertThat(committed).containsExactly("second");
        }
    }

    private static void awaitUninterrupted(CountDownLatch latch) {
        for (;;) {
            try {
                latch.await();
                return;
            } catch (InterruptedException e) {
                // as some helpers that retry do
            }
        }
    }

    /** The node believes that it finished the task, so nothing but the look for lost claims can put it back. */
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void aTaskWhoseCompletionIsLostRunsAgain(boolean listens) throws Exception {
        String topic = "unfinished-" + listens;
        try (Varde varde = node("one", topic, 4, listens)) {
            await(() -> ((VardeEngine) varde).isListening() == listens);
            long task = push(varde, topic, "k");
            await(() -> started.size() == 1);
            TestDb.update(ds, "CREATE TABLE public.saved_" + listens + " AS SELECT * FROM varde.run_queue WHERE task_id = " + task);
            finish("one k");
            awaitDone(task);

            TestDb.update(ds, "DELETE FROM varde.task_outcome WHERE task_id = " + task);
            TestDb.update(ds, "INSERT INTO varde.run_queue SELECT * FROM public.saved_" + listens);
            if (listens) {
                assertThat(count("SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE query LIKE 'LISTEN %'"
                    + " AND datname = current_database()")).isEqualTo(1);
            } else {
                server.restarted();
            }
            awaitDone(task);
            assertThat(started).hasSize(2);
        }
    }

    /** The look for lost claims leaves out what still runs, and this task counts as finished when its handler ends. */
    @Test
    void aTaskWhoseCompletionIsLostWhileItsHandlerGoesOnRunsAgain() throws Exception {
        ThreadLocal<OwnTransaction> transaction = new ThreadLocal<>();
        TopicOptions options = TopicOptions.builder().concurrency(1).pollInterval(Duration.ofHours(1))
            .retention(Retention.allOutcomes(Duration.ofDays(1))).build();
        try (VardeEngine varde = (VardeEngine) Varde.builder(ds).nodeName("one").migrateSchema(false).listenNotifications(false)
                .heartbeatInterval(Duration.ofMinutes(5)).nodeLease(Duration.ofMinutes(20))
                .transactionBinding(() -> Optional.ofNullable(transaction.get()))
                .internalTopic(InternalTopic.of("goes-on", TestDb.STRING, options, task -> {
                    started.add(task.identifier());
                    latch("complete").await();
                    try (Connection conn = ds.getConnection()) {
                        conn.setAutoCommit(false);
                        OwnTransaction own = new OwnTransaction(conn, new ArrayList<>());
                        transaction.set(own);
                        task.complete();
                        conn.commit();
                        transaction.remove();
                        own.completions().forEach(completion -> completion.accept(true));
                        conn.setAutoCommit(true);
                    }
                    committed.add(task.identifier());
                    latch("end").await();
                    return Decision.success();
                })).build()) {
            varde.start();
            long task = push(varde, "goes-on", "k");
            await(() -> started.size() == 1);
            TestDb.update(ds, "CREATE TABLE public.saved_goes_on AS SELECT * FROM varde.run_queue WHERE task_id = " + task);
            finish("complete");
            await(() -> committed.size() == 1);

            TestDb.update(ds, "DELETE FROM varde.task_outcome WHERE task_id = " + task);
            TestDb.update(ds, "INSERT INTO varde.run_queue SELECT * FROM public.saved_goes_on");
            server.restarted();
            for (int i = 0; i < 4; i++) { // the node does not look at the next two
                varde.lease.heartbeat();
            }
            finish("end");
            await(varde.activeTasks::isEmpty);
            await(() -> !varde.workers.values().iterator().next().isBusy());
            varde.lease.heartbeat();
            varde.lease.heartbeat();
            awaitDone(task);
            assertThat(started).hasSize(2);
        }
    }

    /** What the handler has open, without a framework. */
    private record OwnTransaction(Connection conn, List<Consumer<Boolean>> completions) implements TransactionBinding.ActiveTransaction {
        @Override
        public Optional<Connection> connection() {
            return Optional.of(conn);
        }

        @Override
        public void afterCommit(Runnable action) {
            completions.add(_ -> action.run());
        }

        @Override
        public void afterCompletion(Consumer<Boolean> action) {
            completions.add(action);
        }
    }

    /** The queue has the claim of the first attempt while the second one runs. */
    @ParameterizedTest
    @ValueSource(strings = { "fails-once", "fails-once-leaving-nothing" })
    void aTaskWhoseLatestClaimIsLostRunsAgain(String key) throws Exception {
        String topic = "earlier-claim-" + key;
        try (Varde varde = node("one", topic, 4, false)) {
            long task = push(varde, topic, key);
            await(() -> started.size() == 2);
            TestDb.update(ds, "UPDATE varde.run_queue SET claims = 1 WHERE task_id = " + task);
            finish("one " + key);
            await(() -> count("SELECT count(*) FROM varde.run_queue WHERE task_id = " + task) == 0);
            assertThat(started).hasSizeGreaterThan(2);
            assertThat(outcomes).hasAtLeastOneElementOfType(TaskEvent.LostClaim.class);
        }
    }

    /** Slow claims leave out what is older than the tasks that they find, and that is where a lost id comes back. */
    @ParameterizedTest
    @EnumSource(names = { "SINGULAR", "FAIR" })
    void aTaskThatGetsALostIdRunsWhileClaimsLeaveOutOlderTasks(Ordering ordering) throws Exception {
        try (HikariDataSource slow = TestDb.create(8)) {
            TestDb.update(slow, "CREATE SCHEMA slow");
            TestDb.update(slow, """
                CREATE FUNCTION slow.clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE AS
                'SELECT pg_catalog.clock_timestamp() + interval ''25 milliseconds'''""");
            TestDb.update(slow,
                "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET search_path = slow, pg_catalog', current_database()); END $$");
            slow.getHikariPoolMXBean().softEvictConnections();
            AtomicInteger leaveOut = new AtomicInteger();
            JdbcProbe claims = new JdbcProbe();
            claims.after = sql -> leaveOut.addAndGet(
                sql.contains("claims = q.claims + 1") && sql.contains("(q.topic_id, q.task_id) >") ? 1 : 0);
            Set<String> ran = ConcurrentHashMap.newKeySet();
            TopicOptions options = TopicOptions.builder().ordering(ordering).concurrency(1).pollInterval(Duration.ofMillis(20)).build();
            try (Varde varde = Varde.builder(claims.wrap(slow)).nodeName("one").migrateSchema(false).listenNotifications(false)
                    .internalTopic(InternalTopic.of("mail", TestDb.STRING, options, task -> {
                        ran.add(task.identifier());
                        return Decision.success();
                    })).build()) {
                varde.start();
                long lost = push(varde, "mail", "lost");
                for (int i = 0; leaveOut.get() < 5; i++) {
                    String key = "k" + i;
                    push(varde, "mail", key);
                    await(() -> ran.contains(key));
                }
                TestDb.query(slow, "SELECT setval('varde.task_id_seq', " + lost + ", false)");
                assertThat(push(varde, "mail", "new")).isEqualTo(lost);
                await(() -> ran.contains("new"));
            }
        }
    }

    /** The registration of a node is gone, and the sequence is back where it was before that. */
    @Test
    void aNodeDoesNotGetTheIdOfALostOne() throws Exception {
        try (Varde one = node("one", "lost-node", 1, false)) {
            long lost = ((VardeEngine) one).nodeId();
            TestDb.update(ds, "DELETE FROM varde.node WHERE id = " + lost);
            TestDb.query(ds, "SELECT setval(pg_get_serial_sequence('varde.node', 'id'), " + lost + ", false)");
            try (Varde two = node("two", "lost-node", 1, false)) {
                assertThat(((VardeEngine) two).nodeId()).isNotEqualTo(lost);
                await(() -> ((VardeEngine) one).nodeId() != lost);
                await(() -> count("SELECT count(*) FROM varde.node WHERE name IN ('one', 'two') AND stopped_at IS NULL"
                    + " AND id IN (" + ((VardeEngine) one).nodeId() + ", " + ((VardeEngine) two).nodeId() + ")") == 2);
            }
        }
    }

    /** The topic is gone and another one is made before anyone misses it. */
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void aLostTopicComesBackAndNoOtherGetsItsTasks(boolean pushedFirst) throws Exception {
        String topic = "lost-topic-" + pushedFirst;
        String other = "other-topic-" + pushedFirst;
        try (Varde one = node("one", topic, 1, false)) {
            int lost = Objects.requireNonNull(((VardeEngine) one).topicIds.get(topic));
            TestDb.update(ds, "DELETE FROM varde.topic WHERE id = " + lost);
            TestDb.query(ds, "SELECT setval(pg_get_serial_sequence('varde.topic', 'id'), " + lost + ", false)");
            try (Varde _ = node("two", other, 1, false)) {
                if (!pushedFirst) {
                    await(() -> count("SELECT count(*) FROM varde.topic WHERE name = '" + topic + "'") == 1);
                }
                long task = push(one, topic, "succeeds");
                await(() -> !started.isEmpty());
                assertThat(started).containsExactly("one succeeds");
                finish("one succeeds");
                awaitDone(task);
                await(() -> count("SELECT count(*) FROM varde.node n JOIN varde.topic t ON t.id = ANY (n.topics) WHERE t.name = '"
                    + topic + "' AND n.stopped_at IS NULL") == 1);
            }
        }
    }

    private Varde node(String name, String topic, int concurrency, boolean listens) {
        // What leaves nothing behind is finished by a statement of its own
        Retention retention = topic.endsWith("leaving-nothing") ? Retention.none() : Retention.allOutcomes(Duration.ofDays(1));
        TopicOptions.Builder options = TopicOptions.builder().concurrency(concurrency).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(10), Duration.ofMillis(10))).retention(retention);
        Varde varde = Varde.builder(ds).nodeName(name).migrateSchema(false).listenNotifications(listens)
            .heartbeatInterval(Duration.ofMillis(100)).nodeLease(Duration.ofSeconds(10)).shutdownDrainTimeout(Duration.ofSeconds(1))
            .observer(new VardeObserver() {
                @Override
                public void onEvent(TaskEvent event) {
                    if (event instanceof TaskEvent.Outcome outcome) {
                        outcomes.add(outcome);
                    }
                }
            })
            .internalTopic(InternalTopic.of(topic, String.class, options.build(), task -> handle(name, task))).build();
        varde.start();
        return varde;
    }

    private Decision handle(String node, Task<String> task) throws InterruptedException {
        String key = task.identifier();
        String attempt = node + " " + key;
        started.add(attempt);
        if (key.startsWith("fails-once") && started.size() == 1) {
            throw new IllegalStateException("simulated");
        }
        latch(attempt).await();
        if (key.equals("fails")) {
            throw new IllegalStateException("simulated");
        }
        if (!key.startsWith("succeeds") && !key.startsWith("fails-once")) { // these two commit without a transaction of their own
            task.onCommit(_ -> committed.add(attempt));
        }
        return Decision.success();
    }

    private void finish(String attempt) {
        latch(attempt).countDown();
    }

    private CountDownLatch latch(String attempt) {
        return mayFinish.computeIfAbsent(attempt, _ -> new CountDownLatch(1));
    }

    private static long push(Varde varde, String topic, String key) {
        return varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, key, "v")).taskId();
    }

    private static void awaitDone(long task) throws InterruptedException {
        await(() -> count("SELECT count(*) FROM varde.task_outcome WHERE outcome = 1 AND task_id = " + task) == 1);
    }

    private static long count(String sql) {
        try {
            return TestDb.query(ds, sql);
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }
}
