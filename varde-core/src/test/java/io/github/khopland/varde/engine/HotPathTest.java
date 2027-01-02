package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.PGConnection;

import static org.assertj.core.api.Assertions.assertThat;

/** Round trips of the hot path, and that no task waits for a poll. Workers here poll once an hour. */
class HotPathTest {

    private static HikariDataSource ds;

    private final JdbcProbe probe = new JdbcProbe();

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(20);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    @ParameterizedTest
    @EnumSource(Ordering.class)
    void eachBatchIsCompletedAndTheNextClaimedInOneRoundTrip(Ordering ordering) throws Exception {
        String topic = "budget-" + ordering;
        TopicOptions options = options(1, 10).ordering(ordering).build();
        TestDb.seed(ds, topic, options, keys(100));
        AtomicInteger round = new AtomicInteger();
        probe.before = sql -> round.addAndGet(isClaim(sql) ? 1 : 0);
        try (Varde varde = engine(topic, options, _ -> Decision.success())) {
            varde.start();
            TestDb.await(() -> left(topic) == 0);
        }
        assertThat(round.get()).as("ten claims of ten tasks, and what finds that there are no more").isBetween(11, 13);
        assertThat(probe.commits).as("the statements commit on their own").hasValueLessThanOrEqualTo(3);
    }

    @Test
    void pushesHeartbeatsAndHousekeepingAreOneRoundTripEach() {
        String topic = "single";
        try (Varde varde = Varde.builder(probe.wrap(ds)).nodeName("n").migrateSchema(false).listenNotifications(false)
                .internalTopic(InternalTopic.producerOnly(topic, TestDb.STRING, TopicOptions.defaults())).build()) {
            varde.start();
            assertThat(roundTrips(() -> varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, "k", "v")))).isEqualTo(1);
            assertThat(roundTrips(() -> varde.pushAll(IntStream.range(0, 500)
                .mapToObj(i -> TaskDraft.ofInternal(topic, TestDb.STRING, "k" + i, "v")).toList()))).isEqualTo(1);
            assertThat(roundTrips(((VardeEngine) varde).lease::heartbeat)).isEqualTo(1);
            assertThat(roundTrips(varde::health)).isEqualTo(1);
        }
    }

    /** Counts only this thread, because the engine keeps house meanwhile. A commit is a round trip too. */
    private int roundTrips(Runnable work) {
        Thread self = Thread.currentThread();
        AtomicInteger count = new AtomicInteger();
        probe.before = _ -> count.addAndGet(Thread.currentThread() == self ? 1 : 0);
        probe.onCommit = probe.before;
        work.run();
        return count.get();
    }

    /** A slot that takes one task runs it on its own thread, so another slot has to claim the next one meanwhile. */
    @ParameterizedTest
    @EnumSource(Ordering.class)
    void tasksPushedTogetherAllStartAtOnce(Ordering ordering) throws Exception {
        String topic = "together-" + ordering;
        TopicOptions options = options(8, 1).ordering(ordering).build();
        CountDownLatch started = new CountDownLatch(8);
        CountDownLatch release = new CountDownLatch(1);
        try (Varde varde = engine(topic, options, _ -> {
            started.countDown();
            release.await();
            return Decision.success();
        })) {
            varde.start();
            varde.pushAll(IntStream.range(0, 8).mapToObj(i -> TaskDraft.ofInternal(topic, TestDb.STRING, "k" + i, "v")).toList());
            assertThat(started.await(20, TimeUnit.SECONDS)).isTrue();
            release.countDown();
        }
    }

    @Test
    void busySlotsShareRoundTrips() throws Exception {
        String topic = "shared";
        TopicOptions options = options(64, 1).build();
        TestDb.seed(ds, topic, options, keys(1_000));
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger most = new AtomicInteger();
        AtomicInteger roundTrips = new AtomicInteger();
        AtomicBoolean failOnce = new AtomicBoolean(true);
        Set<Long> handled = ConcurrentHashMap.newKeySet();
        AtomicInteger runs = new AtomicInteger();
        probe.before = sql -> {
            if (isClaim(sql)) {
                most.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
                if (roundTrips.incrementAndGet() > 20 && failOnce.getAndSet(false)) {
                    inFlight.decrementAndGet();
                    throw new SQLException("the claim is to blame", "XX000");
                }
                Thread.sleep(1); // what a network takes
            }
        };
        probe.after = sql -> inFlight.addAndGet(isClaim(sql) ? -1 : 0);
        try (Varde varde = engine(topic, options, task -> {
            runs.incrementAndGet();
            handled.add(task.id());
            return Decision.success();
        })) {
            varde.start();
            TestDb.await(() -> left(topic) == 0);
        }
        assertThat(handled).hasSize(1_000);
        assertThat(runs).as("a failed claim costs no task its commit").hasValue(1_000);
        assertThat(most.get()).isLessThanOrEqualTo(4);
        assertThat(roundTrips.get()).as("for a thousand claims and commits").isLessThan(500);
    }

    /** FIFO claims go on from the last one. Ids are given out before a push commits, so a task can turn up behind it. */
    @Test
    void aTaskThatCommitsBehindTheClaimsIsFound() throws Exception {
        String topic = "behind";
        TopicOptions options = options(2, 2).build();
        Set<String> handled = ConcurrentHashMap.newKeySet();
        try (Varde varde = engine(topic, options, task -> {
            handled.add(task.identifier());
            return Decision.success();
        }); Connection late = ds.getConnection()) {
            TestDb.seed(ds, topic, options, "first");
            late.setAutoCommit(false);
            try (Varde other = Varde.builder(ds).nodeName("other").migrateSchema(false).listenNotifications(false).producerOnly()
                    .internalTopic(InternalTopic.producerOnly(topic, TestDb.STRING, options)).build()) {
                other.start();
                other.on(late).push(TaskDraft.ofInternal(topic, TestDb.STRING, "late", "v"));
            }
            TestDb.seed(ds, topic, options, keys(50));
            // Old enough for the claims to move past them at once
            TestDb.update(ds, "UPDATE varde.run_queue SET created_at = now() - interval '1 minute'");
            varde.start();
            TestDb.await(() -> handled.size() == 51);
            late.commit();
            late.setAutoCommit(true);
            TestDb.await(() -> handled.contains("late"));
        }
    }

    @Test
    void tasksOfAClaimWhoseAnswerGotLostArePutBack() throws Exception {
        String topic = "lost";
        TopicOptions options = options(1, 5).build();
        TestDb.seed(ds, topic, options, keys(5));
        AtomicBoolean loseOnce = new AtomicBoolean(true);
        probe.after = sql -> {
            if (isClaim(sql) && loseOnce.getAndSet(false)) {
                throw new SQLException("connection reset", "08006");
            }
        };
        AtomicInteger handled = new AtomicInteger();
        try (Varde varde = engine(topic, options, _ -> {
            handled.incrementAndGet();
            return Decision.success();
        })) {
            varde.start();
            VardeEngine engine = (VardeEngine) varde;
            TestDb.await(() -> engine.lease.suspectLost);
            engine.lease.heartbeat();
            assertThat(handled).as("the first look may race with a claim").hasValue(0);
            engine.lease.heartbeat();
            TestDb.await(() -> handled.get() == 5 && left(topic) == 0);
        }
    }

    /** While a session waits for a lock, Postgres does not notice that its client is gone, and commits the claim later. */
    @Test
    void aClaimThatCommitsLongAfterItsConnectionBrokeIsPutBack() throws Exception {
        String topic = "late";
        TopicOptions options = options(1, 1).build();
        AtomicReference<Connection> claiming = new AtomicReference<>();
        CountDownLatch mayClaimAgain = new CountDownLatch(1);
        CountDownLatch handled = new CountDownLatch(1);
        try (VardeEngine varde = (VardeEngine) Varde.builder(probe.wrap(ds)).nodeName("n").migrateSchema(false)
                .listenNotifications(false).heartbeatInterval(Duration.ofMinutes(5)).nodeLease(Duration.ofMinutes(20))
                .internalTopic(InternalTopic.of(topic, String.class, options, _ -> {
                    handled.countDown();
                    return Decision.success();
                })).build(); Connection other = ds.getConnection()) {
            varde.start();
            TopicWorker<?> worker = varde.workers.values().iterator().next();
            TestDb.await(() -> !worker.isBusy());
            TestDb.seed(ds, topic, options, "k");
            probe.before = sql -> {
                if (isClaim(sql) && !claiming.compareAndSet(null, probe.connection.get())) {
                    mayClaimAgain.await();
                }
            };
            other.setAutoCommit(false);
            try (Statement lock = other.createStatement()) {
                lock.execute("LOCK TABLE varde.run_queue IN SHARE MODE"); // as CREATE INDEX does
            }
            varde.wakeAll();
            TestDb.await(() -> claiming.get() != null);
            int session = claiming.get().unwrap(PGConnection.class).getBackendPID();
            TestDb.await(() -> count("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND pid = " + session) == 1);
            claiming.get().abort(Runnable::run);
            TestDb.await(() -> varde.lease.suspectLost);
            for (int i = 0; i < 3; i++) {
                varde.lease.heartbeat();
            }
            assertThat(count("SELECT count(*) FROM varde.run_queue WHERE node_id = " + varde.nodeId())).as("so these have found nothing").isZero();

            other.rollback();
            other.setAutoCommit(true);
            TestDb.await(() -> count("SELECT count(*) FROM varde.run_queue WHERE claims = 1 AND node_id = " + varde.nodeId()) == 1);
            mayClaimAgain.countDown();
            varde.lease.heartbeat();
            varde.lease.heartbeat();
            assertThat(handled.await(10, TimeUnit.SECONDS)).isTrue();
        } finally {
            mayClaimAgain.countDown();
        }
    }

    /** The same when the claim came along with a commit. */
    @Test
    void aTaskThatWasClaimedWithACommitWhoseAnswerGotLostIsPutBack() throws Exception {
        String topic = "lost-with-commit";
        TopicOptions options = options(1, 1).build();
        TestDb.seed(ds, topic, options, "first", "second");
        AtomicInteger claims = new AtomicInteger();
        probe.after = sql -> {
            if (isClaim(sql) && claims.incrementAndGet() == 2) {
                throw new SQLException("connection reset", "08006");
            }
        };
        Set<String> handled = ConcurrentHashMap.newKeySet();
        try (VardeEngine varde = (VardeEngine) engine(topic, options, task -> {
            handled.add(task.identifier());
            return Decision.success();
        })) {
            varde.start();
            TopicWorker<?> worker = varde.workers.values().iterator().next();
            TestDb.await(() -> claims.get() >= 2 && !worker.isBusy());
            assertThat(handled).containsExactly("first");
            varde.lease.heartbeat();
            varde.lease.heartbeat();
            TestDb.await(() -> handled.contains("second") && left(topic) == 0);
        }
    }

    @Test
    void aClaimThatGetsLostWhileTheNodeLooksForLostOnesIsPutBack() throws Exception {
        assertThat(heartbeatsUntilALostClaimIsPutBack("lost-meanwhile")).as("one that misses it, and two that see it").isEqualTo(3);
    }

    @Test
    void aLostClaimIsPutBackLaterIfThatFails() throws Exception {
        AtomicBoolean failOnce = new AtomicBoolean(true);
        probe.before = sql -> {
            if (sql.contains("picked") && failOnce.getAndSet(false)) {
                throw new SQLException("connection reset", "08006");
            }
        };
        assertThat(heartbeatsUntilALostClaimIsPutBack("lost-twice")).isEqualTo(5);
        assertThat(failOnce).isFalse();
    }

    /** Loses a claim right after a heartbeat has looked for lost ones for the first time. */
    private int heartbeatsUntilALostClaimIsPutBack(String topic) throws Exception {
        try (Varde varde = Varde.builder(ds).nodeName(topic).migrateSchema(false).listenNotifications(false)
                .heartbeatDataSource(probe.wrap(ds)).heartbeatInterval(Duration.ofMinutes(5)).nodeLease(Duration.ofMinutes(20))
                .internalTopic(InternalTopic.of(topic, String.class, options(1, 1).build(), _ -> Decision.success())).build()) {
            varde.start();
            NodeLease lease = ((VardeEngine) varde).lease;
            long task = varde.push(TaskDraft.builderInternal(topic, TestDb.STRING, "k").delay(Duration.ofHours(1)).build()).taskId();
            AtomicBoolean loseOnce = new AtomicBoolean(true);
            probe.after = sql -> {
                if (sql.contains("<> ALL") && loseOnce.getAndSet(false)) {
                    TestDb.update(ds, "UPDATE varde.run_queue SET stage = 0, claims = 1, node_id = " + lease.id + " WHERE task_id = " + task);
                    lease.suspectLost = true;
                }
            };
            lease.suspectLost = true; // so that it looks
            for (int heartbeats = 1; heartbeats <= 10; heartbeats++) {
                lease.heartbeat();
                // Once it is back, a worker may claim it again at once, which raises its claims
                if (TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE claims = 1 AND node_id = " + lease.id) == 0) {
                    return heartbeats;
                }
            }
            return Integer.MAX_VALUE;
        }
    }

    private Varde engine(String topic, TopicOptions options, TaskHandler<String> handler) {
        return Varde.builder(probe.wrap(ds)).nodeName("n").migrateSchema(false).listenNotifications(false)
            .internalTopic(InternalTopic.of(topic, String.class, options, handler)).build();
    }

    private static TopicOptions.Builder options(int slots, int batch) {
        return TopicOptions.builder().concurrency(slots * batch).batchSize(batch).pollInterval(Duration.ofHours(1));
    }

    static boolean isClaim(String sql) {
        return sql.contains("claims = q.claims + 1");
    }

    private static String[] keys(int count) {
        return IntStream.range(0, count).mapToObj(i -> "k" + i).toArray(String[]::new);
    }

    private static long left(String topic) {
        return count("SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id WHERE t.name = '" + topic + "'");
    }

    private static long count(String sql) {
        try {
            return TestDb.query(ds, sql);
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }
}
