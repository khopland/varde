package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/** What housekeeping finds to do. The node has not started, so that nothing else does any of it. */
class HousekeeperTest {

    private HikariDataSource ds;
    private VardeEngine varde;
    private final JdbcProbe probe = new JdbcProbe();
    private final List<String> heard = new CopyOnWriteArrayList<>();

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(5);
        varde = (VardeEngine) node().build();
        TestDb.seed(ds, "mail", TopicOptions.defaults(), "seed");
        TestDb.update(ds, "DELETE FROM varde.run_queue");
    }

    @AfterEach
    void closePool() {
        varde.close();
        ds.close();
    }

    private Varde.Builder node() {
        return Varde.builder(probe.wrap(ds)).nodeName("n").migrateSchema(false).listenNotifications(false).observer(new VardeObserver() {
            @Override
            public void onHousekeep(int promoted, int expired, int requeued) {
                heard.add(promoted + " " + expired + " " + requeued);
            }
        });
    }

    /** Adds tasks to the queue, each with these columns besides. */
    private void queue(int tasks, String columns, String values) throws SQLException {
        assertThat(TestDb.update(ds, "INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, identifier, " + columns
            + ") SELECT nextval('varde.task_id_seq'), id, now(), now() - interval '1 second', 'k' || i, " + values
            + " FROM varde.topic, generate_series(1, " + tasks + ") i WHERE name = 'mail'")).isEqualTo(tasks);
    }

    private void finished(int tasks, int outcome, String age) throws SQLException {
        assertThat(TestDb.update(ds, "INSERT INTO varde.task_outcome (task_id, topic_id, created_at, completed_at, claims, failures, outcome, identifier)"
            + " SELECT nextval('varde.task_id_seq'), id, now(), now() - interval '" + age + "', 1, 1, " + outcome + ", 'k'"
            + " FROM varde.topic, generate_series(1, " + tasks + ") i WHERE name = 'mail'")).isEqualTo(tasks);
    }

    /** Returns the id of a node that is gone. */
    private long goneNode(String expired, String stopped) throws SQLException {
        return TestDb.query(ds, "WITH n AS (INSERT INTO varde.node (name, started_at, heartbeat_at, expires_at, stopped_at) VALUES "
            + "('gone', now(), now(), now() - interval '" + expired + "', " + stopped + ") RETURNING id) SELECT id FROM n");
    }

    private long count(String where) throws SQLException {
        return TestDb.query(ds, "SELECT count(*) FROM varde." + where);
    }

    @Test
    void itTellsWhatItDid() throws Exception {
        assertThat(varde.runHousekeepingOnce()).isZero();
        assertThat(heard).isEmpty();
        queue(1, "stage", "2");
        assertThat(varde.runHousekeepingOnce()).isEqualTo(1);
        queue(2, "expires_at", "now() - interval '1 second'");
        assertThat(varde.runHousekeepingOnce()).isEqualTo(2);
        queue(3, "claims, node_id", "1, " + goneNode("1 second", "NULL"));
        assertThat(varde.runHousekeepingOnce()).isEqualTo(3);
        assertThat(heard).as("promoted, expired, put back").containsExactly("1 0 0", "0 2 0", "0 0 3");
        assertThat(count("run_queue WHERE stage = 0 AND node_id IS NULL")).isEqualTo(1 + 3);
    }

    /** Runs {@code work} while an open transaction has locked what {@code sql} changes. */
    private void whileLocked(String sql, Executable work) throws SQLException {
        try (Connection other = ds.getConnection()) {
            other.setAutoCommit(false);
            try (Statement st = other.createStatement()) {
                assertThat(st.executeUpdate(sql)).isPositive();
            }
            assertTimeoutPreemptively(Duration.ofSeconds(10), work);
            other.rollback();
        }
    }

    /** An open transaction, such as one that sent a signal, holds up the task that it has locked and no other. */
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void aLockedTaskOfADeadNodeHoldsUpNothingElse(boolean found) throws Exception {
        long dead = goneNode("1 second", found ? "now()" : "NULL");
        queue(3, "stage, claims, node_id", "1, 1, " + dead);
        queue(1, "stage", "2");
        whileLocked("UPDATE varde.run_queue SET priority = 0 WHERE identifier = 'k2'", () -> {
            if (found) {
                varde.housekeeper.sweep();
            }
            varde.runHousekeepingOnce();
            assertThat(count("run_queue WHERE stage = 0 AND node_id IS NULL")).isEqualTo(2 + 1);
            varde.runHousekeepingOnce();
            // Longer than a sweep looks for what a stopped node left
            TestDb.update(ds, "UPDATE varde.node SET stopped_at = now() - interval '1 hour'");
            varde.housekeeper.sweep();
        });
        assertThat(varde.runHousekeepingOnce()).isEqualTo(1);
        assertThat(count("run_queue WHERE stage = 0 AND node_id IS NULL AND lease_requeues = 1")).isEqualTo(3);
        assertThat(varde.runHousekeepingOnce()).isZero();
    }

    /** It is not taken from a node that got it in the meantime. */
    @Test
    void aLockedTaskThatSomeoneElseTookIsLeftAlone() throws Exception {
        queue(1, "stage, claims, node_id", "1, 1, " + goneNode("1 second", "NULL"));
        whileLocked("UPDATE varde.run_queue SET priority = 0", () -> varde.runHousekeepingOnce());
        TestDb.update(ds, "UPDATE varde.run_queue SET claims = 2");
        assertThat(varde.runHousekeepingOnce()).isZero();
        assertThat(count("run_queue WHERE claims = 2 AND node_id IS NOT NULL")).isEqualTo(1);
    }

    /** A push to a batch locks the batch, which counts the members that end. */
    @Test
    void aLockedBatchHoldsUpOnlyItsOwnMembersThatEnd() throws Exception {
        long batch = TestDb.query(ds, "WITH b AS (INSERT INTO varde.task_batch (name, created_at, total_count, pending_count)"
            + " VALUES ('b', now(), 4, 4) RETURNING batch_id) SELECT batch_id FROM b");
        long dead = goneNode("1 second", "NULL");
        queue(1, "batch_id, expires_at", batch + ", now() - interval '1 second'");
        queue(1, "expires_at", "now() - interval '1 second'");
        queue(1, "batch_id, stage, claims, node_id", batch + ", 1, 1, " + dead);
        queue(1, "batch_id, stage, claims, node_id, cancel_requested_at", batch + ", 1, 1, " + dead + ", now()");
        queue(1, "batch_id, stage, claims, node_id, lease_requeues", batch + ", 1, 1, " + dead + ", 5");
        whileLocked("UPDATE varde.task_batch SET total_count = 5", () ->
            assertThat(varde.runHousekeepingOnce()).as("the other that expired, and the one that runs again").isEqualTo(2));
        assertThat(varde.runHousekeepingOnce()).isEqualTo(3);
        assertThat(TestDb.query(ds, "SELECT pending_count * 1000 + expired_count * 100 + cancelled_count * 10 + dead_letter_count"
            + " FROM varde.task_batch")).isEqualTo(1_111);
    }

    @Test
    void itPurgesInAsManyRoundsAsItTakes() throws Exception {
        finished(10_001, 1, "1 day");
        finished(1, 2, "1 day");
        assertThat(varde.purgeOnce()).isEqualTo(10_001);
        assertThat(count("task_outcome")).as("cancelled tasks are kept for a week").isEqualTo(1);
    }

    /** Retries and scheduled tasks don't wait until it has removed millions. */
    @Test
    void aLongPurgeLetsWhatIsDueGoFirst() throws Exception {
        finished(10_001, 1, "1 day");
        queue(1, "stage", "2");
        List<Long> leftToPurge = new CopyOnWriteArrayList<>();
        VardeObserver observer = new VardeObserver() {
            @Override
            public void onHousekeep(int promoted, int expired, int requeued) {
                try {
                    leftToPurge.add(count("task_outcome"));
                } catch (SQLException e) {
                    throw new AssertionError(e);
                }
            }
        };
        try (VardeEngine sweeper = (VardeEngine) node().nodeName("sweeper").observer(observer).build()) {
            sweeper.housekeeper.sweep();
        }
        assertThat(leftToPurge).as("when it made the task ready").containsExactly(5_001L);
        assertThat(count("run_queue WHERE stage = 0")).isEqualTo(1);
        assertThat(count("task_outcome")).isZero();
    }

    /** Nor until it has cancelled a large batch, whose canceller died halfway. */
    @Test
    void cancellingALargeBatchLetsWhatIsDueGoFirst() throws Exception {
        long batch = TestDb.query(ds, "WITH b AS (INSERT INTO varde.task_batch (name, created_at, completed_at, state, total_count, "
            + "pending_count) VALUES ('b', now(), now(), 3, 2001, 2001) RETURNING batch_id) SELECT batch_id FROM b");
        queue(2 * BatchStore.CANCEL_LIMIT + 1, "batch_id", "" + batch);
        queue(1, "stage", "2");
        List<Long> leftToCancel = new CopyOnWriteArrayList<>();
        VardeObserver observer = new VardeObserver() {
            @Override
            public void onHousekeep(int promoted, int expired, int requeued) {
                try {
                    leftToCancel.add(count("run_queue WHERE batch_id IS NOT NULL"));
                } catch (SQLException e) {
                    throw new AssertionError(e);
                }
            }
        };
        try (VardeEngine sweeper = (VardeEngine) node().nodeName("sweeper").observer(observer).build()) {
            sweeper.housekeeper.sweep();
        }
        assertThat(leftToCancel).as("when it made the task ready").containsExactly(BatchStore.CANCEL_LIMIT + 1L);
        assertThat(count("run_queue WHERE stage = 0")).isEqualTo(1);
        assertThat(count("run_queue WHERE batch_id IS NOT NULL")).isZero();
    }

    /** Only a node's first sweep removes what is left of deleted topics, so nothing else should end it. */
    @Test
    void aLongPurgeGoesOnWhenWhatIsDueFails() throws Exception {
        finished(10_001, 1, "1 day");
        queue(1, "stage", "2");
        TestDb.update(ds, """
            CREATE FUNCTION varde.refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$""");
        TestDb.update(ds, "CREATE TRIGGER refuse BEFORE UPDATE ON varde.run_queue FOR EACH ROW EXECUTE FUNCTION varde.refuse()");
        varde.housekeeper.sweep();
        assertThat(count("run_queue WHERE stage = 0")).as("what became ready").isZero();
        assertThat(count("task_outcome")).isZero();
    }

    /** The time until the next task is due counts from when it was read, not from the end of the sweep. */
    @Test
    void aTaskThatFallsDueDuringASweepIsReadyRightAfter() throws Exception {
        long due = 2_000;
        AtomicBoolean queued = new AtomicBoolean();
        AtomicLong swept = new AtomicLong();
        JdbcProbe slow = new JdbcProbe();
        slow.before = sql -> {
            if (sql.contains("wake_at") && queued.compareAndSet(false, true)) {
                queue(1, "stage", "2");
                TestDb.update(ds, "UPDATE varde.run_queue SET run_at = now() + interval '" + due + " ms'");
            } else if (sql.contains("DELETE FROM varde.admin_action")) { // the last thing that a sweep deletes
                TestDb.awaitQuery(ds, "SELECT count(*) FROM varde.run_queue WHERE run_at > now()", 0);
                swept.compareAndSet(0, System.nanoTime());
            }
        };
        try (VardeEngine node = (VardeEngine) Varde.builder(slow.wrap(ds)).nodeName("w").migrateSchema(false).listenNotifications(false)
                .internalTopic(InternalTopic.of("mail", TestDb.STRING, TopicOptions.defaults(), _ -> Decision.success())).build()) {
            node.start();
            TestDb.await(() -> swept.get() != 0 && isQueueEmpty());
            assertThat(Duration.ofNanos(System.nanoTime() - swept.get())).isLessThan(Duration.ofMillis(due));
        }
    }

    @Test
    void itPrunesWhatNobodyLooksUpAnyMore() throws Exception {
        long busy = goneNode("1 year", "NULL");
        queue(1, "node_id", "" + busy);
        goneNode("1 year", "NULL");
        goneNode("1 hour", "now() - interval '1 year'");
        goneNode("1 hour", "NULL");
        for (int i = 0; i < 4; i++) {
            varde.batches().pushAll("b", List.of(), TaskDraft.ofInternal("mail", TestDb.STRING, "done", "v"));
        }
        TestDb.update(ds, "UPDATE varde.task_batch SET completed_at = now() - interval '1 year' "
            + "WHERE batch_id > (SELECT min(batch_id) FROM varde.task_batch)");
        for (int i = 0; i < 6; i++) {
            varde.admin().topic("mail").pause("" + i, null);
            varde.admin().topic("mail").resume();
        }
        long actions = count("admin_action");
        assertThat(TestDb.update(ds, "UPDATE varde.admin_action SET at = now() - interval '10 years' WHERE detail IS NOT NULL")).isEqualTo(6);
        assertThat(varde.housekeeper.prune()).as("2 nodes, 3 batches and 6 actions").isEqualTo(11);
        assertThat(count("node")).isEqualTo(2);
        assertThat(count("task_batch")).isEqualTo(1);
        assertThat(count("admin_action")).isEqualTo(actions - 6);
        assertThat(varde.housekeeper.prune()).isZero();
    }

    /** Whatever nobody waits for, twice a minute. */
    @Test
    void aSweepDoesEverythingThatIsLeft() throws Exception {
        queue(1, "claims, node_id", "1, 4711"); // of a node that is long forgotten
        finished(1, TaskStore.DEAD, "1 minute");
        finished(1, 1, "1 day");
        goneNode("1 year", "NULL");
        long batch = varde.batches().pushAll("b", List.of(), TaskDraft.ofInternal("mail", TestDb.STRING, "done", "v")).batchId();
        TestDb.update(ds, "UPDATE varde.task_batch SET state = 1, completed_at = NULL");
        TestDb.seed(ds, "other", TopicOptions.builder().settingsVersion(1).build(), "k");
        TestDb.seed(ds, "other", TopicOptions.builder().settingsVersion(2).ordering(Ordering.SINGULAR).build());
        TestDb.update(ds, "UPDATE varde.run_queue SET lane_key = NULL, run_at = now() - interval '1 hour'");
        try (CapturedLog log = new CapturedLog()) {
            varde.housekeeper.sweep();
            assertThat(log.lines("Tasks wait on topics that no running node handles", "\"other\" (1)")).hasSize(1);
        }
        assertThat(count("run_queue WHERE node_id IS NOT NULL")).as("tasks of the forgotten node").isZero();
        assertThat(count("run_queue WHERE lane_key = identifier")).as("tasks that got a key for the new ordering").isEqualTo(1);
        assertThat(varde.batches().get(batch).orElseThrow().state()).isEqualTo(BatchInfo.State.COMPLETED);
        assertThat(count("task_outcome WHERE outcome = 1")).as("purged").isZero();
        assertThat(count("task_outcome WHERE outcome = " + TaskStore.DEAD)).as("dead letters stay").isEqualTo(1);
        assertThat(count("node")).isZero();

        queue(1, "claims, node_id", "1, 4712");
        varde.housekeeper.sweep();
        assertThat(count("run_queue WHERE node_id IS NOT NULL")).as("reads the whole queue only the first time").isEqualTo(1);
        long stopped = goneNode("1 minute", "now() - interval '1 minute'");
        varde.housekeeper.sweep();
        assertThat(count("run_queue WHERE node_id IS NOT NULL")).as("and after a node has stopped").isZero();
        assertThat(count("node WHERE id = " + stopped)).isEqualTo(1);
    }

    /** One part that fails does not keep the others from their work, and the loop goes on. */
    @Test
    void aFailureIsLoggedAndTriedAgain() throws Exception {
        TopicOptions options = TopicOptions.builder().pollInterval(Duration.ofHours(1)).build();
        try (CapturedLog log = new CapturedLog(); VardeEngine node = (VardeEngine) node()
                .internalTopic(InternalTopic.of("work", TestDb.STRING, options, _ -> Decision.success())).build()) {
            node.start();
            TestDb.await(() -> node.workers.values().stream().noneMatch(TopicWorker::isBusy));
            assertThat(log.lines("Housekeeping failed")).isEmpty();
            probe.before = sql -> {
                if (sql.contains("wake_at")) {
                    throw new SQLException("simulated");
                }
            };
            node.housekeeper.dueIn(Duration.ZERO);
            TestDb.await(() -> !log.lines("Housekeeping failed", "simulated").isEmpty());
            probe.before = JdbcProbe.Hook.NONE;
            int failures = log.lines("Housekeeping failed").size();
            // The wait before a due task is as short as it gets
            node.pushAll(IntStream.range(0, 20).mapToObj(i -> TaskDraft.ofInternal("work", TestDb.STRING, "k" + i, "v").toBuilder()
                .delay(Duration.ofMillis(10 * i)).build()).toList());
            TestDb.await(() -> node.admin().topic("work").stats().scheduled() + node.admin().topic("work").stats().ready()
                + node.admin().topic("work").stats().active() == 0);
            node.close();
            assertThat(log.lines("Housekeeping failed")).hasSize(failures);
        }
    }

    /** A node with the lowest possible id, which is the leader as long as it lives, and does nothing. */
    private void leaderThatDoesNothing() throws SQLException {
        TestDb.update(ds, "INSERT INTO varde.node (id, name, topics, started_at, heartbeat_at, expires_at) OVERRIDING SYSTEM VALUE "
            + "VALUES (1, 'leader', '{}', now(), now(), now() + interval '1 hour')");
    }

    private VardeEngine worker(List<String> statements) {
        JdbcProbe sent = new JdbcProbe();
        sent.before = statements::add;
        VardeEngine engine = (VardeEngine) Varde.builder(sent.wrap(ds)).nodeName("w").migrateSchema(false).listenNotifications(false)
            .heartbeatInterval(Duration.ofMinutes(1)).nodeLease(Duration.ofMinutes(5))
            .internalTopic(InternalTopic.of("mail", TestDb.STRING, TopicOptions.defaults(), _ -> Decision.success())).build();
        engine.start();
        return engine;
    }

    private boolean isQueueEmpty() {
        try {
            return count("run_queue") == 0;
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static long sweeps(List<String> statements) {
        return statements.stream().filter(sql -> sql.contains("DELETE FROM varde.admin_action")).count();
    }

    private static long ticks(List<String> statements) {
        return statements.stream().filter(sql -> sql.contains("wake_at")).count();
    }

    /** What a node left behind that stopped halfway must not wait until the leader happens to change. */
    @Test
    void everyNodeSweepsWhenItStartsAndAfterThatTheLeaderDoes() throws Exception {
        leaderThatDoesNothing();
        List<String> statements = new CopyOnWriteArrayList<>();
        try (VardeEngine follower = worker(statements)) {
            assertThat(follower.lease.isLeader()).isFalse();
            TestDb.await(() -> sweeps(statements) == 1);
            for (int i = 0; i < 3; i++) {
                long before = ticks(statements);
                follower.housekeeper.dueIn(Duration.ZERO);
                TestDb.await(() -> ticks(statements) > before);
            }
            assertThat(sweeps(statements)).isOne();
        }
    }

    /** Otherwise what the last leader left, such as a batch to complete, waits for another half a minute. */
    @Test
    void aNodeLooksAtOnceWhenItBecomesTheLeader() throws Exception {
        leaderThatDoesNothing();
        List<String> statements = new CopyOnWriteArrayList<>();
        try (VardeEngine follower = worker(statements)) {
            TestDb.await(() -> sweeps(statements) == 1);
            follower.lease.heartbeat();
            long before = ticks(statements);
            TestDb.update(ds, "UPDATE varde.node SET expires_at = now() WHERE id = 1");
            long start = System.nanoTime();
            follower.lease.heartbeat();
            assertThat(follower.lease.isLeader()).isTrue();
            TestDb.await(() -> ticks(statements) > before);
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(15));
        }
    }

    @Test
    void anotherNodeDoesWhatIsDueIfTheLeaderDoesNot() throws Exception {
        leaderThatDoesNothing();
        List<String> statements = new CopyOnWriteArrayList<>();
        try (VardeEngine follower = worker(statements)) {
            TestDb.await(() -> sweeps(statements) == 1);
            queue(1, "stage", "2");
            long start = System.nanoTime();
            follower.housekeeper.heardOfDueAt(follower.now());
            TestDb.await(this::isQueueEmpty);
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThan(Duration.ofMillis(Housekeeper.STANDBY_MS));
        }
    }

    @Test
    void theLeaderSweepsTwiceAMinuteAndTheOthersSeldom() {
        long due = Duration.ofSeconds(30).toNanos();
        assertThat(Housekeeper.isSweepDue(due - 1, true)).isFalse();
        assertThat(Housekeeper.isSweepDue(due, true)).isTrue();
        assertThat(Housekeeper.isSweepDue(due, false)).isFalse();
        assertThat(Housekeeper.isSweepDue(10 * due - 1, false)).isFalse();
        assertThat(Housekeeper.isSweepDue(10 * due, false)).isTrue();
    }

    /** It leaves what is due to the leader, and does not look before the leader had its chance. */
    @Test
    void anotherNodeSleepsLongerThanTheLeader() throws Exception {
        leaderThatDoesNothing();
        List<String> statements = new CopyOnWriteArrayList<>();
        try (VardeEngine follower = worker(statements)) {
            TestDb.await(() -> sweeps(statements) == 1);
            queue(1, "stage", "2");
            long due = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            TestDb.update(ds, "UPDATE varde.run_queue SET run_at = now() + interval '2 seconds'");
            follower.housekeeper.dueIn(Duration.ZERO); // sees when the task is due
            TestDb.await(this::isQueueEmpty);
            assertThat(Duration.ofNanos(System.nanoTime() - due)).isGreaterThanOrEqualTo(Duration.ofMillis(Housekeeper.STANDBY_MS));
        }
    }

    /** As many as a node finds when it starts after others have pushed for a while with the old settings. */
    @Test
    void aSweepRealignsInAsManyRoundsAsItTakes() throws Exception {
        queue(TopicStore.REALIGN_BATCH_SIZE + 1, "replaceable", "true");
        TestDb.update(ds, "UPDATE varde.topic SET realigned_at = now() WHERE name = 'mail'");
        varde.housekeeper.sweep();
        assertThat(count("run_queue WHERE replaceable")).isZero();
    }

    /** The node that cancelled it may have died before it was done. */
    @Test
    void aSweepCancelsWhatIsLeftOfACancelledBatch() throws Exception {
        long batch = varde.batches().create("b").open();
        queue(BatchStore.CANCEL_LIMIT + 1, "batch_id", "" + batch);
        TestDb.update(ds, "UPDATE varde.task_batch SET state = 3, total_count = 1001, pending_count = 1001, completed_at = now()");
        varde.housekeeper.sweep();
        assertThat(count("run_queue")).isZero();
        assertThat(count("task_outcome WHERE outcome = 2")).isEqualTo(BatchStore.CANCEL_LIMIT + 1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aNodeThatStopsLeavesTheRestOfAPurgeToOthers(boolean sweeps) throws Exception {
        finished(10_001, 1, "1 day");
        AtomicReference<VardeEngine> stops = new AtomicReference<>();
        try (VardeEngine purger = (VardeEngine) node().retentionPurgeCallback((_, _) -> stops.get().close()).build()) {
            stops.set(purger);
            if (sweeps) {
                purger.housekeeper.sweep();
            } else {
                purger.purgeOnce();
            }
        }
        assertThat(count("task_outcome")).isEqualTo(5_001);
    }

    /** A web pod does no housekeeping. Before it told the others, they found its task up to half a minute late. */
    @Test
    void aDelayedTaskFromAProducerOnlyNodeRunsWhenItIsDue() throws Exception {
        try (VardeEngine worker = (VardeEngine) Varde.builder(ds).nodeName("w").migrateSchema(false)
                .internalTopic(InternalTopic.of("mail", TestDb.STRING, TopicOptions.defaults(), _ -> Decision.success())).build();
             VardeEngine web = (VardeEngine) Varde.builder(ds).nodeName("web").migrateSchema(false).producerOnly()
                .internalTopic(InternalTopic.producerOnly("mail", TestDb.STRING, TopicOptions.defaults())).build()) {
            worker.start();
            web.start();
            TestDb.await(worker::isListening);
            long start = System.nanoTime();
            web.push(TaskDraft.builderInternal("mail", TestDb.STRING, "k").payload("v").delay(Duration.ofMillis(500)).build());
            TestDb.await(this::isQueueEmpty);
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isBetween(Duration.ofMillis(500), Duration.ofSeconds(5));
        }
    }

    @Test
    void aProducerOnlyNodeSpeaksForTheClusterWhenNoneRunsTasks() throws Exception {
        try (VardeEngine web = (VardeEngine) Varde.builder(ds).nodeName("web").migrateSchema(false).producerOnly().build()) {
            web.start();
            assertThat(web.speaksForCluster()).isTrue();
            leaderThatDoesNothing();
            web.lease.followClock();
            assertThat(web.speaksForCluster()).isFalse();
        }
    }
}
