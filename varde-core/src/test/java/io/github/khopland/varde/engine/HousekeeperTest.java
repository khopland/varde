package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.DeadLetterAutoRevive;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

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
        TestDb.seed(ds, "mail", TopicOptions.builder()
            .deadLetterAutoRevive(new DeadLetterAutoRevive(Duration.ofSeconds(1), 1)).build(), "seed");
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
        finished(4, TaskStore.DEAD, "1 minute");
        assertThat(varde.runHousekeepingOnce()).isEqualTo(4);
        assertThat(heard).as("promoted, expired, put back; revived ones are not counted").containsExactly("1 0 0", "0 2 0", "0 0 3");
        assertThat(count("run_queue WHERE stage = 0 AND node_id IS NULL")).isEqualTo(1 + 3 + 4);
    }

    @Test
    void itPurgesInAsManyRoundsAsItTakes() throws Exception {
        finished(10_001, 1, "1 day");
        finished(1, 2, "1 day");
        assertThat(varde.purgeOnce()).isEqualTo(10_001);
        assertThat(count("task_outcome")).as("cancelled tasks are kept for a week").isEqualTo(1);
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
        TestDb.update(ds, "UPDATE varde.task_batch SET completed_at = now() - interval '1 year' WHERE batch_id > 1");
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
        assertThat(count("task_outcome")).as("the dead letter is revived, and the other one purged").isZero();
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
}
