package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What hot statements read on a long queue: never the whole of it, also when the planner believes that it is empty.
 * Each statement runs as the engine sends it, and Postgres counts the scans and the pages.
 */
class HotStatementPlanTest {

    /** Tasks per statement. */
    private static final int BATCH = 10;
    /** How many tasks a vacuum may have found among the finished ones. Each can make another plan look cheap. */
    private static final int[] FEW = { 0, 1, 3, 10, 30, 100, 1_000 };
    private static final Instant CREATED = Instant.parse("2026-01-01T00:00:00.123456Z");

    /** What the planner believes about the queue. It knows the finished tasks well, since those stay for a while. */
    enum Statistics {
        FRESH,
        /** From before the tasks were pushed. */
        OLD,
        /**
         * From a vacuum that came by when no task was waiting, or only a few, but could not remove the finished ones because of
         * a transaction that is still open. The planner takes it that all these pages have next to no row, and that an index
         * of them is read at once.
         */
        ALL_DEAD
    }

    @FunctionalInterface
    private interface Work {
        void run(Connection conn) throws SQLException;
    }

    /** Whether the engine runs a statement with {@link Db#planSettings}. */
    private enum Settings {
        PLAN, DEFAULT,
        /** With them on its own, and without them in a transaction that also runs commit hooks. */
        BOTH
    }

    /** @param pages the most pages, of tables and indexes, that the statement may read */
    private record Hot(Settings settings, int pages, Work work) {}

    private record Cost(long scans, long batchScans, long pages, long updated, long updatedInPlace) {}

    @ParameterizedTest
    @EnumSource
    void hotStatementsReadFewPages(Statistics statistics) throws Exception {
        try (HikariDataSource ds = TestDb.create(2)) {
            VardeEngine engine = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).build();
            TestDb.update(ds, "ALTER TABLE varde.run_queue SET (autovacuum_enabled = false)");
            TestDb.update(ds, "ALTER TABLE varde.task_outcome SET (autovacuum_enabled = false)");
            TestDb.update(ds, "ALTER TABLE varde.task_batch SET (autovacuum_enabled = false)");
            TestDb.update(ds, "ANALYZE");
            Map<String, Hot> statements;
            try (Connection conn = ds.getConnection()) {
                statements = seed(engine, conn);
                TestDb.update(ds, "ANALYZE varde.task_outcome");
                if (statistics == Statistics.FRESH) {
                    TestDb.update(ds, "ANALYZE");
                }
                SoftAssertions soft = new SoftAssertions();
                Map<String, Cost> costs = new LinkedHashMap<>();
                for (int found : statistics == Statistics.ALL_DEAD ? FEW : new int[] { -1 }) {
                    if (found >= 0) {
                        TestDb.update(ds, "UPDATE pg_class SET reltuples = " + found + ", relpages = pg_relation_size(oid) / 8192 "
                            + "WHERE relname LIKE 'run\\_queue%'");
                    }
                    for (Map.Entry<String, Hot> entry : statements.entrySet()) {
                        Hot hot = entry.getValue();
                        for (boolean planSettings : hot.settings == Settings.BOTH ? new boolean[] { true, false }
                                : new boolean[] { hot.settings == Settings.PLAN }) {
                            String name = entry.getKey() + (planSettings ? "" : ", planned with the settings of the database,");
                            Cost cost = cost(engine, conn, planSettings, hot.work);
                            costs.put(name, cost);
                            String when = found < 0 ? "" : " when a vacuum found " + found + " tasks";
                            soft.assertThat(cost.scans).as("%s scans the queue%s", name, when).isZero();
                            soft.assertThat(cost.batchScans).as("%s scans task_batch%s", name, when).isZero();
                            soft.assertThat(cost.pages).as("pages that %s reads%s", name, when).isLessThanOrEqualTo(hot.pages);
                        }
                    }
                }
                soft.assertThat(costs.get("claim fifo").updatedInPlace).as("a FIFO claim writes no index")
                    .isEqualTo(costs.get("claim fifo").updated).isEqualTo(BATCH);
                for (Map.Entry<String, Work> sweep : sweeps(engine).entrySet()) {
                    Cost cost = cost(engine, conn, false, sweep.getValue());
                    soft.assertThat(cost.scans).as("%s scans the queue when there is nothing to do", sweep.getKey()).isZero();
                    soft.assertThat(cost.batchScans).as("%s scans task_batch when there is nothing to do", sweep.getKey()).isZero();
                    soft.assertThat(cost.pages).as("pages that %s reads, most of them to plan it", sweep.getKey())
                        .isLessThanOrEqualTo(600);
                }
                soft.assertAll();
            }
        }
    }

    private static Map<String, Hot> seed(VardeEngine engine, Connection conn) throws SQLException {
        int fifo = engine.topicStore.ensure(conn, "fifo", TopicOptions.builder().replaceable(true).build());
        int singular = engine.topicStore.ensure(conn, "singular", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
        int blocked = engine.topicStore.ensure(conn, "blocked",
            TopicOptions.builder().ordering(Ordering.SINGULAR).laneBlocking(LaneBlocking.ON_DEAD_LETTER).build());
        int fair = engine.topicStore.ensure(conn, "fair", TopicOptions.builder().ordering(Ordering.FAIR).build());
        int capped = engine.topicStore.ensure(conn, "capped",
            TopicOptions.builder().ordering(Ordering.FAIR).maxConcurrencyPerKey(2).build());
        int piledSingular = engine.topicStore.ensure(conn, "piled-singular", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
        int piledFair = engine.topicStore.ensure(conn, "piled-fair", TopicOptions.builder().ordering(Ordering.FAIR).build());
        int kept = engine.topicStore.ensure(conn, "kept", TopicOptions.builder().succeededRetentionDays(7).build());
        long node = engine.db.sql(Sql.load("node/register")).set("name", "n").set("topics", null).set("lease_ms", 600_000L)
            .list(conn, rs -> rs.getLong(1)).getFirst();
        try (Statement st = conn.createStatement()) {
            // Finished tasks that no vacuum has removed yet, then waiting ones
            fill(st, fifo, 20_000, "'k' || i", "NULL", 0);
            long finished = one(st, "SELECT max(task_id) FROM varde.run_queue");
            st.execute("DELETE FROM varde.run_queue");
            fill(st, fifo, 60_000, "'k' || i", "NULL", 0);
            fill(st, singular, 30_000, "'k' || i % 3000", "'k' || i % 3000", 0);
            fill(st, blocked, 10_000, "'k' || i % 3000", "'k' || i % 3000", 0);
            // Nine in ten tasks have the same key
            fill(st, fair, 30_000, "'k' || i", "CASE WHEN i % 10 = 0 THEN 'k' || i % 3000 ELSE 'hot' END", 0);
            fill(st, capped, 30_000, "'k' || i", "CASE WHEN i % 10 = 0 THEN 'k' || i % 3000 ELSE 'hot' END", 0);
            fill(st, fifo, 10_000, "'later' || i", "NULL", 2);
            // Existing coalescable scheduled rows so debounced conflict updates are checked on a large queue too
            st.execute("INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, identifier, stage, coalescable, replaceable, payload)"
                + " SELECT nextval('varde.task_id_seq'), " + fifo + ", now() - interval '10 seconds', now() + interval '1 hour', 'deb' || i, 2, true, true, '\\x00'"
                + " FROM generate_series(0, " + (BATCH - 1) + ") i");
            fill(st, kept, 1_000, "'k' || i", "NULL", 0);
            st.execute("INSERT INTO varde.task_outcome (task_id, created_at, completed_at, topic_id, claims, failures, outcome, identifier)"
                + " SELECT -i, now(), now(), " + kept + ", 1, 0, CASE WHEN i % 10 = 0 THEN 6 ELSE 1 END, 'k' || i FROM generate_series(1, 20000) i");
            st.execute("INSERT INTO varde.task_outcome (task_id, created_at, completed_at, topic_id, claims, failures, outcome, identifier)"
                + " SELECT -100000 - i, now(), now(), " + blocked + ", 1, 0, 6, 'dead' || i FROM generate_series(1, 5000) i");
            // Dead letters and dedup windows of the topic that is pushed to, and tasks that are due to be purged
            st.execute("INSERT INTO varde.task_outcome (task_id, created_at, completed_at, topic_id, claims, failures, outcome, identifier)"
                + " SELECT -200000 - i, now(), now(), " + fifo + ", 1, 0, 6, 'k' || i FROM generate_series(1, 55000) i");
            st.execute("INSERT INTO varde.task_outcome (task_id, created_at, completed_at, topic_id, claims, failures, outcome, identifier,"
                + " dedup_key, dedup_until) SELECT -300000 - i, now(), now() + interval '1 hour', " + fifo + ", 1, 0, 0, 'k', 'w' || i,"
                + " now() + interval '1 hour'"
                + " FROM generate_series(1, 20000) i");
            st.execute("INSERT INTO varde.task_outcome (task_id, created_at, completed_at, topic_id, claims, failures, outcome, identifier)"
                + " SELECT -400000 - i, now(), now() - interval '9 days', " + kept + ", 1, 0, 1, 'k' || i FROM generate_series(1, 5000) i");
            st.execute("INSERT INTO varde.task_batch (created_at, completed_at, state, name, batch_key)"
                + " SELECT now(), now(), 2, 'done-' || i, 'done-' || i FROM generate_series(1, 10000) i");
            st.execute("INSERT INTO varde.task_batch (created_at, state, pending_count, name, batch_key)"
                + " SELECT now(), 0, 1, 'active-' || i, 'active-' || i FROM generate_series(1, 1000) i");
            // As behind a transaction that stays open: 100 finished tasks for each key, and only a few that wait
            fill(st, piledSingular, 40_000, "'k' || i % 400", "'k' || i % 400", 0);
            fill(st, piledFair, 40_000, "'k' || i % 400", "'k' || i % 400", 0);
            long piled = one(st, "SELECT max(task_id) FROM varde.run_queue");
            st.execute("DELETE FROM varde.run_queue WHERE topic_id IN (" + piledSingular + ", " + piledFair + ")");
            fill(st, piledSingular, BATCH, "'k' || i", "'k' || i", 0);
            fill(st, piledFair, BATCH, "'k' || i", "'k' || i", 0);
            // Many finished since the oldest of those was pushed
            long waiting = one(st, "SELECT max(task_id) FROM varde.run_queue");
            fill(st, fifo, 20_000, "'k' || i", "NULL", 0);
            st.execute("DELETE FROM varde.run_queue WHERE task_id > " + waiting);
            fill(st, kept, BATCH, "'k' || i", "NULL", 0);
            List<Long> running = run(st, fifo, node);
            List<Long> runningKept = run(st, kept, node);
            TopicStore.Stored stored = Objects.requireNonNull(engine.topicStore.find(conn, "fifo"));
            Map<String, Hot> hot = new LinkedHashMap<>();
            hot.put("push", new Hot(Settings.DEFAULT, 130, c -> push(engine, c, fifo, Insertion.APPEND, null)));
            hot.put("push coalescing", new Hot(Settings.DEFAULT, 170, c -> push(engine, c, fifo, Insertion.COALESCE, null)));
            hot.put("push coalescing with merge", new Hot(Settings.DEFAULT, 260, c -> pushCoalesceMerge(engine, c, fifo, "mrg-new-")));
            hot.put("push coalescing with merge conflict", new Hot(Settings.DEFAULT, 420, c -> pushCoalesceMerge(engine, c, fifo, "deb")));
            hot.put("push debouncing", new Hot(Settings.DEFAULT, 180, c -> pushDebounce(engine, c, fifo, "deb-new-")));
            hot.put("push debouncing conflict", new Hot(Settings.DEFAULT, 180, c -> pushDebounce(engine, c, fifo, "deb")));
            hot.put("push replacing", new Hot(Settings.DEFAULT, 480, c -> push(engine, c, fifo, Insertion.REPLACE, null)));
            hot.put("cancel what waits", new Hot(Settings.DEFAULT, 60, c -> assertThat(engine.tasks.cancelPending(c, stored, "k50000").tasks()).isOne()));
            hot.put("push with a dedup key", new Hot(Settings.DEFAULT, 210, c -> push(engine, c, fifo, Insertion.APPEND, "d")));
            hot.put("push with a dedup window", new Hot(Settings.DEFAULT, 260, c -> push(engine, c, fifo, Insertion.APPEND, "w")));
            hot.put("claim fifo", new Hot(Settings.PLAN, 85, c -> claim(engine, c, fifo, 0, false, node, Long.toString(finished))));
            hot.put("claim singular", new Hot(Settings.PLAN, 280, c -> claim(engine, c, singular, 1, false, node, "k1")));
            hot.put("claim singular with lane blocking", new Hot(Settings.PLAN, 370, c -> claim(engine, c, blocked, 1, true, node, "k1")));
            hot.put("claim singular while finished tasks pile up", new Hot(Settings.PLAN, 1_900,
                c -> claim(engine, c, piledSingular, 1, node, piled)));
            hot.put("claim fair while finished tasks pile up", new Hot(Settings.PLAN, 1_900,
                c -> claim(engine, c, piledFair, 2, node, piled)));
            hot.put("find the oldest task", new Hot(Settings.PLAN, 300, c -> assertThat(engine.db.sql(Sql.load("claim/oldest"))
                .set("topic", piledSingular).set("after", piled).list(c, rs -> rs.getLong(1))).containsExactly(piled + 1)));
            hot.put("claim fair", new Hot(Settings.PLAN, 300, c -> claim(engine, c, fair, 2, false, node, "")));
            hot.put("claim fair with a limit per key", new Hot(Settings.PLAN, 310, c -> claim(engine, c, capped, 2, false, node, "")));
            // Postgres goes to the table for each running task that is ahead of the first waiting one
            hot.put("look for tasks on idle topics", new Hot(Settings.PLAN, 80, c -> assertThat(engine.db.sql(Sql.load("claim/ready_topics"))
                .set("topics", List.of(fifo, singular, blocked, fair, capped, kept)).set("cursors", Collections.nCopies(6, finished))
                .list(c, rs -> 1)).hasSize(6)));
            hot.put("look for tasks on an idle topic while finished ones pile up", new Hot(Settings.PLAN, 300, c -> assertThat(
                engine.db.sql(Sql.load("claim/ready_topics")).set("topics", List.of(piledSingular)).set("cursors", List.of(piled + BATCH))
                    .list(c, rs -> 1)).isEmpty()));
            hot.put("complete", new Hot(Settings.BOTH, 90, c -> settle(engine, c, node, running, 1, true)));
            hot.put("complete and keep", new Hot(Settings.BOTH, 300, c -> settle(engine, c, node, runningKept, 1, false)));
            hot.put("complete in the handler's transaction", new Hot(Settings.DEFAULT, 20, c -> assertThat(engine.tasks.commit(c,
                List.of(new TaskStore.Decided(new TaskStore.Held(running.getFirst(), node, 1, CREATED), (short) 1, null, null, null, true)),
                null, true).settled()).hasSize(1)));
            hot.put("save a cursor", new Hot(Settings.DEFAULT, 20, c -> assertThat(engine.tasks.saveCursor(
                c, new TaskStore.Held(running.getFirst(), node, 1, CREATED), "42", true)).isTrue()));
            hot.put("save the result of a step", new Hot(Settings.DEFAULT, 20, c -> assertThat(engine.tasks.saveOnce(
                c, new TaskStore.Held(running.getFirst(), node, 1, CREATED), "{\"charge\":\"text cGF5LTE=\"}")).isTrue()));
            hot.put("signal", new Hot(Settings.DEFAULT, 30,
                c -> assertThat(engine.tasks.signal(c, fifo, "k50000", "paid", "1 text eA==").tasks()).isOne()));
            hot.put("retry", new Hot(Settings.BOTH, 350, c -> settle(engine, c, node, running, 0, false)));
            hot.put("dead-letter", new Hot(Settings.BOTH, 410, c -> settle(engine, c, node, running, 6, false)));
            hot.put("dead-letter with a follow-up", new Hot(Settings.BOTH, 560, c -> {
                try (Statement set = c.createStatement()) {
                    set.execute("UPDATE varde.topic SET settings = settings || '{\"on_dead_letter\": \"kept\"}' WHERE id = " + fifo);
                }
                settle(engine, c, node, running, 6, false);
            }));
            hot.put("dead-letter groups", new Hot(Settings.DEFAULT, 20, c -> engine.db.sql(Sql.load("admin/dead_letter_groups"))
                .set("topic", "singular").set("limit", 100).list(c, rs -> rs.getString("signature"))));
            // Postgres 15 and 16 go down the index once for each task
            hot.put("look for cancel requests", new Hot(Settings.DEFAULT, 50, c -> engine.db.sql(Sql.load("node/cancel_requests"))
                .set("node", node).set("ids", running).list(c, rs -> 1)));
            hot.put("expire", new Hot(Settings.PLAN, 20, c -> engine.db.sql(TaskStore.EXPIRE).set("limit", 500).list(c, rs -> 1)));
            hot.put("promote", new Hot(Settings.PLAN, 20, c -> engine.db.sql(Sql.load("housekeeping/promote")).set("limit", 500).list(c, rs -> 1)));
            hot.put("take over from dead nodes", new Hot(Settings.PLAN, 35, c -> engine.tasks.settleDeadNodes().list(c, rs -> 1)));
            hot.put("find the next wake-up", new Hot(Settings.PLAN, 35, c -> engine.db.sql(Sql.load("housekeeping/next_wake")).list(c, rs -> 1)));
            hot.put("purge", new Hot(Settings.DEFAULT, 200, c -> engine.db.sql(Sql.load("housekeeping/purge")).set("limit", BATCH).list(c, rs -> 1)));
            hot.put("find active batch by key", new Hot(Settings.DEFAULT, 20,
                c -> assertThat(engine.batchStore.findActiveByKey(c, "active-500")).isPresent()));
            hot.put("create keyed batch conflict", new Hot(Settings.DEFAULT, 20,
                c -> assertThat(engine.batchStore.createIfAbsent(c, "dup", "active-500", null, null)).isEmpty()));
            return hot;
        }
    }

    private static void fill(Statement st, int topic, int count, String identifier, String laneKey, int stage) throws SQLException {
        st.execute("INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, identifier, lane_key, stage, replaceable, payload)"
            + " SELECT nextval('varde.task_id_seq'), " + topic + ", '" + CREATED + "', now() + interval '1 hour' * " + stage + ", " + identifier + ", "
            + laneKey + ", " + stage + ", " + (laneKey.equals("NULL")) + ", '\\x00' FROM generate_series(1, " + count + ") i");
    }

    private static List<Long> run(Statement st, int topic, long node) throws SQLException {
        long first = one(st, "SELECT max(task_id) - " + (BATCH - 1) + " FROM varde.run_queue WHERE stage = 0 AND topic_id = " + topic);
        st.execute("UPDATE varde.run_queue SET node_id = " + node + ", claims = 1 WHERE task_id >= " + first + " AND topic_id = " + topic
            + " AND stage = 0");
        return LongStream.range(first, first + BATCH).boxed().toList();
    }

    private static void push(VardeEngine engine, Connection conn, int topic, Insertion insertion, String dedupKey) throws SQLException {
        List<EncodedPush> pushes = IntStream.range(0, BATCH).mapToObj(i -> new EncodedPush("k" + (50_000 + i), "text",
            "v".getBytes(StandardCharsets.UTF_8), null, null, insertion, (short) 0, dedupKey != null ? dedupKey + i : null,
            "w".equals(dedupKey) ? 60_000_000L : null, null, null, null, null, null, null, false, null, null, false)).toList();
        assertThat(engine.tasks.push(conn, topic, pushes, true, new ArrayList<>())).hasSize(BATCH);
    }

    private static void pushDebounce(VardeEngine engine, Connection conn, int topic, String prefix) throws SQLException {
        List<EncodedPush> pushes = IntStream.range(0, BATCH).mapToObj(i -> new EncodedPush(prefix + i, "text",
            "v".getBytes(StandardCharsets.UTF_8), null, null, Insertion.COALESCE, (short) 0, null, null,
            null, 5_000_000L, 30_000_000L, null, null, null, false, null, null, false)).toList();
        assertThat(engine.tasks.push(conn, topic, pushes, true, new ArrayList<>())).hasSize(BATCH);
    }

    private static void pushCoalesceMerge(VardeEngine engine, Connection conn, int topic, String prefix) throws SQLException {
        byte[] incoming = "v".getBytes(StandardCharsets.UTF_8);
        EncodedPush.PayloadMerger merger = (existing, _) -> incoming;
        List<EncodedPush> pushes = IntStream.range(0, BATCH).mapToObj(i -> new EncodedPush(prefix + i, "text",
            incoming, null, null, Insertion.COALESCE, (short) 0, null, null,
            null, null, null, null, null, null, false, null, null, false, merger)).toList();
        assertThat(engine.tasks.push(conn, topic, pushes, true, new ArrayList<>())).hasSize(BATCH);
    }

    private static void claim(VardeEngine engine, Connection conn, int topic, int ordering, boolean blocking, long node, String cursor)
            throws SQLException {
        assertThat(engine.tasks.commit(conn, List.of(), new TaskStore.Claim(topic, ordering, blocking, node, BATCH, cursor), true).claimed())
            .hasSize(BATCH);
    }

    /** A claim that leaves out all tasks up to {@code after}, from the first key on. */
    private static void claim(VardeEngine engine, Connection conn, int topic, int ordering, long node, long after) throws SQLException {
        assertThat(engine.tasks.commit(conn, List.of(), new TaskStore.Claim(topic, ordering, false, node, BATCH, "").from("", after, null),
            true).claimed()).hasSize(BATCH);
    }

    private static void settle(VardeEngine engine, Connection conn, long node, List<Long> tasks, int kind, boolean lean) throws SQLException {
        assertThat(engine.tasks.commit(conn, tasks.stream().map(id -> new TaskStore.Decided(
            new TaskStore.Held(id, node, 1, CREATED), (short) kind, null, null, null, lean)).toList(),
            null, true).settled()).hasSize(BATCH);
    }

    /** What every node does twice a minute. */
    private static Map<String, Work> sweeps(VardeEngine engine) {
        return Map.of(
            "taking over from stopped nodes", c -> engine.tasks.settleNodeless(c, -1),
            "realigning topics", c -> engine.topicStore.realignBatch(c, 0L, TopicStore.REALIGN_BATCH_SIZE),
            "completing batches", c -> engine.batchStore.complete(c, null),
            "finishing cancelled batches", c -> engine.batchStore.cancelWaiting(c, BatchStore.CANCEL_LIMIT),
            "looking for topics that nothing handles", c ->
                engine.unhandled.find().list(c, UnhandledTopics.Unhandled::read),
            "looking for what is left of deleted topics", c -> engine.db.sql(Sql.load("topic/left_behind")).list(c, rs -> rs.getInt(1)),
            "pruning nodes", c -> engine.db.sql(Sql.load("node/prune")).set("retention_ms", 1_000L).update(c),
            "pruning batches", c -> engine.batchStore.prune(c, Duration.ofDays(1), 100));
    }

    /** Runs the statement, takes the counts and undoes it. */
    private static Cost cost(VardeEngine engine, Connection conn, boolean planSettings, Work work) throws SQLException {
        conn.setAutoCommit(false);
        try (Statement st = conn.createStatement()) {
            if (planSettings) {
                engine.db.planSettings().list(conn, rs -> 1);
            }
            Cost before = counts(st);
            work.run(conn);
            Cost after = counts(st);
            return new Cost(after.scans - before.scans, after.batchScans - before.batchScans,
                after.pages - before.pages, after.updated - before.updated, after.updatedInPlace - before.updatedInPlace);
        } finally {
            conn.rollback();
            conn.setAutoCommit(true);
        }
    }

    /** What this connection did that the statistics collector does not have yet. */
    private static Cost counts(Statement st) throws SQLException {
        try (ResultSet rs = st.executeQuery("""
                SELECT sum(t.seq_scan) FILTER (WHERE t.relname IN ('run_queue', 'task_outcome')),
                       sum(t.seq_scan) FILTER (WHERE t.relname = 'task_batch'),
                       sum(pg_stat_get_xact_blocks_fetched(t.relid))
                           + (SELECT sum(pg_stat_get_xact_blocks_fetched(i.indexrelid)) FROM pg_index i WHERE i.indrelid = ANY (array_agg(t.relid))),
                       sum(t.n_tup_upd) FILTER (WHERE t.relname = 'run_queue'),
                       sum(t.n_tup_hot_upd) FILTER (WHERE t.relname = 'run_queue')
                FROM pg_stat_xact_user_tables t WHERE t.schemaname = 'varde'""")) {
            rs.next();
            return new Cost(rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4), rs.getLong(5));
        }
    }

    @Test
    void findActiveBatchByKeyUsesPartialUniqueIndex() throws Exception {
        try (HikariDataSource ds = TestDb.create(2); Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("INSERT INTO varde.task_batch (created_at, completed_at, state, name, batch_key)"
                + " SELECT now(), now(), 2, 'done-' || i, 'done-' || i FROM generate_series(1, 10000) i");
            st.execute("INSERT INTO varde.task_batch (created_at, state, pending_count, name, batch_key)"
                + " SELECT now(), 0, 1, 'active-' || i, 'active-' || i FROM generate_series(1, 1000) i");
            st.execute("ANALYZE varde.task_batch");
            Sql find = Sql.load("batch/find_by_key");
            String explainSql = "EXPLAIN (FORMAT TEXT) " + find.text(0L).replace("?", "'active-500'");
            List<String> plan = new ArrayList<>();
            try (ResultSet rs = st.executeQuery(explainSql)) {
                while (rs.next()) {
                    plan.add(rs.getString(1));
                }
            }
            assertThat(String.join("\n", plan)).contains("task_batch_active_key_uq");
        }
    }

    /** A cancelled batch whose only member is still running must not cause the sweep to scan run_queue or task_batch. */
    @Test
    void cancelWaitingSweepDoesNotScanQueueOrBatches() throws Exception {
        try (HikariDataSource ds = TestDb.create(2)) {
            VardeEngine engine = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).build();
            TestDb.update(ds, "ALTER TABLE varde.run_queue SET (autovacuum_enabled = false)");
            TestDb.update(ds, "ALTER TABLE varde.task_batch SET (autovacuum_enabled = false)");
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                int topic = engine.topicStore.ensure(conn, "fifo", TopicOptions.defaults());
                long node = engine.db.sql(Sql.load("node/register")).set("name", "n").set("topics", null).set("lease_ms", 600_000L)
                    .list(conn, rs -> rs.getLong(1)).getFirst();
                fill(st, topic, 60_000, "'k' || i", "NULL", 0);
                st.execute("INSERT INTO varde.task_batch (created_at, completed_at, state, name, batch_key)"
                    + " SELECT now(), now(), 2, 'done-' || i, 'done-' || i FROM generate_series(1, 20000) i");
                long cancelled = one(st, "INSERT INTO varde.task_batch (created_at, completed_at, state, total_count, pending_count, name)"
                    + " VALUES (now() - interval '2 hours', now() - interval '2 hours', 3, 1, 1, 'cancelled-running') RETURNING batch_id");
                st.execute("INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, identifier, stage, node_id, claims, batch_id, payload)"
                    + " VALUES (nextval('varde.task_id_seq'), " + topic + ", now(), now(), 'running-member', 1, " + node + ", 1, " + cancelled + ", '\\x00')");
                st.execute("ANALYZE varde.run_queue");
                st.execute("ANALYZE varde.task_batch");

                Cost cost = cost(engine, conn, false, c -> assertThat(engine.batchStore.cancelWaiting(c, BatchStore.CANCEL_LIMIT).tasks()).isZero());
                assertThat(cost.scans).as("cancel_waiting must not seq-scan run_queue").isZero();
                assertThat(cost.batchScans).as("cancel_waiting must not seq-scan task_batch").isZero();
                assertThat(cost.pages).as("cancel_waiting pages with one cancelled running-only batch").isLessThanOrEqualTo(600);
            }
        }
    }

    private static long one(Statement st, String sql) throws SQLException {
        try (ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
