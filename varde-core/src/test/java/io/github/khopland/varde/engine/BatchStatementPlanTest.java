package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Statements that work through many rows a batch at a time read about a batch each time. One that reads all that is left
 * gives the same result, but the work then grows with the square of the rows. Postgres picks such a plan when its
 * statistics are old and it expects fewer rows than the limit.
 */
class BatchStatementPlanTest {

    private static final int BATCH = 5_000;
    private static final int ROWS = 8 * BATCH;

    /** What the planner knows: the tables as they are, or as they were when they were empty. */
    enum Statistics { FRESH, OLD }

    @FunctionalInterface
    private interface Work {
        int run(Connection conn) throws SQLException;
    }

    @ParameterizedTest
    @EnumSource
    void batchesReadNoMoreThanTheyNeed(Statistics statistics) throws Exception {
        try (HikariDataSource ds = TestDb.create(2); Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            VardeEngine engine = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).build();
            st.execute("ALTER TABLE varde.task_outcome SET (autovacuum_enabled = false)");
            st.execute("ALTER TABLE varde.task_batch SET (autovacuum_enabled = false)");
            st.execute("ANALYZE");
            engine.topicStore.ensure(conn, "dead", TopicOptions.builder().build());
            engine.topicStore.ensure(conn, "kept", TopicOptions.builder().succeededRetentionDays(7).build());
            // In the order that their tasks come in, which a planner looks at; their own ids are random
            int dead = 1;
            int kept = 2;
            st.execute("UPDATE varde.topic SET id = CASE name WHEN 'dead' THEN " + dead + " ELSE " + kept + " END");
            finish(st, dead, 0, 6, "now()");
            finish(st, kept, ROWS, 1, "now() - interval '30 days'");
            st.execute("INSERT INTO varde.task_batch (created_at, completed_at, state, name)"
                + " SELECT now(), now() - interval '30 days' - interval '1 second' * i, 2, 'b' FROM generate_series(1, " + ROWS + ") i");
            if (statistics == Statistics.FRESH) {
                st.execute("ANALYZE");
            }

            Map<String, Work> batches = new LinkedHashMap<>();
            batches.put("purge", c -> engine.db.sql(Sql.load("housekeeping/purge")).set("limit", BATCH).list(c, rs -> 1).size());
            batches.put("prune batches", c -> engine.batchStore.prune(c, Duration.ofDays(1), BATCH));
            batches.put("delete the history of a topic", c -> engine.db.sql(Sql.load("topic/delete_history"))
                .set("topic", dead).set("limit", BATCH).list(c, rs -> 1).size());
            batches.put("list dead letters", c -> engine.db.sql(Sql.load("admin/dead_letters_after"))
                .set("topic", "dead").set("after", 0L).set("limit", BATCH).list(c, rs -> 1).size());

            SoftAssertions soft = new SoftAssertions();
            conn.setAutoCommit(false);
            for (Map.Entry<String, Work> batch : batches.entrySet()) {
                long before = rowsRead(st);
                int done = batch.getValue().run(conn);
                long read = rowsRead(st) - before;
                conn.rollback();
                soft.assertThat(done).as("rows of %s", batch.getKey()).isEqualTo(BATCH);
                // Once in the index and once in the table, and a few to plan it
                soft.assertThat(read).as("rows that '%s' reads", batch.getKey()).isLessThanOrEqualTo(3L * BATCH);
            }
            soft.assertAll();
        }
    }

    private static void finish(Statement st, int topic, int after, int outcome, String at) throws SQLException {
        st.execute("INSERT INTO varde.task_outcome (task_id, created_at, completed_at, topic_id, claims, failures, outcome, identifier)"
            + " SELECT " + after + " + i, now(), " + at + " - interval '1 second' * i, " + topic + ", 1, 1, " + outcome + ", 'k' || i"
            + " FROM generate_series(1, " + ROWS + ") i");
    }

    /** Rows and index entries that this transaction has read. */
    private static long rowsRead(Statement st) throws SQLException {
        try (ResultSet rs = st.executeQuery("SELECT sum(pg_stat_get_xact_tuples_returned(c.oid)) FROM pg_class c"
                + " WHERE c.relnamespace = 'varde'::regnamespace AND c.relkind IN ('r', 'i')")) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
