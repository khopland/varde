package io.github.khopland.varde;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;

import io.github.khopland.varde.engine.PostgresProtocol;
import io.github.khopland.varde.engine.SchemaMigrator;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies query plans under forced generic plans with realistic table statistics.
 */
class PlanAuditTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;
    private static final PostgresProtocol PROTOCOL = PostgresProtocol.create(() -> Duration.ZERO);

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("shared_preload_libraries", "auto_explain")
            .setServerConfig("auto_explain.log_min_duration", "0")
            .setServerConfig("auto_explain.log_nested_statements", "on")
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl("jdbc:postgresql://localhost:" + pg.getPort() + "/postgres");
        cfg.setUsername("postgres");
        cfg.setPassword("");
        cfg.setMaximumPoolSize(8);
        ds = new HikariDataSource(cfg);
        SchemaMigrator.migrate(ds);
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (ds != null) {
            ds.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    @Test
    void fifoAndSingularClaimsAndTaskBodyJoinUseIndexesAfterGenericPlanThreshold() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short fifoTopic = PROTOCOL.ensureTopic(conn, "audit-fifo", TopicOptions.builder().ordering(Ordering.FIFO).build());
            short singularTopic = PROTOCOL.ensureTopic(conn, "audit-singular", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long nodeId = PROTOCOL.registerNode(conn, "audit-node", Duration.ofSeconds(60));

            // Seed 500 tasks per topic so Postgres planner sees realistic row counts
            try (Statement st = conn.createStatement()) {
                st.execute("""
                    INSERT INTO varde.task_body (id, created_at, topic_id, identifier, content_type, payload)
                    SELECT nextval('varde.task_id_seq'), now(), %d, 'f-' || g, 'text', '\\x616263'::bytea
                    FROM generate_series(1, 500) g
                    """.formatted(fifoTopic));
                st.execute("""
                    INSERT INTO varde.run_queue (task_id, created_at, topic_id, lane_shard, identifier, state, run_at)
                    SELECT id, created_at, topic_id, NULL, identifier, 0, created_at
                    FROM varde.task_body WHERE topic_id = %d
                    """.formatted(fifoTopic));

                st.execute("""
                    INSERT INTO varde.task_body (id, created_at, topic_id, identifier, content_type, payload)
                    SELECT nextval('varde.task_id_seq'), now(), %d, 's-' || g, 'text', '\\x616263'::bytea
                    FROM generate_series(1, 500) g
                    """.formatted(singularTopic));
                st.execute("""
                    INSERT INTO varde.run_queue (task_id, created_at, topic_id, lane_shard, identifier, state, run_at)
                    SELECT id, created_at, topic_id, (hashtext(identifier) & 63)::smallint, identifier, 0, created_at
                    FROM varde.task_body WHERE topic_id = %d
                    """.formatted(singularTopic));

                st.execute("ANALYZE varde.run_queue");
                st.execute("ANALYZE varde.task_body");
            }

            long lastFifoId = 0;
            int lastFifoClaim = 0;
            for (int i = 0; i < 10; i++) {
                List<PostgresProtocol.ClaimedRow> fifo = PROTOCOL.claim(conn, fifoTopic, nodeId, 5, i);
                assertThat(fifo).isNotEmpty();
                lastFifoId = fifo.getFirst().taskId();
                lastFifoClaim = fifo.getFirst().claimToken();

                List<PostgresProtocol.ClaimedRow> singular = PROTOCOL.claim(conn, singularTopic, nodeId, 5, i);
                assertThat(singular).isNotEmpty();
            }

            List<PostgresProtocol.ClaimedRow> next = PROTOCOL.completeAndClaim(
                conn, nodeId, new long[] { lastFifoId }, new int[] { lastFifoClaim }, fifoTopic, 5, 0);
            assertThat(next).isNotEmpty();

            // Force generic plan check with plan_cache_mode = force_generic_plan
            try (Statement st = conn.createStatement()) {
                st.execute("SET LOCAL plan_cache_mode = 'force_generic_plan'");
            }

            String fifoPlan = explain(conn, """
                SELECT q.task_id, b.payload
                FROM varde.run_queue q
                JOIN varde.task_body b ON b.created_at = q.created_at AND b.id = q.task_id
                WHERE q.topic_id = ? AND q.state = 0 AND q.lane_shard IS NULL AND q.cancel_requested_at IS NULL
                ORDER BY q.priority DESC, q.task_id ASC
                LIMIT 10
                """, fifoTopic);
            assertThat(fifoPlan).contains("run_queue_fifo_ready_idx");
            assertThat(fifoPlan).doesNotContain("Seq Scan on run_queue");

            // SINGULAR per-shard probe: must seek run_queue_shard_ready_idx, never fifo_ready_idx
            String shardProbePlan = explain(conn, """
                SELECT 1
                FROM varde.run_queue q
                WHERE q.topic_id = ? AND q.lane_shard = ? AND q.state = 0
                LIMIT 1
                """, singularTopic, (short) 3);
            assertThat(shardProbePlan).contains("run_queue_shard_ready_idx");
            assertThat(shardProbePlan).doesNotContain("run_queue_fifo_ready_idx");
            assertThat(shardProbePlan).doesNotContain("Seq Scan on run_queue");

            // Same shape as TaskClaimer.findSingularCandidates
            String singularPlan = explain(conn, """
                SELECT q.task_id
                FROM varde.run_queue q
                WHERE q.topic_id = ? AND q.lane_shard = 3 AND q.state = 0
                  AND NOT EXISTS (
                      SELECT 1 FROM varde.run_queue a
                      WHERE a.topic_id = ? AND a.identifier = q.identifier AND a.state = 1 AND a.lane_shard IS NOT NULL
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM varde.run_queue r
                      WHERE r.topic_id = ? AND r.identifier = q.identifier
                        AND r.state = 2 AND r.claims > 0 AND r.lane_shard IS NOT NULL
                        AND (r.priority > q.priority OR (r.priority = q.priority AND r.task_id < q.task_id))
                  )
                ORDER BY q.priority DESC, q.task_id ASC
                LIMIT 10
                """, singularTopic, singularTopic, singularTopic);
            assertThat(singularPlan).contains("run_queue_shard_ready_idx");
            assertThat(singularPlan).doesNotContain("Seq Scan on run_queue");

            // Admin queuedTasks keyset paging: both filtered and unfiltered stay O(limit) on run_queue_topic_state_id_idx
            String queuedFilteredPlan = explain(conn, """
                SELECT q.task_id
                FROM varde.run_queue q
                WHERE q.topic_id = ? AND q.state = 0 AND q.task_id > 0
                ORDER BY q.task_id ASC
                LIMIT 25
                """, fifoTopic);
            assertThat(queuedFilteredPlan).contains("run_queue_topic_state_id_idx");
            assertThat(queuedFilteredPlan).doesNotContain("Seq Scan on run_queue");

            String queuedAllStatesPlan = explain(conn, """
                SELECT q.task_id
                FROM (
                    (SELECT * FROM varde.run_queue WHERE topic_id = ? AND state = 0 AND task_id > 0 ORDER BY task_id ASC LIMIT 25)
                    UNION ALL
                    (SELECT * FROM varde.run_queue WHERE topic_id = ? AND state = 1 AND task_id > 0 ORDER BY task_id ASC LIMIT 25)
                    UNION ALL
                    (SELECT * FROM varde.run_queue WHERE topic_id = ? AND state = 2 AND task_id > 0 ORDER BY task_id ASC LIMIT 25)
                ) q
                ORDER BY q.task_id ASC
                LIMIT 25
                """, fifoTopic, fifoTopic, fifoTopic);
            assertThat(queuedAllStatesPlan).contains("run_queue_topic_state_id_idx");
            assertThat(queuedAllStatesPlan).doesNotContain("Seq Scan on run_queue");
        }
    }

    private static String explain(Connection conn, String sql, Object... params) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("EXPLAIN (COSTS OFF) " + sql)) {
            for (int i = 0; i < params.length; i++) {
                ps.setObject(i + 1, params[i]);
            }
            StringBuilder sb = new StringBuilder();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    sb.append(rs.getString(1)).append('\n');
                }
            }
            return sb.toString();
        }
    }
}
