package io.github.khopland.varde;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;

import io.github.khopland.varde.engine.FusedBackgroundSql;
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

            // Seed 1500 tasks per topic so Postgres planner sees realistic ready-vs-active ratios
            try (Statement st = conn.createStatement()) {
                st.execute("""
                    INSERT INTO varde.task_body (id, created_at, topic_id, identifier, content_type, payload)
                    SELECT nextval('varde.task_id_seq'), now(), %d, 'f-' || g, 'text', '\\x616263'::bytea
                    FROM generate_series(1, 1500) g
                    """.formatted(fifoTopic));
                st.execute("""
                    INSERT INTO varde.run_queue (task_id, created_at, topic_id, lane_shard, identifier, state, run_at)
                    SELECT id, created_at, topic_id, NULL, identifier, 0, created_at
                    FROM varde.task_body WHERE topic_id = %d
                    """.formatted(fifoTopic));

                st.execute("""
                    INSERT INTO varde.task_body (id, created_at, topic_id, identifier, content_type, payload)
                    SELECT nextval('varde.task_id_seq'), now(), %d, 's-' || g, 'text', '\\x616263'::bytea
                    FROM generate_series(1, 1500) g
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

            // Seed waiting-retry and cancel-requested rows so partial indexes have realistic non-empty stats too
            try (Statement st = conn.createStatement()) {
                st.execute("""
                    UPDATE varde.run_queue SET state = 2, claims = 1, run_at = now() + interval '1 hour'
                    WHERE task_id IN (SELECT task_id FROM varde.run_queue WHERE topic_id = %d AND state = 0 LIMIT 5)
                    """.formatted(singularTopic));
                st.execute("""
                    UPDATE varde.run_queue SET cancel_requested_at = now()
                    WHERE task_id IN (SELECT task_id FROM varde.run_queue WHERE topic_id = %d AND state = 0 LIMIT 5)
                    """.formatted(fifoTopic));
                st.execute("VACUUM ANALYZE varde.run_queue");
                st.execute("ANALYZE varde.task_body");
                st.execute("SET plan_cache_mode = 'force_generic_plan'");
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

            // Cancel-on-claim drain must use run_queue_cancel_ready_idx
            String cancelDrainPlan = explain(conn, """
                SELECT q.task_id
                FROM varde.run_queue q
                WHERE q.topic_id = ? AND q.state = 0 AND q.cancel_requested_at IS NOT NULL
                ORDER BY q.priority DESC, q.task_id ASC
                LIMIT 10
                FOR UPDATE SKIP LOCKED
                """, fifoTopic);
            assertThat(cancelDrainPlan).contains("run_queue_cancel_ready_idx");
            assertThat(cancelDrainPlan).doesNotContain("Seq Scan on run_queue");

            // SINGULAR per-shard probe: must seek run_queue_shard_ready_idx, never fifo_ready_idx or topic_state_id_idx
            String shardProbePlan = explain(conn, """
                SELECT 1
                FROM varde.run_queue q
                WHERE q.topic_id = ? AND q.lane_shard = ? AND q.state = 0 AND q.lane_shard IS NOT NULL
                ORDER BY q.priority DESC, q.task_id ASC
                LIMIT 1
                """, singularTopic, (short) 3);
            assertThat(shardProbePlan).contains("run_queue_shard_ready_idx");
            assertThat(shardProbePlan).doesNotContain("run_queue_fifo_ready_idx");
            assertThat(shardProbePlan).doesNotContain("run_queue_topic_state_id_idx");
            assertThat(shardProbePlan).doesNotContain("Seq Scan on run_queue");

            // Batched SINGULAR candidate selection: must use shard_ready, active_ident, and lane_wait partial indexes
            String singularPlan = explain(conn, """
                WITH active_idents AS MATERIALIZED (
                    SELECT a.identifier
                    FROM varde.run_queue a
                    WHERE a.topic_id = ? AND a.state = 1 AND a.lane_shard IS NOT NULL
                ),
                has_waiting AS (
                    SELECT EXISTS (
                        SELECT 1 FROM varde.run_queue r
                        WHERE r.topic_id = ? AND r.state = 2 AND r.claims > 0 AND r.lane_shard IS NOT NULL
                    ) AS any_waiting
                )
                SELECT ls.ord, q.task_id
                FROM unnest(?::smallint[]) WITH ORDINALITY AS ls(shard, ord)
                CROSS JOIN LATERAL (
                    SELECT q.task_id
                    FROM varde.run_queue q
                    WHERE q.topic_id = ? AND q.lane_shard = ls.shard AND q.state = 0 AND q.lane_shard IS NOT NULL
                      AND NOT (q.identifier = ANY (SELECT a.identifier FROM active_idents a))
                      AND (
                          NOT (SELECT any_waiting FROM has_waiting)
                          OR NOT EXISTS (
                              SELECT 1 FROM varde.run_queue r
                              WHERE r.topic_id = ? AND r.identifier = q.identifier
                                AND r.state = 2 AND r.claims > 0 AND r.lane_shard IS NOT NULL
                                AND (r.priority > q.priority OR (r.priority = q.priority AND r.task_id < q.task_id))
                          )
                      )
                    ORDER BY q.priority DESC, q.task_id ASC
                    LIMIT 10
                ) q
                """, singularTopic, singularTopic, conn.createArrayOf("smallint", new Short[] { 1, 2, 3 }), singularTopic, singularTopic);
            assertThat(singularPlan).contains("run_queue_shard_ready_idx");
            assertThat(singularPlan).contains("run_queue_active_ident_idx");
            assertThat(singularPlan).contains("run_queue_lane_wait_idx");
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

            // Dedup lookup and failBatch lock must use partial unique / PK indexes with no Seq Scan
            String dedupLookupPlan = explain(conn, """
                SELECT q.task_id
                FROM varde.run_queue q
                WHERE q.topic_id = ? AND q.dedup_key = ? AND q.dedup_key IS NOT NULL
                """, fifoTopic, "dedup-probe");
            assertThat(dedupLookupPlan).contains("run_queue_dedup_uq");
            assertThat(dedupLookupPlan).doesNotContain("Seq Scan on run_queue");

            String failLockPlan = explain(conn, """
                SELECT q.task_id
                FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
                JOIN varde.run_queue q
                  ON q.task_id = u.id AND q.claims = u.claims AND q.node_id = ? AND q.state = 1
                JOIN varde.topic t ON t.id = q.topic_id
                ORDER BY q.task_id ASC
                FOR UPDATE OF q
                """,
                conn.createArrayOf("bigint", new Long[] { lastFifoId }),
                conn.createArrayOf("int4", new Integer[] { lastFifoClaim }),
                nodeId);
            assertThat(failLockPlan).contains("run_queue_active_node_idx");
            assertThat(failLockPlan).doesNotContain("Seq Scan on run_queue");

            // FIFO E1 completeAndClaim gate: locks the expected owned rows (FOR UPDATE) before any write is allowed
            String e1GatePlan = explain(conn, """
                WITH uniq AS (
                    SELECT DISTINCT u.id, u.claims FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
                ),
                locked AS MATERIALIZED (
                    SELECT q.task_id
                    FROM uniq u
                    JOIN varde.run_queue q ON q.task_id = u.id AND q.claims = u.claims
                    WHERE q.node_id = ? AND q.state = 1
                    FOR UPDATE OF q
                )
                SELECT (SELECT count(*) FROM locked) = ?
                """,
                conn.createArrayOf("bigint", new Long[] { lastFifoId }),
                conn.createArrayOf("int4", new Integer[] { lastFifoClaim }),
                nodeId,
                1L);
            assertThat(e1GatePlan).contains("LockRows");
            assertThat(e1GatePlan).containsAnyOf("run_queue_active_node_idx", "run_queue_pkey");
            assertThat(e1GatePlan).doesNotContain("Seq Scan on run_queue");

            // Decision.later: 1-RTT reschedule computing run_at = now() + offset + delay inside the UPDATE
            String laterPlan = explain(conn, """
                WITH ctx AS (
                    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now
                )
                UPDATE varde.run_queue q
                SET state  = CASE WHEN u.delay_us <= 0 THEN 0 ELSE 2 END,
                    node_id = NULL,
                    run_at = ctx.ts_now + (GREATEST(u.delay_us, 0) * interval '1 microsecond')
                FROM ctx, unnest(?::bigint[], ?::int4[], ?::bigint[]) AS u(id, claims, delay_us)
                WHERE q.task_id = u.id AND q.claims = u.claims AND q.node_id = ? AND q.state = 1
                """,
                0L,
                conn.createArrayOf("bigint", new Long[] { lastFifoId }),
                conn.createArrayOf("int4", new Integer[] { lastFifoClaim }),
                conn.createArrayOf("bigint", new Long[] { 60_000_000L }),
                nodeId);
            assertThat(laterPlan).containsAnyOf("run_queue_active_node_idx", "run_queue_pkey");
            assertThat(laterPlan).doesNotContain("Seq Scan on run_queue");

            // Fused 1-RTT heartbeat: renew + (optional) progress flush + active/cancel read, gated on the renewal
            String tickPlan = explain(conn, FusedBackgroundSql.NODE_TICK, 0L, 30_000L, nodeId);
            assertThat(tickPlan).contains("run_queue_active_node_idx");
            assertThat(tickPlan).doesNotContain("Seq Scan on run_queue");

            String tickProgressPlan = explain(conn, FusedBackgroundSql.NODE_TICK_WITH_PROGRESS, 0L, 30_000L, nodeId,
                conn.createArrayOf("bigint", new Long[] { lastFifoId }),
                conn.createArrayOf("int4", new Integer[] { lastFifoClaim }),
                conn.createArrayOf("int2", new Short[] { 50 }),
                conn.createArrayOf("text", new String[] { "half" }));
            assertThat(tickProgressPlan).contains("run_queue_active_node_idx");
            assertThat(tickProgressPlan).doesNotContain("Seq Scan on run_queue");

            // Fused housekeeping phase 1: every write is a Tid Scan; every probe seeks a partial index
            String housekeepPlan = explain(conn, FusedBackgroundSql.HOUSEKEEP, 0L, 0L, 500, 500, 500, 500, 500, 500, 500);
            assertThat(housekeepPlan)
                .contains("Tid Scan on run_queue")
                .contains("run_queue_sched_idx")
                .contains("run_queue_ttl_idx")
                .contains("run_queue_fifo_ready_idx")
                .contains("run_queue_shard_ready_idx")
                .contains("run_queue_active_node_idx")
                .doesNotContain("Seq Scan on run_queue");

            // Housekeeping phase 2: fenced (task_id, claims) requeue / crash-loop dead-letter
            String requeuePlan = explain(conn, FusedBackgroundSql.REQUEUE_DEAD, 0L, 0L,
                conn.createArrayOf("bigint", new Long[] { lastFifoId }),
                conn.createArrayOf("int4", new Integer[] { lastFifoClaim }),
                conn.createArrayOf("bigint", new Long[] { lastFifoId + 1 }),
                conn.createArrayOf("int4", new Integer[] { 1 }));
            assertThat(requeuePlan).contains("run_queue_pkey");
            assertThat(requeuePlan).doesNotContain("Seq Scan on run_queue");

            // And the real statements run correctly on generic plans past the plan-cache threshold
            conn.setAutoCommit(true);
            for (int i = 0; i < 8; i++) {
                PostgresProtocol.TickResult tick = PROTOCOL.nodeTick(conn, nodeId, Duration.ofSeconds(60), List.of(
                    new PostgresProtocol.ProgressUpdate(next.getFirst().taskId(), next.getFirst().claimToken(), i, "p" + i)));
                assertThat(tick.alive()).isTrue();
                assertThat(tick.activeTaskIds()).contains(next.getFirst().taskId());
                PostgresProtocol.HousekeepResult hk = PROTOCOL.promoteAndExpire(conn, 500);
                assertThat(hk.requeued()).isZero();
                assertThat(hk.nextWakeAt()).isNotNull();
            }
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
