package io.github.khopland.varde;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies core database invariants directly against Postgres 17:
 * zero stored functions in schema {@code varde}, partial index usage, fenced {@code completeAndClaim}
 * rollback, and never-claimed {@code COALESCE} semantics.
 */
class VardeSqlInvariantsTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;
    private static final PostgresProtocol PROTOCOL = PostgresProtocol.create(() -> Duration.ZERO);

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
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
    void schemaHasZeroStoredFunctions() throws SQLException {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT p.proname
                 FROM pg_proc p
                 JOIN pg_namespace n ON n.oid = p.pronamespace
                 WHERE n.nspname = 'varde'
                 ORDER BY p.proname
                 """);
             ResultSet rs = ps.executeQuery()) {
            List<String> functions = new ArrayList<>();
            while (rs.next()) {
                functions.add(rs.getString(1));
            }
            assertThat(functions).isEmpty();
        }
    }

    @Test
    void claimUsesPartialReadyIndexesAfterGenericPlanThreshold() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short topicId = PROTOCOL.ensureTopic(conn, "plan-audit", TopicOptions.defaults());
            long nodeId = PROTOCOL.registerNode(conn, "audit", Duration.ofSeconds(30));

            List<PostgresProtocol.EncodedPush> batch = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                batch.add(new PostgresProtocol.EncodedPush(
                    "k-" + i, "bin", "abc".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                    false, (short) 0, null, null, null, null, null
                ));
            }
            PROTOCOL.pushBatch(conn, topicId, batch);
            try (Statement st = conn.createStatement()) {
                st.execute("ANALYZE varde.run_queue");
            }

            for (int i = 0; i < 12; i++) {
                assertThat(PROTOCOL.claim(conn, topicId, nodeId, 1, 0)).hasSize(1);
            }

            StringBuilder plan = new StringBuilder();
            try (PreparedStatement ps = conn.prepareStatement("""
                EXPLAIN (COSTS OFF)
                SELECT q.task_id
                FROM varde.run_queue q
                WHERE q.topic_id = ? AND q.state = 0 AND q.lane_shard IS NULL
                ORDER BY q.priority DESC, q.task_id ASC
                LIMIT 10
                FOR UPDATE SKIP LOCKED
                """)) {
                ps.setShort(1, topicId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        plan.append(rs.getString(1)).append('\n');
                    }
                }
            }
            assertThat(plan.toString()).contains("run_queue_fifo_ready_idx");
        }
    }

    @Test
    void completeAndClaimRollsBackEntireCallWhenCompletionIsFenced() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            short topicId = PROTOCOL.ensureTopic(conn, "fence-e1", TopicOptions.defaults());
            long nodeId = PROTOCOL.registerNode(conn, "fence-node", Duration.ofSeconds(30));
            PROTOCOL.pushBatch(conn, topicId, List.of(
                new PostgresProtocol.EncodedPush("k1", "text", "1".getBytes(StandardCharsets.UTF_8), "{}", "{}", false, (short) 0, null, null, null, null, null),
                new PostgresProtocol.EncodedPush("k2", "text", "2".getBytes(StandardCharsets.UTF_8), "{}", "{}", false, (short) 0, null, null, null, null, null)
            ));
            long task1 = PROTOCOL.claim(conn, topicId, nodeId, 1, 0).getFirst().taskId();
            conn.commit();

            // Attempt completeAndClaim with stale claimToken=99 -> must fail with P0409 and NOT claim k2!
            assertThatThrownBy(() -> PROTOCOL.completeAndClaim(
                conn, nodeId, new long[] { task1 }, new int[] { 99 }, topicId, 1, 0
            )).isInstanceOf(SQLException.class)
              .extracting(e -> ((SQLException) e).getSQLState())
              .isEqualTo("P0409");
            conn.rollback();

            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT state FROM varde.run_queue WHERE topic_id = ? AND identifier = 'k2'")) {
                ps.setShort(1, topicId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getShort(1)).isEqualTo((short) 0);
                }
            }
        }
    }

    @Test
    void coalesceMergesNeverClaimedButQueuesFreshTaskBehindRetryingTask() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short topicId = PROTOCOL.getOrCreateTopic(conn, "coal-topic");
            long nodeId = PROTOCOL.registerNode(conn, "worker", Duration.ofSeconds(30));

            long firstId = PROTOCOL.pushBatch(conn, topicId, List.of(new PostgresProtocol.EncodedPush(
                "person-1", "text", "v1".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                true, (short) 0, null, null, null, null, null
            ))).getFirst().taskId();
            long coalescedId = PROTOCOL.pushBatch(conn, topicId, List.of(new PostgresProtocol.EncodedPush(
                "person-1", "text", "v2".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                true, (short) 0, null, null, null, null, null
            ))).getFirst().taskId();
            assertThat(coalescedId).isEqualTo(firstId);

            PostgresProtocol.ClaimedRow claimed = PROTOCOL.claim(conn, topicId, nodeId, 1, 0).getFirst();
            assertThat(claimed.taskId()).isEqualTo(firstId);
            assertThat(new String(claimed.payload(), StandardCharsets.UTF_8)).isEqualTo("v2");

            // Fail it so it sits in scheduled/retrying state with claims=1
            PROTOCOL.failBatch(conn, nodeId, new long[] { firstId }, new int[] { claimed.claimToken() },
                new short[] { 0 }, new String[] { "boom" }, new Long[] { 60_000L });

            // Now push another COALESCE for 'person-1' -> must NOT collide (23505) or overwrite the retrying task!
            long secondId = PROTOCOL.pushBatch(conn, topicId, List.of(new PostgresProtocol.EncodedPush(
                "person-1", "text", "v3".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                true, (short) 0, null, null, null, null, null
            ))).getFirst().taskId();
            assertThat(secondId).isNotEqualTo(firstId);
        }
    }

    @Test
    void decisionMergePreservesWinningCause() {
        RuntimeException retryCause = new RuntimeException("transient");
        IllegalStateException dlCause = new IllegalStateException("poison");
        Decision merged = Decision.merge(Decision.retry(retryCause), Decision.deadLetter(dlCause));
        assertThat(merged).isInstanceOf(Decision.DeadLetter.class);
        assertThat(((Decision.DeadLetter) merged).cause()).isSameAs(dlCause);

        Decision merged2 = Decision.merge(Decision.later(Duration.ofSeconds(5)), Decision.retry(retryCause));
        assertThat(merged2).isInstanceOf(Decision.Retry.class);
        assertThat(((Decision.Retry) merged2).cause()).isSameAs(retryCause);
    }

    @Test
    void laneShardIsNullForFifoPopulatedForSingularAndBackfilledOnOrderingSwitch() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short fifoTopic = PROTOCOL.ensureTopic(conn, "shard-fifo", TopicOptions.builder().ordering(Ordering.FIFO).build());
            short singularTopic = PROTOCOL.ensureTopic(conn, "shard-singular", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long nodeId = PROTOCOL.registerNode(conn, "shard-node", Duration.ofSeconds(30));

            long fifoTaskId = PROTOCOL.pushBatch(conn, fifoTopic, List.of(new PostgresProtocol.EncodedPush(
                "f-1", "text", "1".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                false, (short) 0, null, null, null, null, null
            ))).getFirst().taskId();
            long singularTaskId = PROTOCOL.pushBatch(conn, singularTopic, List.of(new PostgresProtocol.EncodedPush(
                "s-1", "text", "2".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                false, (short) 0, null, null, null, null, null
            ))).getFirst().taskId();

            // FIFO row has NULL lane_shard; SINGULAR row has non-null 0..63 lane_shard
            assertThat(laneShardOf(conn, fifoTaskId)).isNull();
            assertThat(laneShardOf(conn, singularTaskId)).isNotNull().isBetween((short) 0, (short) 63);

            // Switching shard-fifo from FIFO -> SINGULAR via settingsVersion bump backfills lane_shard
            PROTOCOL.ensureTopic(conn, "shard-fifo", TopicOptions.builder()
                .ordering(Ordering.SINGULAR)
                .settingsVersion(1)
                .build());
            assertThat(laneShardOf(conn, fifoTaskId)).isNotNull().isBetween((short) 0, (short) 63);

            // Claiming on the now-SINGULAR topic finds the backfilled row
            assertThat(PROTOCOL.claim(conn, fifoTopic, nodeId, 5, 0))
                .extracting(PostgresProtocol.ClaimedRow::taskId)
                .containsExactly(fifoTaskId);

            // Switching shard-singular from SINGULAR -> FIFO clears lane_shard to NULL and remains claimable
            PROTOCOL.ensureTopic(conn, "shard-singular", TopicOptions.builder()
                .ordering(Ordering.FIFO)
                .settingsVersion(1)
                .build());
            assertThat(laneShardOf(conn, singularTaskId)).isNull();

            // Simulate a concurrent push racing an ordering switch by manually misaligning lane_shard
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.run_queue SET lane_shard = 7 WHERE task_id = ?")) {
                ps.setLong(1, singularTaskId);
                ps.executeUpdate();
            }
            PROTOCOL.promoteAndExpire(conn, 100);
            assertThat(laneShardOf(conn, singularTaskId)).isNull();

            assertThat(PROTOCOL.claim(conn, singularTopic, nodeId, 5, 0))
                .extracting(PostgresProtocol.ClaimedRow::taskId)
                .containsExactly(singularTaskId);
        }
    }

    @Test
    void runNowAlignsLaneShardWhenPromotingScheduledSingularTask() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short topicId = PROTOCOL.ensureTopic(
                conn, "run-now-align-shard", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long nodeId = PROTOCOL.registerNode(conn, "run-now-node", Duration.ofSeconds(30));

            long taskId = PROTOCOL.pushBatch(conn, topicId, List.of(new PostgresProtocol.EncodedPush(
                "s-delayed", "text", "p".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                false, (short) 0, null, PROTOCOL.dbNow(conn).plus(Duration.ofHours(1)), null, null, null
            ))).getFirst().taskId();

            // Simulate a task scheduled before ordering became SINGULAR (NULL lane_shard)
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.run_queue SET lane_shard = NULL WHERE task_id = ?")) {
                ps.setLong(1, taskId);
                ps.executeUpdate();
            }

            assertThat(PROTOCOL.runNow(conn, new long[] { taskId }).affected()).isEqualTo(1);
            assertThat(laneShardOf(conn, taskId)).isNotNull().isBetween((short) 0, (short) 63);
            assertThat(PROTOCOL.claim(conn, topicId, nodeId, 5, 0))
                .extracting(PostgresProtocol.ClaimedRow::taskId)
                .containsExactly(taskId);
        }
    }

    @Test
    void requeueDeadCancelsCrashLoopingTaskWhenCancelRequested() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short topicId = PROTOCOL.ensureTopic(conn, "requeue-cancel-vs-dl", TopicOptions.builder()
                .retention(Retention.defaults().withCancelled(Duration.ofDays(7)))
                .build());
            long deadNode = PROTOCOL.registerNode(conn, "dead-cancel-node", Duration.ofSeconds(30));

            long taskId = PROTOCOL.pushBatch(conn, topicId, List.of(new PostgresProtocol.EncodedPush(
                "k-cancel", "text", "p".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                false, (short) 0, null, null, null, null, null
            ))).getFirst().taskId();

            assertThat(PROTOCOL.claim(conn, topicId, deadNode, 1, 0)).hasSize(1);
            // Put task at the crash-loop threshold (lease_requeues >= GREATEST(5, retry_max_attempts))
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.run_queue SET lease_requeues = 10 WHERE task_id = ?")) {
                ps.setLong(1, taskId);
                ps.executeUpdate();
            }
            assertThat(PROTOCOL.cancelTasks(conn, new long[] { taskId }).affected()).isEqualTo(1);

            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.node SET expires_at = now() - interval '10 seconds' WHERE id = ?")) {
                ps.setLong(1, deadNode);
                ps.executeUpdate();
            }

            var res = PROTOCOL.promoteAndExpire(conn, 100);
            assertThat(res.requeued()).isZero();

            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT count(*) FROM varde.run_queue WHERE task_id = ?")) {
                ps.setLong(1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getInt(1)).isZero();
                }
            }
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT count(*) FROM varde.dead_letter WHERE task_id = ?")) {
                ps.setLong(1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getInt(1)).isZero();
                }
            }
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT outcome FROM varde.task_outcome WHERE task_id = ?")) {
                ps.setLong(1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getShort(1)).isEqualTo((short) 2);
                }
            }
        }
    }

    private static Short laneShardOf(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT lane_shard FROM varde.run_queue WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                Object val = rs.getObject(1);
                return val == null ? null : ((Number) val).shortValue();
            }
        }
    }
}
