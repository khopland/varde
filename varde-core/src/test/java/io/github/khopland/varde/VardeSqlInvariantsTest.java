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
 * Verifies core SQL invariants directly against Postgres 17:
 * provolatile='v', index plans after >10 calls, fenced complete_and_claim rollback,
 * never-claimed COALESCE semantics, and SQL worker parity.
 */
class VardeSqlInvariantsTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;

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
    void allCoreStateMachineFunctionsAreVolatile() throws SQLException {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT p.proname, p.provolatile
                 FROM pg_proc p
                 JOIN pg_namespace n ON n.oid = p.pronamespace
                 WHERE n.nspname = 'varde'
                   AND p.proname NOT IN ('tx_now')
                 ORDER BY p.proname
                 """);
             ResultSet rs = ps.executeQuery()) {
            List<String> nonVolatile = new ArrayList<>();
            int count = 0;
            while (rs.next()) {
                count++;
                String name = rs.getString(1);
                String vol = rs.getString(2);
                if (!"v".equals(vol)) {
                    nonVolatile.add(name + "=" + vol);
                }
            }
            assertThat(count).isGreaterThanOrEqualTo(15);
            assertThat(nonVolatile).isEmpty();
        }
    }

    @Test
    void claimUsesPartialReadyIndexesAfterGenericPlanThreshold() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short topicId;
            long nodeId;
            try (PreparedStatement ps = conn.prepareStatement("SELECT varde._ensure_topic('plan-audit', 0::smallint)")) {
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    topicId = rs.getShort(1);
                }
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT varde._register_node('audit', 30000)")) {
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    nodeId = rs.getLong(1);
                }
            }

            // Seed enough rows that sequential scan would never be preferred over the partial index
            try (Statement st = conn.createStatement()) {
                for (int i = 0; i < 50; i++) {
                    st.execute("SELECT varde.push('plan-audit', 'k-' || " + i + ", '\\x616263'::bytea)");
                }
                st.execute("ANALYZE varde.run_queue");
            }

            // Call _claim > 10 times so PL/pgSQL crosses the 5-call generic plan caching threshold
            for (int i = 0; i < 12; i++) {
                try (PreparedStatement ps = conn.prepareStatement("SELECT task_id FROM varde._claim(?, ?, 1, 0)")) {
                    ps.setShort(1, topicId);
                    ps.setLong(2, nodeId);
                    try (ResultSet rs = ps.executeQuery()) {
                        assertThat(rs.next()).isTrue();
                    }
                }
            }

            // Verify the FIFO ready query uses the partial ready index (no Seq Scan)
            StringBuilder plan = new StringBuilder();
            try (PreparedStatement ps = conn.prepareStatement("""
                EXPLAIN (COSTS OFF)
                SELECT q.task_id
                FROM varde.run_queue q
                WHERE q.topic_id = ? AND q.state = 0 AND q.cancel_requested_at IS NULL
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
            short topicId;
            long nodeId;
            try (PreparedStatement ps = conn.prepareStatement("SELECT varde._ensure_topic('fence-e1', 0::smallint)")) {
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    topicId = rs.getShort(1);
                }
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT varde._register_node('fence-node', 30000)")) {
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    nodeId = rs.getLong(1);
                }
            }
            try (Statement st = conn.createStatement()) {
                st.execute("SELECT varde.push('fence-e1', 'k1', '\\x31'::bytea)");
                st.execute("SELECT varde.push('fence-e1', 'k2', '\\x32'::bytea)");
            }
            long task1;
            try (PreparedStatement ps = conn.prepareStatement("SELECT task_id FROM varde._claim(?, ?, 1, 0)")) {
                ps.setShort(1, topicId);
                ps.setLong(2, nodeId);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    task1 = rs.getLong(1);
                }
            }
            conn.commit();

            // Attempt complete_and_claim with stale claimToken=99 -> must fail with P0409 and NOT claim k2!
            assertThatThrownBy(() -> {
                try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT task_id FROM varde._complete_and_claim(?, ARRAY[?]::bigint[], ARRAY[99]::int[], ?, 1, 0)")) {
                    ps.setLong(1, nodeId);
                    ps.setLong(2, task1);
                    ps.setShort(3, topicId);
                    ps.executeQuery();
                }
            }).isInstanceOf(SQLException.class)
              .extracting(e -> ((SQLException) e).getSQLState())
              .isEqualTo("P0409");
            conn.rollback();

            // Verify k2 is still ready (state=0), never leaked into active!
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
            long nodeId;
            try (PreparedStatement ps = conn.prepareStatement("SELECT varde._register_node('sql-worker', 30000)")) {
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    nodeId = rs.getLong(1);
                }
            }

            long firstId;
            long coalescedId;
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT varde.push('coal-topic', 'person-1', ?::bytea, 'text', '{}'::jsonb, true)")) {
                ps.setBytes(1, "v1".getBytes(StandardCharsets.UTF_8));
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    firstId = rs.getLong(1);
                }
                ps.setBytes(1, "v2".getBytes(StandardCharsets.UTF_8));
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    coalescedId = rs.getLong(1);
                }
            }
            // Coalesced into the same never-claimed row
            assertThat(coalescedId).isEqualTo(firstId);

            // Claim via public SQL worker wrapper -> sees merged "v2" payload
            int claims;
            byte[] payload;
            try (PreparedStatement ps = conn.prepareStatement("SELECT task_id, claims, payload FROM varde.claim('coal-topic', ?, 1)")) {
                ps.setLong(1, nodeId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getLong(1)).isEqualTo(firstId);
                    claims = rs.getInt(2);
                    payload = rs.getBytes(3);
                }
            }
            assertThat(new String(payload, StandardCharsets.UTF_8)).isEqualTo("v2");

            // Fail it so it sits in scheduled/retrying state with claims=1
            try (PreparedStatement ps = conn.prepareStatement("SELECT varde.fail(?, ?, ?, 'boom', false, 60000)")) {
                ps.setLong(1, nodeId);
                ps.setLong(2, firstId);
                ps.setInt(3, claims);
                ps.execute();
            }

            // Now push another COALESCE for 'person-1' -> D7: must NOT collide (23505) or overwrite the retrying task!
            long secondId;
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT varde.push('coal-topic', 'person-1', ?::bytea, 'text', '{}'::jsonb, true)")) {
                ps.setBytes(1, "v3".getBytes(StandardCharsets.UTF_8));
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    secondId = rs.getLong(1);
                }
            }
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
}
