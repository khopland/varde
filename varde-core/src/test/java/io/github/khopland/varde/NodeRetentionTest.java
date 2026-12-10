package io.github.khopland.varde;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.engine.PostgresProtocol;
import io.github.khopland.varde.engine.SchemaMigrator;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Housekeeping prune of stopped / lease-expired {@code varde.node} rows, checked directly against Postgres
 * with a movable DB clock offset.
 */
class NodeRetentionTest {

    private static final Duration RETENTION = Duration.ofDays(7);
    private static final Duration LEASE = Duration.ofSeconds(30);

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;
    private static final AtomicReference<Duration> OFFSET = new AtomicReference<>(Duration.ZERO);
    private static final PostgresProtocol PROTOCOL = PostgresProtocol.create(OFFSET::get);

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
        cfg.setMaximumPoolSize(4);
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

    @BeforeEach
    void resetClock() {
        OFFSET.set(Duration.ZERO);
    }

    @Test
    void stoppedNodeOlderThanRetentionIsDeleted() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            long node = PROTOCOL.registerNode(conn, "old-stopped", LEASE);
            PROTOCOL.unregisterNode(conn, node);

            OFFSET.set(RETENTION.plusDays(1));
            assertThat(PROTOCOL.pruneStoppedNodes(conn, RETENTION, 100)).isGreaterThanOrEqualTo(1);
            assertThat(nodeExists(conn, node)).isFalse();
        }
    }

    @Test
    void stoppedNodeWithinRetentionIsKept() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            long node = PROTOCOL.registerNode(conn, "recent-stopped", LEASE);
            PROTOCOL.unregisterNode(conn, node);

            OFFSET.set(RETENTION.minusDays(1));
            PROTOCOL.pruneStoppedNodes(conn, RETENTION, 100);
            assertThat(nodeExists(conn, node)).isTrue();
        }
    }

    @Test
    void liveNodeIsKept() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            OFFSET.set(RETENTION.plusDays(30));
            long node = PROTOCOL.registerNode(conn, "live", LEASE);

            assertThat(PROTOCOL.pruneStoppedNodes(conn, Duration.ZERO, 100)).isGreaterThanOrEqualTo(0);
            assertThat(nodeExists(conn, node)).isTrue();
        }
    }

    @Test
    void leaseExpiredNodeOlderThanRetentionIsDeleted() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            long node = PROTOCOL.registerNode(conn, "crashed", LEASE);

            OFFSET.set(RETENTION.plusDays(1));
            PROTOCOL.pruneStoppedNodes(conn, RETENTION, 100);
            assertThat(nodeExists(conn, node)).isFalse();
        }
    }

    @Test
    void deadNodeStillReferencedByClaimedTaskIsKept() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short topic = PROTOCOL.ensureTopic(conn, "node-retention-claimed", TopicOptions.builder().build());
            long node = PROTOCOL.registerNode(conn, "crashed-with-work", LEASE);
            long task = push(conn, topic, "k");
            assertThat(PROTOCOL.claim(conn, topic, node, 1, 0))
                .extracting(PostgresProtocol.ClaimedRow::taskId)
                .containsExactly(task);

            // Lease long expired and row marked stopped, but the claimed task still points at it
            markStopped(conn, node);
            OFFSET.set(RETENTION.plusDays(1));
            PROTOCOL.pruneStoppedNodes(conn, RETENTION, 100);
            assertThat(nodeExists(conn, node)).isTrue();

            // Orphan reconciliation requeues the task, after which the node row can go
            PROTOCOL.promoteAndExpire(conn, 500);
            assertThat(claimedBy(conn, task)).isNull();
            PROTOCOL.pruneStoppedNodes(conn, RETENTION, 100);
            assertThat(nodeExists(conn, node)).isFalse();
        }
    }

    @Test
    void pruneIsBoundedByLimit() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            for (int i = 0; i < 5; i++) {
                PROTOCOL.unregisterNode(conn, PROTOCOL.registerNode(conn, "batch-" + i, LEASE));
            }
            OFFSET.set(RETENTION.plusDays(1));
            assertThat(PROTOCOL.pruneStoppedNodes(conn, RETENTION, 2)).isEqualTo(2);
            int rest = 0;
            int n;
            while ((n = PROTOCOL.pruneStoppedNodes(conn, RETENTION, 2)) > 0) {
                assertThat(n).isLessThanOrEqualTo(2);
                rest += n;
            }
            assertThat(rest).isGreaterThanOrEqualTo(3);
        }
    }

    private static long push(Connection conn, short topicId, String ident) throws SQLException {
        return PROTOCOL.pushBatch(conn, topicId, List.of(new PostgresProtocol.EncodedPush(
            ident, "text", ident.getBytes(StandardCharsets.UTF_8), "{}", "{}",
            false, (short) 0, null, null, null, null, null
        ))).getFirst().taskId();
    }

    private static void markStopped(Connection conn, long nodeId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "UPDATE varde.node SET stopped_at = expires_at WHERE id = ?")) {
            ps.setLong(1, nodeId);
            ps.executeUpdate();
        }
    }

    private static boolean nodeExists(Connection conn, long nodeId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT EXISTS (SELECT 1 FROM varde.node WHERE id = ?)")) {
            ps.setLong(1, nodeId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    private static Long claimedBy(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT node_id FROM varde.run_queue WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getObject(1, Long.class);
            }
        }
    }
}
