package io.github.khopland.varde;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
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
 * Replays TLA+ counterexamples directly against Varde's Java + plain-SQL state machine on Postgres 17:
 * {@code ClaimRequeueUnfenced}, {@code CoalesceWaitingIndex}, {@code CompleteAndClaimUnfenced},
 * and the {@code model/Shards.tla} waiting-retry priority ordering invariant.
 */
class TlaCounterexampleReplayTest {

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
        cfg.setMaximumPoolSize(20);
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
    void claimRequeueUnfencedProtectsReclaimedTaskByTaskIdAndClaims() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short topicId = ensureTopic(conn, "tla-requeue", Ordering.FIFO);
            long deadNode = registerNode(conn, "dead-node", 60_000);
            long liveNode = registerNode(conn, "live-node", 60_000);

            long taskId = pushSimple(conn, topicId, "k1", "p1", false);
            int claim1 = claimOne(conn, topicId, deadNode);
            assertThat(claim1).isEqualTo(1);

            // Force deadNode to expire in the past
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.node SET expires_at = now() - interval '10 seconds' WHERE id = ?")) {
                ps.setLong(1, deadNode);
                ps.executeUpdate();
            }

            // Housekeeper requeues expired deadNode's active task using two-phase (task_id, claims) fence
            assertThat(PROTOCOL.promoteAndExpire(conn, 500).requeued()).isEqualTo(1);

            // Live node reclaims -> claims monotonically increments to 2
            int claim2 = claimOne(conn, topicId, liveNode);
            assertThat(claim2).isEqualTo(2);

            // Stale Node 1 attempts to complete with claim1=1 -> fenced (returns 0)!
            assertThat(PROTOCOL.completeBatch(conn, deadNode, new long[] { taskId }, new int[] { claim1 })).isZero();

            // Second housekeeper pass must NOT requeue Node 2's live claim
            assertThat(PROTOCOL.promoteAndExpire(conn, 500).requeued()).isZero();

            // Verify task is still active on liveNode with claims=2
            try (PreparedStatement ps = conn.prepareStatement("SELECT state, node_id, claims FROM varde.run_queue WHERE task_id = ?")) {
                ps.setLong(1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getShort(1)).isEqualTo((short) 1);
                    assertThat(rs.getLong(2)).isEqualTo(liveNode);
                    assertThat(rs.getInt(3)).isEqualTo(2);
                }
            }
        }
    }

    @Test
    void coalesceCoexistsWithAppendAndRetryingTasksWithoutUniqueViolations() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short topicId = ensureTopic(conn, "tla-coalesce-mixed", Ordering.SINGULAR);
            long nodeId = registerNode(conn, "coal-node", 60_000);

            long appendId = pushSimple(conn, topicId, "customer-77", "append-1", false);
            long coal1 = pushSimple(conn, topicId, "customer-77", "coal-1", true);
            long coal2 = pushSimple(conn, topicId, "customer-77", "coal-2", true);
            long append2 = pushSimple(conn, topicId, "customer-77", "append-2", false);

            assertThat(coal1).isNotEqualTo(appendId);
            assertThat(coal2).isEqualTo(coal1);
            assertThat(append2).isNotEqualTo(coal1);

            // Claim appendId and fail it into retrying state (claims = 1)
            assertThat(claimOne(conn, topicId, nodeId)).isEqualTo(1);
            PROTOCOL.failBatch(conn, nodeId, new long[] { appendId }, new int[] { 1 },
                new short[] { 0 }, new String[] { "retry" }, new Long[] { 60_000L });

            // Another COALESCE merges cleanly into the still-never-claimed coal1 row (not appendId!)
            long coal3 = pushSimple(conn, topicId, "customer-77", "coal-3", true);
            assertThat(coal3).isEqualTo(coal1);
        }
    }

    @Test
    void completeAndClaimUnfencedRollsBackOnStaleClaim() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            short topicId = ensureTopic(conn, "tla-e1-fence", Ordering.FIFO);
            long nodeId = registerNode(conn, "e1-fence-node", 60_000);
            long t1 = pushSimple(conn, topicId, "a", "1", false);
            long t2 = pushSimple(conn, topicId, "b", "2", false);
            assertThat(claimOne(conn, topicId, nodeId)).isEqualTo(1);
            conn.commit();

            assertThatThrownBy(() -> PROTOCOL.completeAndClaim(
                conn, nodeId, new long[] { t1 }, new int[] { 777 }, topicId, 1, 0
            )).isInstanceOf(SQLException.class)
              .extracting(e -> ((SQLException) e).getSQLState())
              .isEqualTo("P0409");
            conn.rollback();

            // t2 must still be ready (state = 0)
            try (PreparedStatement ps = conn.prepareStatement("SELECT state FROM varde.run_queue WHERE task_id = ?")) {
                ps.setLong(1, t2);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getShort(1)).isEqualTo((short) 0);
                }
            }
        }
    }

    @Test
    void waitingRetryOrdersByPriorityAndTaskId() throws SQLException {
        String topic = "tla-waiting-retry-order";
        try (Connection conn = ds.getConnection()) {
            short topicId = ensureTopic(conn, topic, Ordering.SINGULAR);
            long node = registerNode(conn, "held-node", 60_000);

            long delayed = pushWithPriority(conn, topicId, 0, true);
            long first = pushWithPriority(conn, topicId, 0, false);
            long afterFirst = pushWithPriority(conn, topicId, 0, false);
            assertThat(claimIds(conn, topicId, node)).containsExactly(first);
            failWithRetry(conn, node, first, 3_600_000);

            runNow(conn, delayed);
            long urgent = pushWithPriority(conn, topicId, 1, false);

            // urgent (prio 1) beats both first (prio 0, retrying) and delayed (prio 0, earlier id)
            assertThat(claimIds(conn, topicId, node)).containsExactly(urgent);
            // If urgent itself fails and retries, it holds back delayed (prio 0) and afterFirst (prio 0)
            failWithRetry(conn, node, urgent, 3_600_000);
            assertThat(claimIds(conn, topicId, node)).isEmpty();

            runNow(conn, urgent);
            assertThat(claimIds(conn, topicId, node)).containsExactly(urgent);
            complete(conn, node, urgent, 2);

            // With urgent done, delayed (id < first) is ahead of the retrying first; afterFirst (id > first) waits
            assertThat(claimIds(conn, topicId, node)).containsExactly(delayed);
            complete(conn, node, delayed, 1);
            assertThat(claimIds(conn, topicId, node)).isEmpty();

            // Once first is due, it runs ahead of afterFirst
            runNow(conn, first);
            assertThat(claimIds(conn, topicId, node)).containsExactly(first);
            complete(conn, node, first, 2);
            assertThat(claimIds(conn, topicId, node)).containsExactly(afterFirst);
            complete(conn, node, afterFirst, 1);
        }
    }

    @Test
    void coalescePushWithOlderTransactionTimestampDoesNotDemoteReadyTask() throws Exception {
        try (Connection txOld = ds.getConnection();
             Connection connNew = ds.getConnection()) {
            short topicId = ensureTopic(connNew, "tla-coalesce-no-demote", Ordering.SINGULAR);

            // Start an older transaction so its now() (transaction_timestamp) precedes connNew's push
            txOld.setAutoCommit(false);
            Instant oldNow = PROTOCOL.dbNow(txOld);
            while (!PROTOCOL.dbNow(connNew).isAfter(oldNow)) {
                Thread.sleep(2);
            }

            // connNew pushes an immediately ready COALESCE task (state = 0, run_at = connNewNow > oldNow)
            long id = pushSimple(connNew, topicId, "k-demote", "v1", true);

            // txOld coalesces a delayed update onto the same key; LEAST(q.run_at, EXCLUDED.run_at) = q.run_at > oldNow,
            // so without checking q.state = 0 it would demote the already-ready task back to state = 2.
            long mergedId = PROTOCOL.pushBatch(txOld, topicId, List.of(new PostgresProtocol.EncodedPush(
                "k-demote", "text", "v2".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                true, (short) 0, null, oldNow.plus(Duration.ofHours(1)), null, null, null
            ))).getFirst().taskId();
            txOld.commit();
            txOld.setAutoCommit(true);

            assertThat(mergedId).isEqualTo(id);
            try (PreparedStatement ps = connNew.prepareStatement("SELECT state FROM varde.run_queue WHERE task_id = ?")) {
                ps.setLong(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getShort(1)).isEqualTo((short) 0);
                }
            }
        }
    }

    private static long pushWithPriority(Connection conn, short topicId, int priority, boolean delayed) throws SQLException {
        Instant runAt = delayed ? PROTOCOL.dbNow(conn).plus(Duration.ofHours(1)) : null;
        return PROTOCOL.pushBatch(conn, topicId, List.of(new PostgresProtocol.EncodedPush(
            "k", "bin", new byte[] { 0 }, "{}", "{}", false, (short) priority, null, runAt, null, null, null
        ))).getFirst().taskId();
    }

    private static List<Long> claimIds(Connection conn, short topicId, long nodeId) throws SQLException {
        return PROTOCOL.claim(conn, topicId, nodeId, 10, 0).stream()
            .map(PostgresProtocol.ClaimedRow::taskId)
            .sorted()
            .toList();
    }

    private static void failWithRetry(Connection conn, long nodeId, long taskId, long retryMs) throws SQLException {
        var outcomes = PROTOCOL.failBatchDetailed(conn, nodeId, new long[] { taskId }, new int[] { 1 },
            new short[] { 0 }, new String[] { "boom" }, new Long[] { retryMs });
        assertThat(outcomes).hasSize(1);
        assertThat(outcomes.getFirst().dead()).isFalse();
    }

    private static void runNow(Connection conn, long taskId) throws SQLException {
        assertThat(PROTOCOL.runNow(conn, new long[] { taskId }).affected()).isEqualTo(1);
    }

    private static void complete(Connection conn, long nodeId, long taskId, int claims) throws SQLException {
        assertThat(PROTOCOL.completeBatch(conn, nodeId, new long[] { taskId }, new int[] { claims })).isEqualTo(1);
    }

    private static short ensureTopic(Connection conn, String name, Ordering ordering) throws SQLException {
        return PROTOCOL.ensureTopic(conn, name, TopicOptions.builder().ordering(ordering).build());
    }

    private static long registerNode(Connection conn, String name, long leaseMs) throws SQLException {
        return PROTOCOL.registerNode(conn, name, Duration.ofMillis(leaseMs));
    }

    private static long pushSimple(Connection conn, short topicId, String ident, String body, boolean coalesce) throws SQLException {
        return PROTOCOL.pushBatch(conn, topicId, List.of(new PostgresProtocol.EncodedPush(
            ident, "text", body.getBytes(StandardCharsets.UTF_8), "{}", "{}",
            coalesce, (short) 0, null, null, null, null, null
        ))).getFirst().taskId();
    }

    private static int claimOne(Connection conn, short topicId, long nodeId) throws SQLException {
        List<PostgresProtocol.ClaimedRow> claimed = PROTOCOL.claim(conn, topicId, nodeId, 1, 0);
        assertThat(claimed).hasSize(1);
        return claimed.getFirst().claimToken();
    }
}
