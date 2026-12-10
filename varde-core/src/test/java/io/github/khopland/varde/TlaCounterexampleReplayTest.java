package io.github.khopland.varde;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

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
 * Replays TLA+ counterexamples directly against Varde's VOLATILE PL/pgSQL state machine on Postgres 17:
 * those from pgtasks's READ COMMITTED model, and those found by Varde's own model of the sharded
 * SINGULAR protocol ({@code model/Shards.tla}).
 */
class TlaCounterexampleReplayTest {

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

    /**
     * Replays ClaimRequeueUnfenced:
     * 1) Node 1's expired active task is requeued cleanly by _promote_and_expire (claims stays 1 -> ready).
     * 2) Once Node 2 claims it (claims = 2), a stale completion from Node 1 (claims = 1) is fenced out
     *    and never clobbers Node 2's active claim, nor does _promote_and_expire touch Node 2's live claim.
     */
    @Test
    void claimRequeueUnfencedProtectsReclaimedTaskByTaskIdAndClaims() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short topicId = ensureTopic(conn, "tla-requeue", 0, 0);
            long deadNode = registerNode(conn, "dead-node", 100);
            long liveNode = registerNode(conn, "live-node", 60_000);

            long taskId = pushSimple(conn, "tla-requeue", "k1", "p1", false, null);
            int claim1 = claimOne(conn, topicId, deadNode);
            assertThat(claim1).isEqualTo(1);

            // Force deadNode to expire in the past
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.node SET expires_at = now() - interval '10 seconds' WHERE id = ?")) {
                ps.setLong(1, deadNode);
                ps.executeUpdate();
            }

            // Housekeeper requeues expired deadNode's active task using two-phase (task_id, claims) fence
            int requeued = promoteAndExpireRequeued(conn);
            assertThat(requeued).isEqualTo(1);

            // Live node reclaims -> claims monotonically increments to 2
            int claim2 = claimOne(conn, topicId, liveNode);
            assertThat(claim2).isEqualTo(2);

            // Stale Node 1 attempts to complete with claim1=1 -> fenced (returns 0)!
            try (PreparedStatement ps = conn.prepareStatement("SELECT varde._complete_batch(?, ARRAY[?]::bigint[], ARRAY[?]::int[])")) {
                ps.setLong(1, deadNode);
                ps.setLong(2, taskId);
                ps.setInt(3, claim1);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    assertThat(rs.getInt(1)).isZero();
                }
            }

            // Second housekeeper pass must NOT requeue Node 2's live claim
            assertThat(promoteAndExpireRequeued(conn)).isZero();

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

    /**
     * Replays GroupsCountFirst:
     * 6 concurrent workers race to claim from a topic with max_active_per_group = 1 and 8 ready tasks
     * in the same group. Because _claim locks the group BEFORE counting in a separate statement,
     * strictly 1 task is claimed across all 6 concurrent transactions.
     */
    @Test
    void groupsCountFirstNeverExceedsMaxActivePerGroupUnderConcurrentClaims() throws Exception {
        short topicId;
        try (Connection conn = ds.getConnection()) {
            topicId = ensureTopic(conn, "tla-groups-count-first", 0, 1);
            for (int i = 0; i < 8; i++) {
                pushSimple(conn, "tla-groups-count-first", "gk-" + i, "v" + i, false, "hot-group");
            }
        }

        int workers = 6;
        CountDownLatch ready = new CountDownLatch(workers);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger totalClaimed = new AtomicInteger();

        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Void>> futures = new ArrayList<>();
            for (int i = 0; i < workers; i++) {
                final int idx = i;
                futures.add(exec.submit((Callable<Void>) () -> {
                    try (Connection conn = ds.getConnection()) {
                        long nodeId = registerNode(conn, "grp-worker-" + idx, 60_000);
                        ready.countDown();
                        go.await();
                        try (PreparedStatement ps = conn.prepareStatement("SELECT task_id FROM varde._claim(?, ?, 5, 0)")) {
                            ps.setShort(1, topicId);
                            ps.setLong(2, nodeId);
                            try (ResultSet rs = ps.executeQuery()) {
                                while (rs.next()) {
                                    totalClaimed.incrementAndGet();
                                }
                            }
                        }
                    }
                    return null;
                }));
            }
            ready.await();
            go.countDown();
            for (Future<Void> f : futures) {
                f.get();
            }
        }

        assertThat(totalClaimed.get()).isEqualTo(1);
    }

    /**
     * Replays GroupsE1Unlocked:
     * Races _complete_and_claim against a concurrent _claim on a topic with max_active_per_group = 1.
     * After both commit, at most 1 task in the group may be active.
     */
    @Test
    void groupsE1CompleteAndClaimEnforcesGroupCapUnderRace() throws Exception {
        short topicId;
        long nodeA;
        long nodeB;
        long firstTaskId;
        try (Connection conn = ds.getConnection()) {
            topicId = ensureTopic(conn, "tla-groups-e1", 0, 1);
            nodeA = registerNode(conn, "e1-node-a", 60_000);
            nodeB = registerNode(conn, "e1-node-b", 60_000);
            firstTaskId = pushSimple(conn, "tla-groups-e1", "g1", "v1", false, "grp-1");
            pushSimple(conn, "tla-groups-e1", "g2", "v2", false, "grp-1");
            pushSimple(conn, "tla-groups-e1", "g3", "v3", false, "grp-1");
            assertThat(claimOne(conn, topicId, nodeA)).isEqualTo(1);
        }

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger claimedCount = new AtomicInteger();

        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Void> f1 = exec.submit(() -> {
                try (Connection conn = ds.getConnection()) {
                    ready.countDown();
                    go.await();
                    try (PreparedStatement ps = conn.prepareStatement(
                        "SELECT task_id FROM varde._complete_and_claim(?, ARRAY[?]::bigint[], ARRAY[1]::int[], ?, 2, 0)")) {
                        ps.setLong(1, nodeA);
                        ps.setLong(2, firstTaskId);
                        ps.setShort(3, topicId);
                        try (ResultSet rs = ps.executeQuery()) {
                            while (rs.next()) {
                                claimedCount.incrementAndGet();
                            }
                        }
                    }
                }
                return null;
            });
            Future<Void> f2 = exec.submit(() -> {
                try (Connection conn = ds.getConnection()) {
                    ready.countDown();
                    go.await();
                    try (PreparedStatement ps = conn.prepareStatement("SELECT task_id FROM varde._claim(?, ?, 2, 0)")) {
                        ps.setShort(1, topicId);
                        ps.setLong(2, nodeB);
                        try (ResultSet rs = ps.executeQuery()) {
                            while (rs.next()) {
                                claimedCount.incrementAndGet();
                            }
                        }
                    }
                }
                return null;
            });
            ready.await();
            go.countDown();
            f1.get();
            f2.get();
        }

        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "SELECT count(*) FROM varde.run_queue WHERE topic_id = ? AND group_key = 'grp-1' AND state = 1")) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                assertThat(rs.getInt(1)).isLessThanOrEqualTo(1);
                assertThat(claimedCount.get()).isEqualTo(rs.getInt(1));
            }
        }
    }

    /**
     * Replays CoalesceWaitingIndex + mixed APPEND/COALESCE coexistence on the same identifier.
     */
    @Test
    void coalesceCoexistsWithAppendAndRetryingTasksWithoutUniqueViolations() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short topicId = ensureTopic(conn, "tla-coalesce-mixed", 1, 0);
            long nodeId = registerNode(conn, "coal-node", 60_000);

            long appendId = pushSimple(conn, "tla-coalesce-mixed", "fnr-77", "append-1", false, null);
            long coal1 = pushSimple(conn, "tla-coalesce-mixed", "fnr-77", "coal-1", true, null);
            long coal2 = pushSimple(conn, "tla-coalesce-mixed", "fnr-77", "coal-2", true, null);
            long append2 = pushSimple(conn, "tla-coalesce-mixed", "fnr-77", "append-2", false, null);

            // APPEND rows are distinct; the two never-claimed COALESCE rows merged into coal1
            assertThat(coal1).isNotEqualTo(appendId);
            assertThat(coal2).isEqualTo(coal1);
            assertThat(append2).isNotEqualTo(coal1);

            // Claim appendId and fail it into retrying state (claims = 1)
            assertThat(claimOne(conn, topicId, nodeId)).isEqualTo(1);
            try (PreparedStatement ps = conn.prepareStatement("SELECT varde.fail(?, ?, 1, 'retry', false, 60000)")) {
                ps.setLong(1, nodeId);
                ps.setLong(2, appendId);
                ps.execute();
            }

            // Another COALESCE merges cleanly into the still-never-claimed coal1 row (not appendId!)
            long coal3 = pushSimple(conn, "tla-coalesce-mixed", "fnr-77", "coal-3", true, null);
            assertThat(coal3).isEqualTo(coal1);
        }
    }

    /**
     * Replays CompleteAndClaimUnfenced: stale claim token rolls back the entire transaction (P0409).
     */
    @Test
    void completeAndClaimUnfencedRollsBackOnStaleClaim() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            short topicId = ensureTopic(conn, "tla-e1-fence", 0, 0);
            long nodeId = registerNode(conn, "e1-fence-node", 60_000);
            long t1 = pushSimple(conn, "tla-e1-fence", "a", "1", false, null);
            long t2 = pushSimple(conn, "tla-e1-fence", "b", "2", false, null);
            assertThat(claimOne(conn, topicId, nodeId)).isEqualTo(1);
            conn.commit();

            assertThatThrownBy(() -> {
                try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT task_id FROM varde._complete_and_claim(?, ARRAY[?]::bigint[], ARRAY[777]::int[], ?, 1, 0)")) {
                    ps.setLong(1, nodeId);
                    ps.setLong(2, t1);
                    ps.setShort(3, topicId);
                    ps.executeQuery();
                }
            }).isInstanceOf(SQLException.class)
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

    /**
     * Replays the Shards.tla counterexample to "priority first": a waiting retry holds back only tasks behind
     * it in {@code (priority DESC, task_id ASC)} order, matching claim order when it becomes due.
     *
     * <p>Covers both halves of the rule:
     * <ul>
     *   <li>A higher-priority task pushed after a lower-priority waiting retry is not held behind it and runs
     *       ahead of both the retry and an earlier lower-priority task.</li>
     *   <li>A higher-priority waiting retry holds back an earlier lower-priority task, and a same-priority
     *       waiting retry still holds back tasks pushed after it.</li>
     * </ul>
     */
    @Test
    void waitingRetryOrdersByPriorityAndTaskId() throws SQLException {
        String topic = "tla-waiting-retry-order";
        try (Connection conn = ds.getConnection()) {
            short topicId = ensureTopic(conn, topic, 1, 0);
            long node = registerNode(conn, "held-node", 60_000);

            long delayed = pushWithPriority(conn, topic, 0, true);
            long first = pushWithPriority(conn, topic, 0, false);
            long afterFirst = pushWithPriority(conn, topic, 0, false);
            // A delayed task that has never run does not block its identifier
            assertThat(claimIds(conn, topicId, node)).containsExactly(first);
            failWithRetry(conn, node, first, 3_600_000);

            runNow(conn, delayed);
            long urgent = pushWithPriority(conn, topic, 1, false);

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

    private static long pushWithPriority(Connection conn, String topic, int priority, boolean delayed) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT varde.push(?, 'k', '\\x00'::bytea, 'bin', '{}'::jsonb, false, ?, NULL, NULL, "
                + "CASE WHEN ? THEN now() + interval '1 hour' END)")) {
            ps.setString(1, topic);
            ps.setInt(2, priority);
            ps.setBoolean(3, delayed);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private static List<Long> claimIds(Connection conn, short topicId, long nodeId) throws SQLException {
        List<Long> ids = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT task_id FROM varde._claim(?, ?, 10, 0) ORDER BY task_id")) {
            ps.setShort(1, topicId);
            ps.setLong(2, nodeId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    ids.add(rs.getLong(1));
                }
            }
        }
        return ids;
    }

    private static void failWithRetry(Connection conn, long nodeId, long taskId, long retryMs) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT dead FROM varde._fail_batch(?, ARRAY[?::bigint], ARRAY[1], ARRAY[0::smallint], ARRAY['boom'], ARRAY[?::bigint])")) {
            ps.setLong(1, nodeId);
            ps.setLong(2, taskId);
            ps.setLong(3, retryMs);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getBoolean(1)).isFalse();
            }
        }
    }

    private static void runNow(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT sum(affected) FROM varde._run_now(ARRAY[?::bigint])")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(1);
            }
        }
    }

    private static void complete(Connection conn, long nodeId, long taskId, int claims) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde._complete_batch(?, ARRAY[?::bigint], ARRAY[?::int])")) {
            ps.setLong(1, nodeId);
            ps.setLong(2, taskId);
            ps.setInt(3, claims);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(1);
            }
        }
    }

    private static short ensureTopic(Connection conn, String name, int ordering, int maxGroup) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT varde._ensure_topic(?, ?::smallint, false, ?)")) {
            ps.setString(1, name);
            ps.setShort(2, (short) ordering);
            ps.setInt(3, maxGroup);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getShort(1);
            }
        }
    }

    private static long registerNode(Connection conn, String name, long leaseMs) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde._register_node(?, ?)")) {
            ps.setString(1, name);
            ps.setLong(2, leaseMs);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private static long pushSimple(Connection conn, String topic, String ident, String body, boolean coalesce, String groupKey) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT varde.push(?, ?, ?::bytea, 'text', '{}'::jsonb, ?, 0::smallint, ?)")) {
            ps.setString(1, topic);
            ps.setString(2, ident);
            ps.setBytes(3, body.getBytes(StandardCharsets.UTF_8));
            ps.setBoolean(4, coalesce);
            ps.setString(5, groupKey);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private static int claimOne(Connection conn, short topicId, long nodeId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT claims FROM varde._claim(?, ?, 1, 0)")) {
            ps.setShort(1, topicId);
            ps.setLong(2, nodeId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getInt(1);
            }
        }
    }

    private static int promoteAndExpireRequeued(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT requeued FROM varde._promote_and_expire(500)")) {
            rs.next();
            return rs.getInt(1);
        }
    }
}
