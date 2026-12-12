package io.github.khopland.varde;

import java.nio.charset.StandardCharsets;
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
 * SINGULAR lane rules in {@link PostgresProtocol#claim} and history retention, checked directly against Postgres.
 */
class SingularLaneAndRetentionTest {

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
        cfg.setMaximumPoolSize(10);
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
    void retryingTaskKeepsItsPlaceInLineEvenWithoutBlockLaneOnDeadLetter() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short topic = ensureTopic(conn, "lane-retry", Ordering.SINGULAR, 7);
            long node = registerNode(conn, "lane-retry-node");
            long x1 = push(conn, topic, "order-42", false);
            long x2 = push(conn, topic, "order-42", false);

            assertThat(claim(conn, topic, node, 1)).containsExactly(x1);
            fail(conn, node, x1, 60_000);

            // x2 must wait while x1 waits out its backoff
            assertThat(claim(conn, topic, node, 10)).isEmpty();

            // Once x1 is due again it runs first, then x2
            makeDueAndPromote(conn, x1);
            assertThat(claim(conn, topic, node, 10)).containsExactly(x1);
            complete(conn, node, x1, 2);
            assertThat(claim(conn, topic, node, 10)).containsExactly(x2);
        }
    }

    @Test
    void laterTaskKeepsItsPlaceInLine() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short topic = ensureTopic(conn, "lane-later", Ordering.SINGULAR, 7);
            long node = registerNode(conn, "lane-later-node");
            long y1 = push(conn, topic, "poll-7", false);
            push(conn, topic, "poll-7", false);

            assertThat(claim(conn, topic, node, 1)).containsExactly(y1);
            PROTOCOL.laterBatch(conn, node, new long[] { y1 }, new int[] { 1 },
                new long[] { Duration.ofHours(1).toNanos() / 1_000L });
            assertThat(claim(conn, topic, node, 10)).isEmpty();
        }
    }

    @Test
    void laterBatchPreservesPendingCancelAndMakesTaskReadyToDrain() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            short topic = ensureTopic(conn, "lane-later-cancel", Ordering.FIFO, 7);
            long node = registerNode(conn, "lane-later-cancel-node");
            long t1 = push(conn, topic, "cancel-me", false);

            assertThat(claim(conn, topic, node, 1)).containsExactly(t1);
            // Operator requests cancellation while task is active
            assertThat(PROTOCOL.cancelTasks(conn, new long[] { t1 }).affected()).isEqualTo(1);
            // Handler returns Decision.later(1h) without noticing cancel
            assertThat(PROTOCOL.laterBatch(conn, node, new long[] { t1 }, new int[] { 1 },
                new long[] { Duration.ofHours(1).toNanos() / 1_000L })).isEqualTo(1);

            // Next claim must drain t1 as CANCELLED immediately rather than delaying it for 1h or re-running it
            assertThat(claim(conn, topic, node, 10)).isEmpty();
            try (PreparedStatement ps = conn.prepareStatement(
                     "SELECT outcome FROM varde.task_outcome WHERE task_id = ?")) {
                ps.setLong(1, t1);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getShort(1)).isEqualTo((short) 2); // CANCELLED
                }
            }
        }
    }

    @Test
    void lockedHeadBlocksItsKeyInsteadOfBeingSkipped() throws Exception {
        try (Connection conn = ds.getConnection();
             Connection app = ds.getConnection()) {
            short topic = ensureTopic(conn, "lane-locked-head", Ordering.SINGULAR, 7);
            long node = registerNode(conn, "lane-locked-head-node");
            long x1 = push(conn, topic, "acct-7", true);   // never-claimed, coalescable head
            long x2 = push(conn, topic, "acct-7", false);  // plain append behind it

            // An application transaction coalesces into x1 and stays open, holding x1's row lock
            app.setAutoCommit(false);
            assertThat(push(app, topic, "acct-7", true)).isEqualTo(x1);

            assertThat(claim(conn, topic, node, 10)).doesNotContain(x2).isEmpty();

            app.commit();
            assertThat(claim(conn, topic, node, 10)).containsExactly(x1);
            assertThat(x2).isGreaterThan(x1);
        }
    }

    @Test
    void claimLocksOnlyShardsWithWorkSoOtherClaimersStillGetNewKeys() throws Exception {
        try (Connection a = ds.getConnection();
             Connection b = ds.getConnection()) {
            short topic = ensureTopic(b, "lane-shards", Ordering.SINGULAR, 7);
            long node = registerNode(b, "lane-shards-node");
            List<String> keys = List.of("k-1", "k-2", "k-3");
            for (String key : keys) {
                push(b, topic, key, false);
            }
            String lateKey = keyOutsideShardsOf(b, keys);

            // Claimer A asks for far more than exists and keeps its transaction open
            a.setAutoCommit(false);
            assertThat(claim(a, topic, node, 50)).hasSize(3);
            assertThat(shardLocksHeldBy(b, backendPid(a))).isBetween(1, 3);

            // A new key in an untouched shard is still claimable by B while A is open
            long late = push(b, topic, lateKey, false);
            assertThat(claim(b, topic, node, 50)).containsExactly(late);
            a.commit();
        }
    }

    @Test
    void shortRetentionTopicIsPurgedRowByRowWhileLongerTopicsAreKept() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            PROTOCOL.ensurePartitions(conn, PROTOCOL.dbNow(conn), 5, 2);
            short shortTopic = ensureTopic(conn, "retain-1d", Ordering.FIFO, 1);
            short longTopic = ensureTopic(conn, "retain-30d", Ordering.FIFO, 30);

            long shortOld = insertFinished(conn, shortTopic, "3 days", "3 days");
            long shortNew = insertFinished(conn, shortTopic, "1 hour", "1 hour");
            long longOld = insertFinished(conn, longTopic, "3 days", "3 days");

            int purged = PROTOCOL.purgeShortRetention(conn, 1000);
            assertThat(purged).isGreaterThanOrEqualTo(1);
            assertThat(outcomeAndBodyExist(conn, shortOld)).isFalse();
            assertThat(outcomeAndBodyExist(conn, shortNew)).isTrue();
            assertThat(outcomeAndBodyExist(conn, longOld)).isTrue();
        }
    }

    @Test
    void bodyPartitionIsKeptWhileARetainedOutcomeStillPointsIntoIt() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            PROTOCOL.ensurePartitions(conn, PROTOCOL.dbNow(conn), 60, 2);
            short topic = ensureTopic(conn, "retain-replay", Ordering.FIFO, 7);

            // Created 50 days ago, finished an hour ago: inside the retention window, must stay replayable
            insertFinished(conn, topic, "50 days", "1 hour");
            String neededBody = bodyPartitionDaysAgo(conn, 50);
            // A body partition nobody points at anymore
            String unusedBody = bodyPartitionDaysAgo(conn, 51);

            List<String> expired = PROTOCOL.findExpiredPartitions(conn, 1).stream()
                .map(PostgresProtocol.ExpiredPartition::partitionRel)
                .toList();
            assertThat(expired).contains(unusedBody).doesNotContain(neededBody);
        }
    }

    // -----------------------------------------------------------------------

    private static short ensureTopic(Connection conn, String name, Ordering ordering, int retentionDays) throws SQLException {
        return PROTOCOL.ensureTopic(conn, name, TopicOptions.builder()
            .ordering(ordering)
            .succeededRetentionDays(retentionDays)
            .build());
    }

    private static long registerNode(Connection conn, String name) throws SQLException {
        return PROTOCOL.registerNode(conn, name, Duration.ofSeconds(600));
    }

    private static long push(Connection conn, short topicId, String ident, boolean coalesce) throws SQLException {
        return PROTOCOL.pushBatch(conn, topicId, List.of(new PostgresProtocol.EncodedPush(
            ident, "text", ident.getBytes(StandardCharsets.UTF_8), "{}", "{}",
            coalesce, (short) 0, null, null, null, null, null
        ))).getFirst().taskId();
    }

    private static List<Long> claim(Connection conn, short topic, long node, int limit) throws SQLException {
        return PROTOCOL.claim(conn, topic, node, limit, 0).stream()
            .map(PostgresProtocol.ClaimedRow::taskId)
            .toList();
    }

    private static void fail(Connection conn, long node, long taskId, long retryInMs) throws SQLException {
        PROTOCOL.failBatch(conn, node, new long[] { taskId }, new int[] { 1 }, new short[] { 0 },
            new String[] { "boom" }, new Long[] { retryInMs });
    }

    private static void complete(Connection conn, long node, long taskId, int claims) throws SQLException {
        assertThat(PROTOCOL.completeBatch(conn, node, new long[] { taskId }, new int[] { claims })).isEqualTo(1);
    }

    private static void makeDueAndPromote(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "UPDATE varde.run_queue SET run_at = now() - interval '1 second' WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            ps.executeUpdate();
        }
        PROTOCOL.promoteAndExpire(conn, 500);
    }

    private static String keyOutsideShardsOf(Connection conn, List<String> keys) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
            SELECT 'late-' || g FROM generate_series(1, 10000) g
            WHERE (hashtext('late-' || g) & 63) NOT IN (SELECT hashtext(k) & 63 FROM unnest(?::text[]) k)
            LIMIT 1
            """)) {
            ps.setArray(1, conn.createArrayOf("text", keys.toArray()));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }

    private static int backendPid(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT pg_backend_pid()")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static int shardLocksHeldBy(Connection conn, int pid) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = 1001 AND granted AND pid = ?")) {
            ps.setInt(1, pid);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    /** Inserts a finished task (body + succeeded outcome) created and completed the given intervals ago. */
    private static long insertFinished(Connection conn, short topic, String createdAgo, String completedAgo) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
            WITH t AS (
                SELECT nextval('varde.task_id_seq') AS id,
                       now() - ?::interval AS created_at,
                       now() - ?::interval AS completed_at
            ),
            body AS (
                INSERT INTO varde.task_body (id, created_at, topic_id, identifier, content_type, payload)
                SELECT id, created_at, ?, 'k', 'text', '\\x61'::bytea FROM t
            ),
            outcome AS (
                INSERT INTO varde.task_outcome (task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures)
                SELECT id, created_at, completed_at, ?, 'k', 1, 1, 0 FROM t
            )
            SELECT id FROM t
            """)) {
            ps.setString(1, createdAgo);
            ps.setString(2, completedAgo);
            ps.setShort(3, topic);
            ps.setShort(4, topic);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private static boolean outcomeAndBodyExist(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
            SELECT EXISTS (SELECT 1 FROM varde.task_outcome WHERE task_id = ?)
               AND EXISTS (SELECT 1 FROM varde.task_body WHERE id = ?)
            """)) {
            ps.setLong(1, taskId);
            ps.setLong(2, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    private static String bodyPartitionDaysAgo(Connection conn, int days) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT 'task_body_' || to_char((now() AT TIME ZONE 'UTC')::date - ?, 'YYYYMMDD')")) {
            ps.setInt(1, days);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }
}
