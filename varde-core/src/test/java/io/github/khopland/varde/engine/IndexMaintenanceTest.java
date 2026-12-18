package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Scheduled {@code REINDEX INDEX CONCURRENTLY}: bloat estimate, rebuild, leftover cleanup and the row lease. */
class IndexMaintenanceTest {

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
        cfg.setMaximumPoolSize(6);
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
    void clean() throws Exception {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("TRUNCATE varde.run_queue, varde.maintenance_lock");
            st.execute("DROP INDEX IF EXISTS varde.run_queue_pkey_ccnew");
        }
    }

    @Test
    void bloatEstimate() {
        // Never vacuumed or analyzed: unknown, never rebuilt on a guess
        assertThat(IndexMaintenance.estimateBloat(100L << 20, -1, 16)).isZero();
        // 1M entries of a 16-byte key fill ~3.9k pages (~30 MiB): a 32 MiB index is healthy
        assertThat(IndexMaintenance.estimateBloat(32L << 20, 1_000_000, 16)).isLessThan(0.1);
        // The same entries in a 360 MiB index: ~90% dead space
        assertThat(IndexMaintenance.estimateBloat(360L << 20, 1_000_000, 16)).isGreaterThan(0.85);
        // Empty index that once held rows: all dead space
        assertThat(IndexMaintenance.estimateBloat(10L << 20, 0, 16)).isGreaterThan(0.99);
    }

    @Test
    void rebuildsBloatedIndexesAndShrinksThem() throws Exception {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("""
                INSERT INTO varde.run_queue (task_id, created_at, topic_id, identifier, state, run_at)
                SELECT g, now(), 1, 'k-' || g, 0, now()
                FROM generate_series(1, 200000) g
                """);
            st.execute("DELETE FROM varde.run_queue WHERE task_id % 50 <> 0");
            st.execute("VACUUM ANALYZE varde.run_queue");
        }
        Map<String, IndexMaintenance.IndexStat> before = statsByName();
        IndexMaintenance.IndexStat fifoBefore = before.get("run_queue_fifo_ready_idx");
        assertThat(fifoBefore.estimatedBloat()).isGreaterThan(0.5);

        IndexMaintenance.Report report;
        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(true);
            report = IndexMaintenance.run(conn, 0.3, 0);
        }

        assertThat(report.failed()).isEmpty();
        assertThat(report.rebuilt()).contains("run_queue_fifo_ready_idx", "run_queue_pkey");
        Map<String, IndexMaintenance.IndexStat> after = statsByName();
        assertThat(after.get("run_queue_fifo_ready_idx").sizeBytes()).isLessThan(fifoBefore.sizeBytes() / 4);
        assertThat(after.values()).allMatch(IndexMaintenance.IndexStat::valid);
        assertThat(after.keySet()).noneMatch(n -> n.contains("_ccnew") || n.contains("_ccold"));
    }

    @Test
    void scheduledPassRebuildsOnlyTheLargestBloatedIndexPerPass() throws Exception {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("""
                INSERT INTO varde.run_queue (task_id, created_at, topic_id, identifier, state, run_at)
                SELECT g, now(), 1, 'k-' || g, 0, now()
                FROM generate_series(1, 200000) g
                """);
            st.execute("DELETE FROM varde.run_queue WHERE task_id % 50 <> 0");
            st.execute("VACUUM ANALYZE varde.run_queue");
        }
        Map<String, IndexMaintenance.IndexStat> before = statsByName();
        String expectedLargest = before.values().stream()
            .filter(s -> !s.isLeftover() && s.estimatedBloat() >= 0.3)
            .max(java.util.Comparator.comparingLong(IndexMaintenance.IndexStat::sizeBytes)
                .thenComparing(IndexMaintenance.IndexStat::name, java.util.Comparator.reverseOrder()))
            .orElseThrow()
            .name();

        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(true);
            IndexMaintenance.Report report = IndexMaintenance.run(conn, 0.3, 0, 1);
            assertThat(report.failed()).isEmpty();
            assertThat(report.rebuilt()).containsExactly(expectedLargest);
        }
    }

    @Test
    void healthyIndexesAreLeftAlone() throws Exception {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("""
                INSERT INTO varde.run_queue (task_id, created_at, topic_id, identifier, state, run_at)
                SELECT g, now(), 1, 'k-' || g, 0, now()
                FROM generate_series(1, 20000) g
                """);
            st.execute("VACUUM ANALYZE varde.run_queue");
        }
        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(true);
            IndexMaintenance.Report report = IndexMaintenance.run(conn, 0.5, 0);
            assertThat(report.rebuilt()).doesNotContain("run_queue_pkey", "run_queue_fifo_ready_idx");
        }
    }

    @Test
    void dropsInvalidLeftoverOfAnInterruptedRebuild() throws Exception {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            // What a cancelled REINDEX CONCURRENTLY leaves behind
            st.execute("CREATE INDEX run_queue_pkey_ccnew ON varde.run_queue (task_id)");
            st.execute("UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'varde.run_queue_pkey_ccnew'::regclass");
        }
        assertThat(statsByName().get("run_queue_pkey_ccnew").valid()).isFalse();

        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(true);
            IndexMaintenance.Report report = IndexMaintenance.run(conn, 0.99, Long.MAX_VALUE);
            assertThat(report.droppedLeftovers()).containsExactly("run_queue_pkey_ccnew");
            assertThat(report.rebuilt()).isEmpty();
        }
        assertThat(statsByName()).doesNotContainKey("run_queue_pkey_ccnew");
    }

    @Test
    void leaseAllowsOneHolderHonoursIntervalAndTakesOverStaleHolders() throws Exception {
        Duration stale = Duration.ofHours(6);
        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(true);
            assertThat(IndexMaintenance.tryAcquire(conn, "reindex", 1, Duration.ofDays(1), stale)).isTrue();
            // Held by node 1: nobody else gets it
            assertThat(IndexMaintenance.tryAcquire(conn, "reindex", 2, Duration.ZERO, stale)).isFalse();

            IndexMaintenance.release(conn, "reindex", 1);
            // Finished just now: not due again for a day, but a forced run (interval 0) may go
            assertThat(IndexMaintenance.tryAcquire(conn, "reindex", 2, Duration.ofDays(1), stale)).isFalse();
            assertThat(IndexMaintenance.tryAcquire(conn, "reindex", 2, Duration.ZERO, stale)).isTrue();

            // Holder died mid-run: taken over once the lease is stale
            try (Statement st = conn.createStatement()) {
                st.execute("UPDATE varde.maintenance_lock SET started_at = now() - interval '7 hours' WHERE name = 'reindex'");
            }
            assertThat(IndexMaintenance.tryAcquire(conn, "reindex", 3, Duration.ofDays(1), stale)).isTrue();

            // Release by a node that no longer holds it changes nothing
            IndexMaintenance.release(conn, "reindex", 2);
            assertThat(IndexMaintenance.tryAcquire(conn, "reindex", 4, Duration.ZERO, stale)).isFalse();
        }
    }

    @Test
    void engineExposesIndexStatsAndRunsOnDemand() {
        try (Varde varde = Varde.builder(ds)
            .nodeName("reindex-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .reindexInterval(Duration.ofDays(1))
            .reindexBloatThreshold(0.3)
            .internalTopic(io.github.khopland.varde.extension.InternalTopic.of(
                "reindex-topic", String.class, TopicOptions.defaults(), t -> io.github.khopland.varde.Decision.success()))
            .build()) {
            varde.start();
            List<VardeAdmin.IndexStats> stats = varde.admin().indexStats();
            assertThat(stats).extracting(VardeAdmin.IndexStats::name)
                .contains("run_queue_pkey", "run_queue_fifo_ready_idx", "run_queue_shard_ready_idx");
            assertThat(stats).allMatch(VardeAdmin.IndexStats::valid);

            // Small, healthy indexes are below the 64 MiB floor: nothing to rebuild, and the lease is released
            assertThat(((VardeEngine) varde).reindexOnce()).isEmpty();
            assertThat(leaseFinished("reindex")).isTrue();
        }
    }

    private static boolean leaseFinished(String name) {
        try (Connection conn = ds.getConnection();
             var ps = conn.prepareStatement("SELECT finished_at IS NOT NULL FROM varde.maintenance_lock WHERE name = ?")) {
            ps.setString(1, name);
            try (var rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static Map<String, IndexMaintenance.IndexStat> statsByName() throws Exception {
        try (Connection conn = ds.getConnection()) {
            return IndexMaintenance.indexStats(conn).stream()
                .collect(Collectors.toMap(IndexMaintenance.IndexStat::name, s -> s));
        }
    }
}
