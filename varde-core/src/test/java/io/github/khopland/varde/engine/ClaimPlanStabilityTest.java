package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * FIFO claims stay an ordered scan of the ready index however stale the statistics are.
 *
 * <p>An {@code ANALYZE} that saw a few ready rows spread over the heap makes the planner pick, for a claim whose
 * {@code LIMIT} is above that count, a plan that reads every ready row and sorts them (or a bitmap scan, which also
 * re-reads every dead entry since the last vacuum). That is fine for the few rows {@code ANALYZE} saw, and wrong once
 * a backlog has built up: every claim then reads all of it. Under load that grew to 100M index entries read per
 * 5 s and stalled claims for a minute. Pinned by {@link HotPlan}, the claim keeps its generic plan, an ordered index
 * scan that stops after {@code LIMIT} rows.
 */
class ClaimPlanStabilityTest {

    private static final int ROWS = 20_000;
    private static final int READY_EVERY = 2_500;
    private static final int BACKLOG = 2_000;
    private static final int CLAIMS = 25;
    private static final int LIMIT = 32;

    private static EmbeddedPostgres pg;

    @BeforeAll
    static void start() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("autovacuum", "off")
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
        SchemaMigrator.migrate(pg.getPostgresDatabase());
    }

    @AfterAll
    static void stop() throws Exception {
        if (pg != null) {
            pg.close();
        }
    }

    @Test
    void claimsReadOnlyWhatTheyClaimAfterABacklogOutgrowsTheStatistics() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = DriverManager.getConnection(
                "jdbc:postgresql://localhost:" + pg.getPort() + "/postgres", "postgres", "");
             Statement st = conn.createStatement()) {
            conn.setAutoCommit(true);
            short topic = protocol.ensureTopic(conn, "stale-stats", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long node = protocol.registerNode(conn, "stale-stats-node", Duration.ofMinutes(5));

            // A busy queue at ANALYZE time: mostly active rows, with a ready row on every few heap pages.
            st.execute("""
                INSERT INTO varde.run_queue (task_id, created_at, topic_id, identifier, state, node_id, claims, run_at)
                SELECT g, date_trunc('day', now()), %1$d, 'a-' || g, 1, %2$d, 1, now()
                FROM generate_series(1, %3$d) g WHERE g %% %4$d <> 0
                """.formatted(topic, node, ROWS, READY_EVERY));
            insertReady(st, topic, "SELECT g FROM generate_series(1, %d) g WHERE g %% %d = 0".formatted(ROWS, READY_EVERY));
            st.execute("VACUUM ANALYZE varde.run_queue");

            // Then a backlog builds up, filling the free space in the same heap pages.
            insertReady(st, topic, "SELECT g FROM generate_series(%d, %d) g".formatted(ROWS + 1, ROWS + BACKLOG));

            long before = queueIndexEntriesRead(st);
            int claimed = 0;
            for (int i = 0; i < CLAIMS; i++) {
                List<ClaimedRow> rows = protocol.claim(conn, topic, node, LIMIT, 0);
                claimed += rows.size();
            }
            long read = queueIndexEntriesRead(st) - before;

            assertThat(claimed).isEqualTo(CLAIMS * LIMIT);
            assertThat(read)
                .as("run_queue index entries read by %d claims of %d over a backlog of %d", CLAIMS, LIMIT, BACKLOG)
                .isLessThan(4L * CLAIMS * LIMIT);
        }
    }

    /** Inserts a ready task, with its body, for every id {@code ids} selects (as column {@code g}). */
    private static void insertReady(Statement st, short topic, String ids) throws SQLException {
        st.execute("""
            INSERT INTO varde.task_body (id, created_at, topic_id, identifier, content_type, payload)
            SELECT g, date_trunc('day', now()), %1$d, 'k-' || g, 'bin', '\\x00'::bytea FROM (%2$s) ids
            """.formatted(topic, ids));
        st.execute("""
            INSERT INTO varde.run_queue (task_id, created_at, topic_id, identifier, state, run_at)
            SELECT g, date_trunc('day', now()), %1$d, 'k-' || g, 0, now() FROM (%2$s) ids
            """.formatted(topic, ids));
    }

    /** {@code idx_tup_read} summed over the {@code run_queue} indexes, with this backend's counters flushed first. */
    private static long queueIndexEntriesRead(Statement st) throws SQLException {
        st.execute("SELECT pg_stat_force_next_flush()");
        st.execute("SELECT pg_stat_clear_snapshot()");
        try (ResultSet rs = st.executeQuery(
                "SELECT sum(idx_tup_read) FROM pg_stat_user_indexes WHERE schemaname = 'varde' AND relname = 'run_queue'")) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
