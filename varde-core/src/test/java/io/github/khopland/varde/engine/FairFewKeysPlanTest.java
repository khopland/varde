package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicOptions;

import tools.jackson.databind.JsonNode;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * FAIR claims read {@code run_queue} through its indexes also when a topic has only a few fairness keys.
 *
 * <p>With few distinct keys the planner expects each to match a large share of the queue, so it once hashed a
 * sequential scan of {@code run_queue} to join the handful of rows a claim picks. {@link HotStatementPlanTest} seeds
 * 10k keys, where the estimates are small and that plan never looks cheap.
 */
class FairFewKeysPlanTest {

    private static final int READY = 100_000;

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

    @ParameterizedTest(name = "{0} fairness keys")
    @ValueSource(ints = {1, 2, 5, 10})
    void claimsNeverSeqScanTheQueue(int keys) throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = DriverManager.getConnection(
                "jdbc:postgresql://localhost:" + pg.getPort() + "/postgres?preferQueryMode=simple", "postgres", "");
             Statement st = conn.createStatement()) {
            int topic = protocol.ensureTopic(
                conn, "few-keys", TopicOptions.builder().ordering(Ordering.FAIR).build());
            st.execute("TRUNCATE varde.run_queue");
            st.execute("""
                INSERT INTO varde.run_queue
                    (task_id, created_at, topic_id, lane_shard, fairness_key, identifier, state, run_at, content_type, payload)
                SELECT g, now(), %1$d, (hashtext('t-' || (g %% %2$d)) & 63)::smallint, 't-' || (g %% %2$d), 'i-' || g, 0,
                       now(), 'bin', '\\x00'::bytea
                FROM generate_series(1, %3$d) g
                """.formatted(topic, keys, READY));
            st.execute("VACUUM ANALYZE varde.run_queue");

            for (String sql : List.of(
                    TaskClaimer.SQL_CLAIM_FAIR_OWNED_LEAN, TaskCompleter.SQL_COMPLETE_AND_CLAIM_FAIR_OWNED_LEAN)) {
                JsonNode plan = HotStatementPlanTest.explainGeneric(conn, sql, true);
                List<String> seqScans = new ArrayList<>();
                List<String> bitmapScans = new ArrayList<>();
                TreeSet<String> indexes = new TreeSet<>();
                HotStatementPlanTest.walk(plan, seqScans, bitmapScans, indexes, false);

                assertThat(seqScans).as("sequential scans; plan:%n%s", plan.toPrettyString()).doesNotContain("run_queue");
                assertThat(bitmapScans).as("bitmap scans; plan:%n%s", plan.toPrettyString()).doesNotContain("run_queue");
                assertThat(indexes).contains("run_queue_fair_ready_idx", "run_queue_fair_active_idx");
            }
        }
    }
}
