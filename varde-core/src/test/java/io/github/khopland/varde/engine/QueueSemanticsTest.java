package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;
import io.github.khopland.varde.engine.PostgresProtocol.EncodedPush;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Focused integration tests for {@link Insertion#REPLACE}.
 */
class QueueSemanticsTest {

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
        cfg.setMaximumPoolSize(12);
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
    void replaceSupersedesReadyAndScheduledRowsAndLeavesClaimedUntouched() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            long nodeId = protocol.registerNode(conn, "replace-node", Duration.ofMinutes(5));
            short topic = protocol.ensureTopic(conn, "replace-basic", TopicOptions.builder().ordering(Ordering.FIFO).build());

            // Seed two waiting rows for id-1 (one READY, one SCHEDULED) and one READY for id-2
            long r1 = protocol.pushBatch(conn, topic, List.of(encoded("id-1", "v1-ready", Insertion.APPEND, null))).getFirst().taskId();
            long r2 = protocol.pushBatch(conn, topic, List.of(encoded("id-1", "v2-sched", Insertion.APPEND, 60_000_000L))).getFirst().taskId();
            long other = protocol.pushBatch(conn, topic, List.of(encoded("id-2", "other", Insertion.APPEND, null))).getFirst().taskId();

            // Fresh topic with an in-flight claimed row for id-3
            short topic2 = protocol.ensureTopic(conn, "replace-claimed", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long cId = protocol.pushBatch(conn, topic2, List.of(encoded("id-3", "inflight", Insertion.APPEND, null))).getFirst().taskId();
            List<ClaimedRow> claimedRows = protocol.claim(conn, topic2, nodeId, 1, 0);
            assertThat(claimedRows).extracting(ClaimedRow::taskId).containsExactly(cId);

            // Push REPLACE for id-1 on topic (supersedes r1 + r2, leaves other) and for id-3 on topic2 (leaves claimed cId)
            PushResult replaced1 = protocol.pushBatch(conn, topic, List.of(encoded("id-1", "v3-final", Insertion.REPLACE, null))).getFirst();
            PushResult replaced3 = protocol.pushBatch(conn, topic2, List.of(encoded("id-3", "next-run", Insertion.REPLACE, null))).getFirst();

            assertThat(replaced1.status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(replaced1.taskId()).isNotIn(r1, r2);
            assertThat(replaced3.status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(replaced3.taskId()).isNotEqualTo(cId);

            // r1 and r2 should be CANCELLED (outcome = 2) in task_outcome and gone from run_queue
            assertThat(outcomeOf(conn, r1)).isEqualTo((short) 2);
            assertThat(outcomeOf(conn, r2)).isEqualTo((short) 2);
            assertThat(queueCount(conn, topic, "id-1")).isEqualTo(1);
            assertThat(queueCount(conn, topic, "id-2")).isEqualTo(1);
            assertThat(payloadOf(conn, replaced1.taskId())).isEqualTo("v3-final");
            assertThat(payloadOf(conn, other)).isEqualTo("other");

            // cId is still CLAIMED (state = 1), and replaced3 is READY (state = 0)
            assertThat(queueCount(conn, topic2, "id-3")).isEqualTo(2);
            assertThat(outcomeOf(conn, cId)).isNull();
        }
    }

    @Test
    void replaceBatchPreCollapsesInBatchDuplicates() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            short topic = protocol.ensureTopic(conn, "replace-in-batch", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long oldId = protocol.pushBatch(conn, topic, List.of(encoded("k1", "old", Insertion.APPEND, null))).getFirst().taskId();

            List<PushResult> results = protocol.pushBatch(conn, topic, List.of(
                encoded("k1", "first", Insertion.REPLACE, null),
                encoded("k2", "only", Insertion.REPLACE, null),
                encoded("k1", "winner", Insertion.REPLACE, null)
            ));

            assertThat(results).hasSize(3);
            assertThat(results.get(0).taskId()).isEqualTo(results.get(2).taskId());
            assertThat(results.get(0).status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(results.get(1).status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(results.get(2).status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(outcomeOf(conn, oldId)).isEqualTo((short) 2);
            assertThat(queueCount(conn, topic, "k1")).isEqualTo(1);
            assertThat(payloadOf(conn, results.get(0).taskId())).isEqualTo("winner");
            assertThat(payloadOf(conn, results.get(1).taskId())).isEqualTo("only");
        }
    }

    private static EncodedPush encoded(String identifier, String payload, Insertion insertion, Long delayMicros) {
        return encoded(identifier, payload, insertion, delayMicros, (short) 0);
    }

    private static EncodedPush encoded(
        String identifier, String payload, Insertion insertion, Long delayMicros, short priority
    ) {
        return new EncodedPush(
            identifier, "text/plain", payload.getBytes(StandardCharsets.UTF_8), "{}", "{}",
            insertion, priority, null, null, null, null, null, delayMicros, null
        );
    }

    private static Short outcomeOf(Connection conn, long taskId) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement("SELECT outcome FROM varde.task_outcome WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getShort(1) : null;
            }
        }
    }

    private static int queueCount(Connection conn, short topicId, String identifier) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT count(*) FROM varde.run_queue WHERE topic_id = ? AND identifier = ?")) {
            ps.setShort(1, topicId);
            ps.setString(2, identifier);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private static String payloadOf(Connection conn, long taskId) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement("SELECT payload FROM varde.run_queue WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return new String(rs.getBytes(1), StandardCharsets.UTF_8);
            }
        }
    }
}
