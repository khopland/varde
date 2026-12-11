package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin.Outcome;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Retention per outcome, dead-letter expiry, and the partition horizon. */
class RetentionPerOutcomeTest {

    private static final PostgresProtocol PROTOCOL = PostgresProtocol.create(() -> Duration.ZERO);
    private static final DateTimeFormatter SUFFIX = DateTimeFormatter.ofPattern("yyyyMMdd");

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
    void clean() throws Exception {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("DELETE FROM varde.task_outcome");
            st.execute("DELETE FROM varde.dead_letter");
            st.execute("DELETE FROM varde.task_body");
            st.execute("DELETE FROM varde.topic");
        }
    }

    @Test
    void retentionValueRules() {
        Retention defaults = Retention.defaults();
        assertThat(defaults.succeeded()).isEqualTo(Duration.ofDays(7));
        assertThat(defaults.discarded()).isEqualTo(Duration.ofDays(7));
        assertThat(defaults.deadLetters()).isNull();
        assertThat(TopicOptions.defaults().retention()).isEqualTo(defaults);

        Retention r = Retention.allOutcomes(Duration.ofDays(3))
            .withDiscarded(Duration.ofDays(30))
            .withDeadLetters(Duration.ofDays(90));
        assertThat(r.of(Outcome.SUCCEEDED)).isEqualTo(Duration.ofDays(3));
        assertThat(r.of(Outcome.DISCARDED)).isEqualTo(Duration.ofDays(30));
        assertThat(r.longestOutcome()).isEqualTo(Duration.ofDays(30));
        assertThat(r.withDeadLetters(null).deadLetters()).isNull();

        // The builder shorthand only touches succeeded
        assertThat(TopicOptions.builder().succeededRetentionDays(2).build().retention())
            .isEqualTo(defaults.withSucceeded(Duration.ofDays(2)));

        assertThatThrownBy(() -> defaults.withSucceeded(Duration.ofHours(12)))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at least 1 day");
        assertThatThrownBy(() -> defaults.withFiltered(Duration.ofHours(36)))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("whole days");
        assertThatThrownBy(() -> defaults.withDeadLetters(Duration.ZERO))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void retentionIsStoredPerColumnAndChangesNeedASettingsVersionBump() throws Exception {
        Retention r = Retention.defaults().withSucceeded(Duration.ofDays(2)).withDeadLetters(Duration.ofDays(30));
        try (Connection conn = ds.getConnection()) {
            short id = PROTOCOL.ensureTopic(conn, "ret-stored", TopicOptions.builder().retention(r).build());
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT " + TopicStore.RETENTION_COLUMNS + " FROM varde.topic WHERE id = ?")) {
                ps.setShort(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    assertThat(TopicStore.readRetention(rs, 1)).isEqualTo(r);
                }
            }
            // Same settings version with a different retention: refused, naming the column
            assertThatThrownBy(() -> PROTOCOL.ensureTopic(conn, "ret-stored",
                    TopicOptions.builder().retention(r.withDeadLetters(null)).build()))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("dead_letter_retention_days (local=null, db=30)");
            // A bump upgrades the row
            PROTOCOL.ensureTopic(conn, "ret-stored",
                TopicOptions.builder().retention(r.withDeadLetters(null)).settingsVersion(1).build());
        }
    }

    @Test
    void shorterOutcomeRetentionsArePurgedRowByRowWhileLongerOnesSurvive() throws Exception {
        try (Connection conn = ds.getConnection()) {
            Instant now = PROTOCOL.dbNow(conn);
            PROTOCOL.ensurePartitions(conn, now, 12, 0);
            // succeeded 2 days, filtered 10 days: the 10-day horizon drops partitions, succeeded goes row by row
            short topic = PROTOCOL.ensureTopic(conn, "ret-mixed", TopicOptions.builder()
                .retention(Retention.allOutcomes(Duration.ofDays(2)).withFiltered(Duration.ofDays(10)))
                .build());
            insertOutcome(conn, topic, 1, Outcome.SUCCEEDED, 5);   // past its 2 days: purged
            insertOutcome(conn, topic, 2, Outcome.SUCCEEDED, 1);   // inside: kept
            insertOutcome(conn, topic, 3, Outcome.FILTERED, 5);    // inside its 10 days: kept
            insertOutcome(conn, topic, 4, Outcome.CANCELLED, 5);   // past its 2 days: purged

            int purged = PROTOCOL.purgeShortRetention(conn, 100);

            assertThat(purged).isEqualTo(2);
            assertThat(remainingOutcomeIds(conn)).containsExactlyInAnyOrder(2L, 3L);
            assertThat(remainingBodyIds(conn)).containsExactlyInAnyOrder(2L, 3L);
        }
    }

    @Test
    void partitionHorizonFollowsTheLongestOutcomeRetentionOfAnyTopic() throws Exception {
        try (Connection conn = ds.getConnection()) {
            Instant now = PROTOCOL.dbNow(conn);
            PROTOCOL.ensurePartitions(conn, now, 15, 0);
            PROTOCOL.ensureTopic(conn, "ret-horizon", TopicOptions.builder()
                .retention(Retention.allOutcomes(Duration.ofDays(2)).withDiscarded(Duration.ofDays(8)))
                .build());
            LocalDate today = now.atZone(ZoneOffset.UTC).toLocalDate();
            List<String> expired = PROTOCOL.findExpiredPartitions(conn, 1).stream()
                .map(PostgresProtocol.ExpiredPartition::partitionRel)
                .toList();
            // 8 days of retention + 1 day grace: day -9 is still kept, day -10 goes
            assertThat(expired)
                .contains("task_outcome_" + SUFFIX.format(today.minusDays(10)))
                .doesNotContain("task_outcome_" + SUFFIX.format(today.minusDays(9)),
                    "task_outcome_" + SUFFIX.format(today.minusDays(3)));
        }
    }

    @Test
    void deadLettersExpireOnlyOnTopicsWithADeadLetterRetention() throws Exception {
        try (Connection conn = ds.getConnection()) {
            short expiring = PROTOCOL.ensureTopic(conn, "ret-dl-expiring", TopicOptions.builder()
                .retention(Retention.defaults().withDeadLetters(Duration.ofDays(3)))
                .build());
            short keeping = PROTOCOL.ensureTopic(conn, "ret-dl-keeping",
                TopicOptions.builder().ordering(Ordering.FIFO).build());
            insertDeadLetter(conn, expiring, 10, 5);  // died 5 days ago: expired
            insertDeadLetter(conn, expiring, 11, 1);  // died yesterday: kept
            insertDeadLetter(conn, keeping, 12, 400); // no dead-letter retention: kept forever

            assertThat(PROTOCOL.purgeExpiredDeadLetters(conn, 100)).isEqualTo(1);
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT task_id FROM varde.dead_letter ORDER BY task_id")) {
                List<Long> left = new java.util.ArrayList<>();
                while (rs.next()) {
                    left.add(rs.getLong(1));
                }
                assertThat(left).containsExactly(11L, 12L);
            }
        }
    }

    private static void insertOutcome(Connection conn, short topic, long id, Outcome outcome, int daysAgo)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
                WITH body AS (
                    INSERT INTO varde.task_body (id, created_at, topic_id, identifier, content_type, payload)
                    VALUES (?, now() - make_interval(days => ?) - interval '1 minute', ?, 'k', 'text', '\\x61'::bytea)
                    RETURNING id, created_at
                )
                INSERT INTO varde.task_outcome (task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures)
                SELECT id, created_at, now() - make_interval(days => ?), ?, 'k', ?, 1, 0 FROM body
                """)) {
            ps.setLong(1, id);
            ps.setInt(2, daysAgo);
            ps.setShort(3, topic);
            ps.setInt(4, daysAgo);
            ps.setShort(5, topic);
            ps.setShort(6, outcome.code());
            ps.executeUpdate();
        }
    }

    private static void insertDeadLetter(Connection conn, short topic, long id, int daysAgo) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
                INSERT INTO varde.dead_letter (task_id, topic_id, identifier, claims, failures, created_at, dead_at, content_type)
                VALUES (?, ?, 'k', 1, 1, now() - make_interval(days => ?), now() - make_interval(days => ?), 'text')
                """)) {
            ps.setLong(1, id);
            ps.setShort(2, topic);
            ps.setInt(3, daysAgo);
            ps.setInt(4, daysAgo);
            ps.executeUpdate();
        }
    }

    private static List<Long> remainingOutcomeIds(Connection conn) throws SQLException {
        return ids(conn, "SELECT task_id FROM varde.task_outcome");
    }

    private static List<Long> remainingBodyIds(Connection conn) throws SQLException {
        return ids(conn, "SELECT id FROM varde.task_body");
    }

    private static List<Long> ids(Connection conn, String sql) throws SQLException {
        List<Long> out = new java.util.ArrayList<>();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                out.add(rs.getLong(1));
            }
        }
        return out;
    }
}
