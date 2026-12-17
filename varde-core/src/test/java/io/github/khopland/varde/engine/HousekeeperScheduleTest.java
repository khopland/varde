package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.Housekeeper.NextDue;
import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;
import io.github.khopland.varde.engine.PostgresProtocol.EncodedPush;
import io.github.khopland.varde.engine.PostgresProtocol.HousekeepResult;
import io.github.khopland.varde.extension.InternalTopic;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** When the housekeeper runs, and how much one of its transactions may do. */
class HousekeeperScheduleTest {

    private static final PostgresProtocol PROTOCOL = PostgresProtocol.create(() -> Duration.ZERO);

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

    // -----------------------------------------------------------------------
    // Waking
    // -----------------------------------------------------------------------

    @Test
    void earliestDueKeepsDatabaseTimesAndDelaysApart() {
        Instant soon = Instant.parse("2030-01-01T00:00:00Z");
        NextDue atSoon = NextDue.at(soon);
        NextDue atLate = NextDue.at(soon.plusSeconds(60));
        assertThat(NextDue.earliest(null, null)).isNull();
        assertThat(NextDue.earliest(atSoon, null)).isSameAs(atSoon);
        assertThat(NextDue.earliest(null, atSoon)).isSameAs(atSoon);
        assertThat(NextDue.earliest(atLate, atSoon)).isEqualTo(atSoon);

        NextDue near = NextDue.after(1_000);
        NextDue far = NextDue.after(60_000_000);
        assertThat(NextDue.earliest(far, near)).isEqualTo(near);
        assertThat(NextDue.earliest(atSoon, far)).isEqualTo(new NextDue(soon, far.nanoTime()));
    }

    @Test
    void jitterStaysSmallWhenSomethingIsDueAndSpreadsTheIdlePoll() {
        for (int i = 0; i < 2_000; i++) {
            assertThat(Housekeeper.jitterMillis(50)).isBetween(0L, 2L);
            assertThat(Housekeeper.jitterMillis(1_000)).isBetween(0L, 50L);
            assertThat(Housekeeper.jitterMillis(20_000)).isBetween(0L, 100L);
            assertThat(Housekeeper.jitterMillis(30_000)).isBetween(0L, 3_000L);
        }
    }

    @Test
    void schedulingATaskWakesTheHousekeeperOnlyWhenItIsDueBeforeTheNextPass() throws Exception {
        AtomicInteger handled = new AtomicInteger();
        TopicOptions options = TopicOptions.builder().ordering(Ordering.FIFO).concurrency(1).batchSize(1)
            .pollInterval(Duration.ofMillis(20)).build();
        try (Varde varde = Varde.builder(ds).nodeName("hk-wake").migrateSchema(false).listenNotifications(false)
            .internalTopic(InternalTopic.of("hk-wake", String.class, options, _ -> {
                handled.incrementAndGet();
                return Decision.success();
            }))
            .build()) {
            varde.start();
            VardeEngine engine = (VardeEngine) varde;
            NextDue farAway = NextDue.after(TimeUnit.HOURS.toMicros(1));
            await(() -> engine.housekeeper.isCoveredByPlan(farAway));
            long epoch = engine.housekeepEpoch.get();

            for (int i = 0; i < 20; i++) {
                varde.push(draft("far-" + i).delay(Duration.ofHours(1)).build());
                varde.push(draft("at-" + i).runAt(Instant.now().plus(Duration.ofHours(1))).build());
            }
            assertThat(engine.housekeepEpoch.get()).as("the next pass comes well before these are due").isEqualTo(epoch);

            varde.push(draft("near").delay(Duration.ofMillis(150)).build());
            assertThat(engine.housekeepEpoch.get()).isGreaterThan(epoch);
            await(() -> handled.get() == 1);

            // Planned again: a retry due sooner than that plan is still promoted in time
            await(() -> engine.housekeeper.isCoveredByPlan(farAway));
            varde.push(draft("near-too").runAt(Instant.now().plusMillis(150)).build());
            await(() -> handled.get() == 2);
        }
    }

    private static TaskDraft.Builder<String> draft(String key) {
        return TaskDraft.builderInternal("hk-wake", TypeRef.of(String.class), key).payload("v");
    }

    // -----------------------------------------------------------------------
    // Bounds of one pass
    // -----------------------------------------------------------------------

    /** The loop continues at once while a pass returns full batches, so every row it took must count. */
    @Test
    void crashedAndCancelledTasksOfADeadNodeCountAsReclaimed() throws Exception {
        try (Connection conn = ds.getConnection()) {
            short topic = PROTOCOL.ensureTopic(conn, "hk-reclaim", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long dead = PROTOCOL.registerNode(conn, "hk-reclaim-dead", Duration.ofSeconds(30));
            push(conn, topic, 6);
            List<ClaimedRow> rows = PROTOCOL.claim(conn, topic, dead, 6, 0);
            assertThat(rows).hasSize(6);
            exec(conn, "UPDATE varde.run_queue SET lease_requeues = 10 WHERE task_id IN (%d, %d)"
                .formatted(rows.get(0).taskId(), rows.get(1).taskId()));
            exec(conn, "UPDATE varde.run_queue SET cancel_requested_at = now() WHERE task_id = " + rows.get(2).taskId());
            exec(conn, "UPDATE varde.node SET expires_at = clock_timestamp() - interval '1 second' WHERE id = " + dead);

            HousekeepResult result = PROTOCOL.promoteAndExpire(conn, 500);

            assertThat(result.requeued()).isEqualTo(3);
            assertThat(result.reclaimed()).isEqualTo(6);
            assertThat(PROTOCOL.promoteAndExpire(conn, 500).reclaimed()).isZero();
        }
    }

    @Test
    void onePurgeTransactionDeletesAtMostItsLimitOverAllTopicsAndOutcomes() throws Exception {
        try (Connection conn = ds.getConnection()) {
            TopicOptions options = TopicOptions.builder()
                .retention(Retention.allOutcomes(Duration.ofDays(1)).withDeadLetters(Duration.ofDays(1))).build();
            for (String name : List.of("hk-purge-a", "hk-purge-b")) {
                short topic = PROTOCOL.ensureTopic(conn, name, options);
                exec(conn, """
                    INSERT INTO varde.task_outcome (task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, content_type)
                    SELECT nextval('varde.task_id_seq'), now() - interval '9 days', now() - interval '9 days', %d, 'k', 1 + g %% 2, 1, 0, 'text'
                    FROM generate_series(1, 6) g""".formatted(topic));
                exec(conn, """
                    INSERT INTO varde.dead_letter (task_id, topic_id, identifier, claims, failures, created_at, dead_at, content_type)
                    SELECT nextval('varde.task_id_seq'), %d, 'k', 1, 1, now() - interval '9 days', now() - interval '9 days', 'text'
                    FROM generate_series(1, 3) g""".formatted(topic));
            }

            assertThat(PROTOCOL.purgeExpiredOutcomes(conn, 5)).isEqualTo(5);
            assertThat(PROTOCOL.purgeExpiredOutcomes(conn, 5)).isEqualTo(5);
            assertThat(PROTOCOL.purgeExpiredOutcomes(conn, 5)).isEqualTo(2);
            assertThat(PROTOCOL.purgeExpiredDeadLetters(conn, 4)).isEqualTo(4);
            assertThat(PROTOCOL.purgeExpiredDeadLetters(conn, 4)).isEqualTo(2);
        }
    }

    @Test
    void oneNodePrunesAttemptErrorsAtATime() throws Exception {
        try (Connection conn = ds.getConnection(); Connection other = ds.getConnection()) {
            short topic = PROTOCOL.ensureTopic(conn, "hk-prune", TopicOptions.builder()
                .retention(Retention.allOutcomes(Duration.ofDays(1))).build());
            exec(conn, """
                INSERT INTO varde.task_attempt_error (task_id, attempt, topic_id, failed_at, node_id, kind, error)
                SELECT nextval('varde.task_id_seq'), 1, %d, now() - interval '400 days', 1, 0, 'boom' FROM generate_series(1, 3)
                """.formatted(topic));

            other.setAutoCommit(false);
            exec(other, "SELECT pg_advisory_xact_lock(1003, 5)");
            assertThat(PROTOCOL.pruneAttemptErrors(conn, 100)).as("another node is pruning").isZero();
            other.rollback();
            other.setAutoCommit(true);

            assertThat(PROTOCOL.pruneAttemptErrors(conn, 2)).isEqualTo(2);
            assertThat(PROTOCOL.pruneAttemptErrors(conn, 2)).isEqualTo(1);
        }
    }

    // -----------------------------------------------------------------------
    // Schema: heartbeats
    // -----------------------------------------------------------------------

    @Test
    void heartbeatsAreHotUpdates() throws Exception {
        try (Connection conn = ds.getConnection()) {
            long node = PROTOCOL.registerNode(conn, "hk-hot", Duration.ofSeconds(60));
            conn.setAutoCommit(false);
            String updates = "SELECT n_tup_upd FROM pg_stat_xact_user_tables WHERE schemaname = 'varde' AND relname = 'node'";
            String hotUpdates = updates.replace("n_tup_upd", "n_tup_hot_upd");
            long updatesBefore = query(conn, updates);
            long hotBefore = query(conn, hotUpdates);
            for (int i = 0; i < 10; i++) {
                assertThat(PROTOCOL.nodeTick(conn, node, Duration.ofSeconds(60)).alive()).isTrue();
            }
            assertThat(query(conn, updates) - updatesBefore).isEqualTo(10);
            assertThat(query(conn, hotUpdates) - hotBefore).as("no index entry per heartbeat").isEqualTo(10);
            conn.rollback();
            conn.setAutoCommit(true);
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static void push(Connection conn, short topic, int count) throws SQLException {
        List<EncodedPush> items = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            items.add(new EncodedPush("k" + i, "text", "v".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                Insertion.APPEND, (short) 0, null, null, null, null, null, null, null));
        }
        PROTOCOL.pushBatch(conn, topic, items);
    }

    private static void exec(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private static long query(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1);
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("condition was not met in time").isLessThan(deadline);
            Thread.sleep(5);
        }
    }
}
