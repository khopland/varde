package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TreeSet;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicOptions;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Plan regression tests for the hot statements, run against the exact SQL the engine sends (the same
 * {@code sql/*.sql} resources, not a copy), on a seeded queue with realistic proportions.
 *
 * <p>Each statement is planned with {@code EXPLAIN (GENERIC_PLAN, FORMAT JSON)} on Postgres 16+ (or
 * {@code PREPARE} + {@code plan_cache_mode = force_generic_plan} + {@code EXPLAIN EXECUTE} on Postgres 15), the plan
 * a pooled prepared statement settles on after its fifth execution. The test fails if any plan sequentially scans a
 * populated table ({@code run_queue}, {@code task_attempt_error}, {@code task_outcome}), or stops using the index
 * the statement was written for. Statements the engine pins with {@link HotPlan} are planned with its settings and
 * also fail on a bitmap scan of {@code run_queue}.
 *
 * <p>The seed is 1M ready FIFO rows (half with dedup keys), 250k ready SINGULAR rows over 10k keys, 10k active and
 * 20k waiting-retry rows, 1M ready FAIR rows of which 900k share one hot key, plus 100k outcomes and 100k dedup
 * windows. {@code -Dvarde.planSeedReady=N} resizes it.
 */
class HotStatementPlanTest {

    private static final int READY = Integer.getInteger("varde.planSeedReady", 1_000_000);
    private static final int SINGULAR_READY = READY / 4;
    private static final int ACTIVE = 10_000;
    private static final int WAITING = 20_000;
    private static final int SUSPENDED = 5_000;
    private static final int DEAD_LETTERS = 5_000;
    private static final int DEDUP_KEYS = READY / 2;
    private static final int CANCEL_REQUESTED = 1_000;
    private static final int OUTCOMES = 100_000;
    private static final int DEDUP_WINDOWS = 100_000;
    /** Batches, nearly all finished; the first {@link #RUNNING_BATCHES} still running, with members in the queue. */
    private static final int BATCHES = 100_000;
    private static final int RUNNING_BATCHES = 1_000;
    private static final int BATCH_MEMBERS = 20_000;
    /** Ready FAIR rows: nine in ten under {@link #HOT_KEY}, the rest over 10k other keys. */
    private static final int FAIR_READY = READY;
    private static final int FAIR_ACTIVE = 2_000;
    private static final String HOT_KEY = "hot";

    /** Tables holding at least 1000 rows after the seed. A seq scan on an empty partition costs nothing. */
    private static final TreeSet<String> POPULATED = new TreeSet<>();

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;
    private static int fairTopic;
    private static long planNode;

    /**
     * @param scansUnlessReplaceable the statement scans {@code run_queue} on a topic that isn't replaceable, by
     *     design: that branch sits under a one-time filter on the topic's flag and is skipped here
     */
    record Hot(String name, String sql, List<String> expectedIndexes, boolean pinned, boolean scansUnlessReplaceable) {
        @Override
        public String toString() {
            return name;
        }
    }

    static List<Hot> hotStatements() {
        return List.of(
            pinned("claim FIFO", TaskClaimer.SQL_CLAIM_FIFO_WITH_CONTEXT, "run_queue_fifo_ready_idx"),
            pinned("claim FIFO body", TaskClaimer.SQL_CLAIM_FIFO_BODY, "run_queue_fifo_ready_idx"),
            pinned("lock SINGULAR shards", TaskClaimer.SQL_LOCK_SHARDS_WITH_CONTEXT, "run_queue_shard_ready_idx"),
            pinned("lock SINGULAR shard range", TaskClaimer.SQL_LOCK_SHARDS_RANGE, "run_queue_shard_ready_idx"),
            pinned("acquire SINGULAR shards", TaskClaimer.SQL_ACQUIRE_SINGULAR_SHARDS,
                "run_queue_shard_ready_idx", "dead_letter_topic_ident_idx", "run_queue_suspended_ident_idx"),
            pinned("claim SINGULAR owned lean", TaskClaimer.SQL_CLAIM_SINGULAR_OWNED_LEAN,
                "run_queue_shard_ready_idx", "run_queue_active_ident_idx", "run_queue_lane_wait_idx"),
            pinned("claim SINGULAR owned lean (ON_DEAD_LETTER)",
                TaskClaimer.SQL_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER,
                "run_queue_shard_ready_idx", "run_queue_active_ident_idx", "run_queue_lane_wait_idx",
                "dead_letter_topic_ident_idx"),
            pinned("claim SINGULAR owned lean (ON_DEAD_LETTER_AND_SUSPENDED)",
                TaskClaimer.SQL_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER_AND_SUSPENDED,
                "run_queue_shard_ready_idx", "run_queue_active_ident_idx", "run_queue_lane_wait_idx",
                "dead_letter_topic_ident_idx", "run_queue_suspended_ident_idx"),
            pinned("claim SINGULAR", TaskClaimer.SQL_CLAIM_SINGULAR_BATCH,
                "run_queue_shard_ready_idx", "run_queue_active_ident_idx", "run_queue_lane_wait_idx"),
            pinned("claim SINGULAR (ON_DEAD_LETTER)",
                TaskClaimer.SQL_CLAIM_SINGULAR_BATCH_ON_DEAD_LETTER,
                "run_queue_shard_ready_idx", "run_queue_active_ident_idx", "run_queue_lane_wait_idx",
                "dead_letter_topic_ident_idx"),
            pinned("claim SINGULAR (ON_DEAD_LETTER_AND_SUSPENDED)",
                TaskClaimer.SQL_CLAIM_SINGULAR_BATCH_ON_DEAD_LETTER_AND_SUSPENDED,
                "run_queue_shard_ready_idx", "run_queue_active_ident_idx", "run_queue_lane_wait_idx",
                "dead_letter_topic_ident_idx", "run_queue_suspended_ident_idx"),
            pinned("acquire FAIR shards", TaskClaimer.SQL_ACQUIRE_FAIR_SHARDS,
                "run_queue_fair_ready_idx", "run_queue_fair_active_idx"),
            pinned("claim FAIR owned lean", TaskClaimer.SQL_CLAIM_FAIR_OWNED_LEAN,
                "run_queue_fair_ready_idx", "run_queue_fair_active_idx"),
            pinned("complete and claim FAIR owned lean", TaskCompleter.SQL_COMPLETE_AND_CLAIM_FAIR_OWNED_LEAN,
                "run_queue_fair_ready_idx", "run_queue_fair_active_idx"),
            pinned("complete and claim FIFO", TaskCompleter.SQL_COMPLETE_AND_CLAIM_FIFO, "run_queue_fifo_ready_idx"),
            pinned("complete and claim FIFO lean", TaskCompleter.SQL_COMPLETE_AND_CLAIM_FIFO_LEAN, "run_queue_fifo_ready_idx"),
            pinned("complete and claim SINGULAR owned lean", TaskCompleter.SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN,
                "run_queue_shard_ready_idx", "run_queue_active_ident_idx", "run_queue_lane_wait_idx"),
            pinned("complete and claim SINGULAR owned lean (ON_DEAD_LETTER)",
                TaskCompleter.SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER,
                "run_queue_shard_ready_idx", "run_queue_active_ident_idx", "run_queue_lane_wait_idx",
                "dead_letter_topic_ident_idx"),
            pinned("complete and claim SINGULAR owned lean (ON_DEAD_LETTER_AND_SUSPENDED)",
                TaskCompleter.SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER_AND_SUSPENDED,
                "run_queue_shard_ready_idx", "run_queue_active_ident_idx", "run_queue_lane_wait_idx",
                "dead_letter_topic_ident_idx", "run_queue_suspended_ident_idx"),
            pinned("complete and lock SINGULAR shards", TaskCompleter.SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR,
                "run_queue_shard_ready_idx"),
            pinned("complete and lock SINGULAR shards lean", TaskCompleter.SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR_LEAN,
                "run_queue_shard_ready_idx"),
            pinned("complete: finish active", TaskCompleter.SQL_FINISH_ACTIVE),
            pinned("complete: finish active lean", TaskCompleter.SQL_FINISH_ACTIVE_LEAN),
            pinned("complete: finish active with detail", TaskCompleter.SQL_FINISH_ACTIVE_DETAIL),
            pinned("complete: filter", TaskCompleter.SQL_FILTER),
            pinned("fail: lock and load policy", TaskFailer.SQL_FAIL_LOCK_AND_LOAD_POLICY),
            plain("fail: apply retries", TaskFailer.SQL_FAIL_APPLY_RETRIES),
            plain("fail: apply dead letters", TaskFailer.SQL_FAIL_APPLY_DEAD_LETTERS),
            plain("fail: apply mixed", TaskFailer.SQL_FAIL_APPLY_MIXED),
            pinned("heartbeat tick", NodeLeaseStore.SQL_TICK, "run_queue_active_node_idx"),
            pinned("housekeep: promote and expire", HousekeepingStore.SQL_HOUSEKEEP, "run_queue_sched_idx", "run_queue_ttl_idx",
                "run_queue_fifo_ready_idx", "run_queue_shard_ready_idx", "run_queue_fair_ready_idx"),
            plain("push: single append", TaskPusher.SQL_PUSH_SINGLE_APPEND),
            plain("push: lean batch append", TaskPusher.SQL_PUSH_LEAN_BATCH),
            plain("push: batch append", TaskPusher.SQL_PUSH_SIMPLE_BATCH),
            plain("push: dedup batch", TaskPusher.SQL_PUSH_DEDUP_BATCH),
            plain("push: dedup window batch", TaskPusher.SQL_PUSH_DEDUP_WINDOW_BATCH,
                "run_queue_dedup_uq", "dedup_window_pkey"),
            plain("push: coalesce batch", TaskPusher.SQL_PUSH_COALESCE_BATCH),
            byKey("push: replace batch", TaskPusher.SQL_PUSH_REPLACE_BATCH, "dead_letter_topic_ident_idx"),
            byKey("push: supersede batch", TaskPusher.SQL_PUSH_SUPERSEDE_BATCH),
            byKey("cancel pending", Sql.load("admin/cancel_pending")),
            plain("prune dedup windows", Sql.load("housekeeping/prune_dedup_windows"), "dedup_window_expires_idx"),
            plain("push: into a batch", TaskPusher.SQL_PUSH_BATCH_APPEND, "task_batch_pkey"),
            plain("batch: apply deltas", BatchStore.SQL_APPLY_DELTAS, "task_batch_pkey"),
            plain("batch: complete ready", BatchStore.SQL_COMPLETE_READY, "task_batch_running_idx"),
            plain("batch: find ready", BatchStore.SQL_FIND_READY, "task_batch_running_idx"),
            plain("batch: prune finished", BatchStore.SQL_PRUNE_FINISHED, "task_batch_finished_idx"),
            plain("batch: cancel members",
                Sql.load("admin/cancel_tasks").formatted(BatchStore.SQL_CANCEL_MEMBERS_TARGET), "run_queue_batch_idx"),
            plain("purge outcomes", Sql.load("housekeeping/purge_short_retention_delete_outcomes"),
                "task_outcome_topic_outcome_idx")
        );
    }

    /** A statement the engine runs through {@link HotPlan}, so it is planned with {@link HotPlan#SETTINGS}. */
    private static Hot pinned(String name, String sql, String... expectedIndexes) {
        return new Hot(name, sql, List.of(expectedIndexes), true, false);
    }

    private static Hot plain(String name, String sql, String... expectedIndexes) {
        return new Hot(name, sql, List.of(expectedIndexes), false, false);
    }

    /** Finds a key's waiting tasks: through the index on a replaceable topic, by a scan on any other. */
    private static Hot byKey(String name, String sql, String... extraIndexes) {
        List<String> indexes = new ArrayList<>(1 + extraIndexes.length);
        indexes.add("run_queue_waiting_ident_idx");
        indexes.addAll(List.of(extraIndexes));
        return new Hot(name, sql, List.copyOf(indexes), false, true);
    }

    @BeforeAll
    static void seed() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .setServerConfig("full_page_writes", "off")
            .setServerConfig("max_wal_size", "4GB")
            .start();
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl("jdbc:postgresql://localhost:" + pg.getPort() + "/postgres?preferQueryMode=simple");
        cfg.setUsername("postgres");
        cfg.setPassword("");
        cfg.setMaximumPoolSize(2);
        ds = new HikariDataSource(cfg);
        SchemaMigrator.migrate(ds);

        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            int fifo = protocol.ensureTopic(conn, "plan-fifo", TopicOptions.builder().ordering(Ordering.FIFO).build());
            int singular = protocol.ensureTopic(
                conn, "plan-singular", TopicOptions.builder().ordering(Ordering.SINGULAR).build()
            );
            int fair = protocol.ensureTopic(
                conn, "plan-fair", TopicOptions.builder().ordering(Ordering.FAIR).maxConcurrencyPerKey(4).build()
            );
            long node = protocol.registerNode(conn, "plan-node", Duration.ofMinutes(5));
            fairTopic = fair;
            planNode = node;

            // Queue rows: FIFO ready (half with dedup keys), SINGULAR ready spread over
            // 64 shards and 10k keys, plus active, waiting-retry, suspended, dead-letter, and cancel-requested rows.
            int total = READY + SINGULAR_READY + ACTIVE + WAITING + SUSPENDED;
            conn.setAutoCommit(false);
            st.execute("""
                INSERT INTO varde.run_queue
                    (task_id, created_at, topic_id, lane_shard, identifier, dedup_key, state, run_at, content_type, payload)
                SELECT g, now() - (g %% 2) * interval '1 day', %1$d, NULL, 'k-' || (g %% 10000),
                       CASE WHEN g <= %2$d THEN 'd-' || g END, 0, now(), 'bin', '\\x00'::bytea
                FROM generate_series(1, %3$d) g
                """.formatted(fifo, DEDUP_KEYS, READY));
            st.execute("""
                INSERT INTO varde.run_queue
                    (task_id, created_at, topic_id, lane_shard, identifier, state, run_at, content_type, payload)
                SELECT g, now() - (g %% 2) * interval '1 day', %1$d, (hashtext('k-' || (g %% 10000)) & 63)::smallint, 'k-' || (g %% 10000), 0, now(), 'bin', '\\x00'::bytea
                FROM generate_series(%2$d, %3$d) g
                """.formatted(singular, READY + 1, READY + SINGULAR_READY));
            st.execute("""
                INSERT INTO varde.run_queue
                    (task_id, created_at, topic_id, lane_shard, identifier, state, node_id, claims, run_at, content_type, payload)
                SELECT g, now() - (g %% 2) * interval '1 day', %1$d, (hashtext('k-' || (g %% 10000)) & 63)::smallint, 'k-' || (g %% 10000),
                       1, %2$d, 1, now(), 'bin', '\\x00'::bytea
                FROM generate_series(%3$d, %4$d) g
                """.formatted(singular, node, READY + SINGULAR_READY + 1, READY + SINGULAR_READY + ACTIVE));
            st.execute("""
                INSERT INTO varde.run_queue
                    (task_id, created_at, topic_id, lane_shard, identifier, state, claims, failures, run_at, expires_at, content_type, payload)
                SELECT g, now() - (g %% 2) * interval '1 day', %1$d, (hashtext('k-' || (g %% 10000)) & 63)::smallint, 'k-' || (g %% 10000),
                       2, 1, 1, now() + interval '1 hour', now() + interval '1 day', 'bin', '\\x00'::bytea
                FROM generate_series(%2$d, %3$d) g
                """.formatted(singular, READY + SINGULAR_READY + ACTIVE + 1, READY + SINGULAR_READY + ACTIVE + WAITING));
            st.execute("""
                INSERT INTO varde.run_queue
                    (task_id, created_at, topic_id, lane_shard, identifier, state, run_at, content_type, payload, suspend_reason)
                SELECT g, now() - (g %% 2) * interval '1 day', %1$d, (hashtext('k-' || (g %% 10000)) & 63)::smallint, 'k-' || (g %% 10000),
                       3, now(), 'bin', '\\x00'::bytea, 'held'
                FROM generate_series(%2$d, %3$d) g
                """.formatted(singular, READY + SINGULAR_READY + ACTIVE + WAITING + 1, total));
            st.execute("""
                INSERT INTO varde.dead_letter
                    (task_id, created_at, dead_at, topic_id, identifier, claims, failures, last_error, content_type, payload)
                SELECT g, now() - (g %% 2) * interval '1 day', now(), %1$d, 'k-' || (g %% 10000),
                       3, 3, 'boom', 'bin', '\\x00'::bytea
                FROM generate_series(%2$d, %3$d) g
                """.formatted(singular, total + 1, total + DEAD_LETTERS));
            st.execute("""
                INSERT INTO varde.task_attempt_error (task_id, attempt, topic_id, failed_at, node_id, kind, error)
                SELECT task_id, 1, topic_id, now(), %d, 0, 'boom' FROM varde.run_queue WHERE state = 2
                """.formatted(node));
            // Finished tasks: almost all succeeded, one in a thousand cancelled
            st.execute("""
                INSERT INTO varde.task_outcome
                    (task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, content_type)
                SELECT nextval('varde.task_id_seq'), now() - g * interval '1 second', now() - g * interval '1 second', %d,
                       'k-' || (g %% 10000), CASE WHEN g %% 1000 = 0 THEN 2 ELSE 1 END, 1, 0, 'bin'
                FROM generate_series(1, %d) g
                """.formatted(fifo, OUTCOMES));
            // Windows of dedupKey(key, window) pushes, nearly all still open
            st.execute("""
                INSERT INTO varde.dedup_window (topic_id, dedup_key, expires_at, task_id)
                SELECT %d, 'w-' || g, now() + (g - 100) * interval '1 second', g
                FROM generate_series(1, %d) g
                """.formatted(fifo, DEDUP_WINDOWS));
            // Batches: nearly all completed long ago, a few running whose members wait in the FIFO queue
            st.execute("""
                INSERT INTO varde.task_batch
                    (batch_id, name, state, total_count, pending_count, succeeded_count, created_at, completed_at)
                SELECT g, 'b-' || g, CASE WHEN g <= %1$d THEN 1 ELSE 2 END, 20, CASE WHEN g <= %1$d THEN 20 ELSE 0 END,
                       CASE WHEN g <= %1$d THEN 0 ELSE 20 END, now() - interval '40 days',
                       CASE WHEN g <= %1$d THEN NULL ELSE now() - (g %% 60) * interval '1 day' END
                FROM generate_series(1, %2$d) g
                """.formatted(RUNNING_BATCHES, BATCHES));
            st.execute("UPDATE varde.run_queue SET batch_id = 1 + task_id %% %d WHERE task_id <= %d"
                .formatted(RUNNING_BATCHES, BATCH_MEMBERS));
            st.execute("UPDATE varde.run_queue SET cancel_requested_at = now() WHERE state = 1 AND task_id <= "
                + (READY + SINGULAR_READY + CANCEL_REQUESTED));
            // FAIR: one tenant with 900k ready tasks and some running, 10k others with ten each
            int fairBase = total + DEAD_LETTERS;
            st.execute("""
                INSERT INTO varde.run_queue
                    (task_id, created_at, topic_id, lane_shard, fairness_key, identifier, state, run_at, content_type, payload)
                SELECT g, now(), %1$d, (hashtext(k.key) & 63)::smallint, k.key, 'i-' || g, 0, now(), 'bin', '\\x00'::bytea
                FROM generate_series(%2$d, %3$d) g
                CROSS JOIN LATERAL (SELECT CASE WHEN g %% 10 < 9 THEN '%4$s' ELSE 'f-' || (g %% 10000) END AS key) k
                """.formatted(fair, fairBase + 1, fairBase + FAIR_READY, HOT_KEY));
            st.execute("""
                INSERT INTO varde.run_queue
                    (task_id, created_at, topic_id, lane_shard, fairness_key, identifier, state, node_id, claims, run_at,
                     content_type, payload)
                SELECT g, now(), %1$d, (hashtext(k.key) & 63)::smallint, k.key, 'i-' || g, 1, %2$d, 1, now(), 'bin',
                       '\\x00'::bytea
                FROM generate_series(%3$d, %4$d) g
                CROSS JOIN LATERAL (SELECT CASE WHEN g %% 2 = 0 THEN '%5$s' ELSE 'f-' || (g %% 10000) END AS key) k
                """.formatted(fair, node, fairBase + FAIR_READY + 1, fairBase + FAIR_READY + FAIR_ACTIVE, HOT_KEY));
            st.execute("UPDATE varde.singular_shard SET node_id = %d, lease_until = now() + interval '1 day', epoch = 1"
                .formatted(node) + " WHERE topic_id = " + fair);
            st.execute("SELECT setval('varde.task_id_seq', " + (fairBase + FAIR_READY + FAIR_ACTIVE) + ")");
            conn.commit();
            conn.setAutoCommit(true);
            st.execute("VACUUM ANALYZE varde.run_queue");
            st.execute("VACUUM ANALYZE varde.dead_letter");
            st.execute("ANALYZE varde.task_attempt_error");
            st.execute("VACUUM ANALYZE varde.task_outcome");
            st.execute("VACUUM ANALYZE varde.dedup_window");
            st.execute("VACUUM ANALYZE varde.task_batch");
            st.execute("ANALYZE varde.singular_shard");
            try (ResultSet rs = st.executeQuery("""
                SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'varde' AND c.relkind = 'r' AND c.reltuples >= 1000
                """)) {
                while (rs.next()) {
                    POPULATED.add(rs.getString(1));
                }
            }
        }
        assertThat(POPULATED).contains(
            "run_queue", "dead_letter", "task_attempt_error", "task_outcome", "dedup_window", "task_batch");
    }

    @AfterAll
    static void stop() throws Exception {
        if (ds != null) {
            ds.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("hotStatements")
    void genericPlanUsesIndexesAndNeverSeqScansTheQueue(Hot hot) throws Exception {
        JsonNode plan = explainGeneric(hot.sql(), hot.pinned());
        List<String> seqScans = new ArrayList<>();
        List<String> bitmapScans = new ArrayList<>();
        TreeSet<String> indexes = new TreeSet<>();
        walk(plan, seqScans, bitmapScans, indexes, hot.scansUnlessReplaceable());

        assertThat(seqScans)
            .as("%s must not sequentially scan a populated table; plan:%n%s", hot.name(), plan.toPrettyString())
            .noneMatch(POPULATED::contains);
        assertThat(indexes)
            .as("%s must use its indexes; plan:%n%s", hot.name(), plan.toPrettyString())
            .containsAll(hot.expectedIndexes());
        if (hot.pinned()) {
            assertThat(bitmapScans)
                .as("%s must not bitmap scan run_queue; plan:%n%s", hot.name(), plan.toPrettyString())
                .doesNotContain("run_queue");
        }
    }

    /**
     * A FAIR claim walks the distinct ready keys of a shard, so the shard holding a key with 900k ready tasks costs it
     * a few index pages, not a read of that key's tasks: the whole claim reads fewer pages than the hot key's part
     * of {@code run_queue_fair_ready_idx} alone.
     */
    @Test
    void fairClaimReadsAFewPagesHoweverLargeAKeysBacklog() throws Exception {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            conn.setAutoCommit(false);
            try {
                for (var setting : HotPlan.SETTINGS.entrySet()) {
                    st.execute("SET LOCAL " + setting.getKey() + " = " + setting.getValue());
                }
                st.execute("SET LOCAL plan_cache_mode = force_generic_plan");
                st.execute("PREPARE fair_claim AS " + numberParameters(TaskClaimer.SQL_CLAIM_FAIR_OWNED_LEAN));
                int hotShard;
                long hotKeyPages;
                try (ResultSet rs = st.executeQuery("SELECT hashtext('" + HOT_KEY + "') & 63")) {
                    rs.next();
                    hotShard = rs.getInt(1);
                }
                try (ResultSet rs = st.executeQuery(
                    "SELECT relpages FROM pg_class WHERE relname = 'run_queue_fair_ready_idx'")) {
                    rs.next();
                    hotKeyPages = rs.getLong(1) * 9 / 10;
                }
                StringBuilder shards = new StringBuilder().append(hotShard);
                StringBuilder epochs = new StringBuilder("1");
                for (int i = 1; i < 8; i++) {
                    shards.append(',').append((hotShard + i) & 63);
                    epochs.append(",1");
                }
                JsonNode plan;
                try (ResultSet rs = st.executeQuery(
                    "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE fair_claim(0, %d, %d, '{%s}', '{%s}', %d, %d, %d, '', 4, 10, %d)"
                        .formatted(planNode, fairTopic, shards, epochs, fairTopic, planNode, fairTopic, planNode))) {
                    rs.next();
                    plan = JSON.readTree(rs.getString(1)).get(0).get("Plan");
                }
                long pages = plan.path("Shared Hit Blocks").asLong() + plan.path("Shared Read Blocks").asLong();
                assertThat(plan.path("Actual Rows").asLong()).as("claimed rows plus the context row").isEqualTo(11);
                assertThat(pages).as("pages read; plan:%n%s", plan.toPrettyString()).isLessThan(hotKeyPages);
            } finally {
                conn.rollback();
                conn.setAutoCommit(true);
                st.execute("DEALLOCATE ALL");
            }
        }
    }

    private static JsonNode explainGeneric(String sql, boolean pinned) throws SQLException {
        try (Connection conn = ds.getConnection()) {
            return explainGeneric(conn, sql, pinned);
        }
    }

    /** The generic plan of {@code sql}, with {@link HotPlan#SETTINGS} when {@code pinned}. */
    static JsonNode explainGeneric(Connection conn, String sql, boolean pinned) throws SQLException {
        try (Statement st = conn.createStatement()) {
            for (var setting : HotPlan.SETTINGS.entrySet()) {
                st.execute("SET " + setting.getKey() + " = " + (pinned ? setting.getValue() : "DEFAULT"));
            }
            String numbered = numberParameters(sql);
            if (conn.getMetaData().getDatabaseMajorVersion() >= 16) {
                try (ResultSet rs = st.executeQuery("EXPLAIN (GENERIC_PLAN, FORMAT JSON) " + numbered)) {
                    assertThat(rs.next()).isTrue();
                    return JSON.readTree(rs.getString(1)).get(0).get("Plan");
                }
            }
            st.execute("SET plan_cache_mode = force_generic_plan");
            st.execute("PREPARE plan_check AS " + numbered);
            try {
                int paramCount = countParameters(sql);
                String args = paramCount == 0
                    ? ""
                    : "(" + String.join(", ", Collections.nCopies(paramCount, "NULL")) + ")";
                try (ResultSet rs = st.executeQuery("EXPLAIN (FORMAT JSON) EXECUTE plan_check" + args)) {
                    assertThat(rs.next()).isTrue();
                    return JSON.readTree(rs.getString(1)).get(0).get("Plan");
                }
            } finally {
                st.execute("DEALLOCATE plan_check");
            }
        }
    }

    private static int countParameters(String sql) {
        int n = 0;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (c == '\'') {
                i = sql.indexOf('\'', i + 1);
            } else if (c == '-' && i + 1 < sql.length() && sql.charAt(i + 1) == '-') {
                int end = sql.indexOf('\n', i);
                i = end < 0 ? sql.length() - 1 : end - 1;
            } else if (c == '?') {
                n++;
            }
        }
        return n;
    }

    static void walk(
        JsonNode node, List<String> seqScans, List<String> bitmapScans, TreeSet<String> indexes, boolean skipNotReplaceable
    ) {
        if (skipNotReplaceable && node.path("One-Time Filter").asString("").startsWith("(NOT ")) {
            return;
        }
        String type = node.path("Node Type").asString();
        if (type.equals("Seq Scan")) {
            seqScans.add(node.path("Relation Name").asString());
        }
        if (type.equals("Bitmap Heap Scan")) {
            bitmapScans.add(node.path("Relation Name").asString());
        }
        if (node.has("Index Name")) {
            indexes.add(node.get("Index Name").asString());
        }
        for (JsonNode child : node.path("Plans")) {
            walk(child, seqScans, bitmapScans, indexes, skipNotReplaceable);
        }
    }

    /** Rewrites JDBC {@code ?} placeholders as {@code $1..$n}, skipping string literals and comments. */
    static String numberParameters(String sql) {
        StringBuilder out = new StringBuilder(sql.length() + 16);
        int n = 0;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (c == '\'') {
                int end = sql.indexOf('\'', i + 1);
                out.append(sql, i, end + 1);
                i = end;
            } else if (c == '-' && i + 1 < sql.length() && sql.charAt(i + 1) == '-') {
                int end = sql.indexOf('\n', i);
                end = end < 0 ? sql.length() : end;
                out.append(sql, i, end);
                i = end - 1;
            } else if (c == '?') {
                out.append('$').append(++n);
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }
}
