package io.github.khopland.varde.engine;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;
import io.github.khopland.varde.engine.PostgresProtocol.EncodedPush;
import io.github.khopland.varde.engine.PostgresProtocol.FailOutcome;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies RTT budgets, forced-generic query plans, and edge cases for batched {@code dedupKey},
 * {@code COALESCE}, mixed {@code pushAll}, scalar single-push, batched {@code failBatch},
 * delayed/TTL push RTT elimination, and grouped staged child pushes.
 */
class PushFailOptimizationTest {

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
    void actualPushAndFailSqlUsesIndexesAndNoSeqScanUnderForceGenericPlan() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            short topic = protocol.ensureTopic(conn, "opt-pf-plan", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long nodeId = protocol.registerNode(conn, "opt-pf-plan-node", Duration.ofSeconds(60));

            try (Statement st = conn.createStatement()) {
                st.execute("""
                    INSERT INTO varde.run_queue (task_id, created_at, topic_id, lane_shard, identifier, dedup_key, state, run_at, content_type, payload)
                    SELECT nextval('varde.task_id_seq'), now(), %d, (hashtext('p-' || g) & 63)::smallint, 'p-' || g, 'dk-' || g, 0, now(), 'text', '\\x6162'::bytea
                    FROM generate_series(1, 1000) g
                    """.formatted(topic));
                st.execute("VACUUM ANALYZE varde.run_queue");
                st.execute("SET plan_cache_mode = 'force_generic_plan'");
            }

            conn.setAutoCommit(false);
            try {
                // 1) Dedup batch CTE must use run_queue_dedup_uq for existing lookup, no Seq Scan on run_queue
                String dedupPlan;
                try (PreparedStatement ps = conn.prepareStatement("EXPLAIN (COSTS OFF) " + TaskPusher.SQL_PUSH_DEDUP_BATCH)) {
                    ps.setLong(1, 0L);
                    ps.setShort(2, topic);
                    ps.setArray(3, conn.createArrayOf("text", new String[] { "k1" }));
                    ps.setArray(4, conn.createArrayOf("text", new String[] { "dk-1" }));
                    ps.setArray(5, conn.createArrayOf("text", new String[] { "text" }));
                    ps.setArray(6, conn.createArrayOf("bytea", new byte[][] { new byte[] { 1 } }));
                    ps.setArray(7, conn.createArrayOf("text", new String[] { "{}" }));
                    ps.setArray(8, conn.createArrayOf("text", new String[] { "{}" }));
                    ps.setArray(9, conn.createArrayOf("int2", new Short[] { 0 }));
                    ps.setArray(10, conn.createArrayOf("timestamptz", new Timestamp[] { null }));
                    ps.setArray(11, conn.createArrayOf("bigint", new Long[] { null }));
                    ps.setArray(12, conn.createArrayOf("timestamptz", new Timestamp[] { null }));
                    ps.setArray(13, conn.createArrayOf("bigint", new Long[] { null }));
                    ps.setArray(14, conn.createArrayOf("bigint", new Long[] { null }));
                    ps.setArray(15, conn.createArrayOf("bigint", new Long[] { null }));
                    ps.setArray(16, conn.createArrayOf("boolean", new Boolean[] { false }));
                    ps.setArray(17, conn.createArrayOf("text", new String[] { null }));
                    ps.setShort(18, topic);
                    ps.setShort(19, topic);
                    dedupPlan = readPlan(ps);
                }
                assertThat(dedupPlan)
                    .contains("run_queue_dedup_uq")
                    .doesNotContain("Seq Scan on run_queue");

                // 2) failBatch RTT 1 lock + policy load must use run_queue_pkey, no Seq Scan on run_queue
                String failLockPlan;
                try (PreparedStatement ps = conn.prepareStatement("EXPLAIN (COSTS OFF) " + TaskFailer.SQL_FAIL_LOCK_AND_LOAD_POLICY)) {
                    ps.setLong(1, 0L);
                    ps.setArray(2, conn.createArrayOf("bigint", new Long[] { 1L, 2L }));
                    ps.setArray(3, conn.createArrayOf("int4", new Integer[] { 1, 1 }));
                    ps.setLong(4, nodeId);
                    failLockPlan = readPlan(ps);
                }
                assertThat(failLockPlan)
                    .contains("run_queue_active_node_idx")
                    .doesNotContain("Seq Scan on run_queue");

                // 3) failBatch RTT 2 retry / dead-letter / cancel / mixed apply must use run_queue_pkey
                String retryPlan;
                try (PreparedStatement ps = conn.prepareStatement("EXPLAIN (COSTS OFF) " + TaskFailer.SQL_FAIL_APPLY_RETRIES)) {
                    bindNoAttemptErrors(conn, ps);
                    ps.setArray(TaskFailer.ERR_PARAMS + 1, conn.createArrayOf("bigint", new Long[] { 1L }));
                    ps.setArray(TaskFailer.ERR_PARAMS + 2, conn.createArrayOf("int2", new Short[] { 2 }));
                    ps.setArray(TaskFailer.ERR_PARAMS + 3, conn.createArrayOf("int4", new Integer[] { 1 }));
                    ps.setArray(TaskFailer.ERR_PARAMS + 4, conn.createArrayOf("timestamptz", new Timestamp[] { Timestamp.from(Instant.now()) }));
                    ps.setArray(TaskFailer.ERR_PARAMS + 5, conn.createArrayOf("timestamptz", new Timestamp[] { Timestamp.from(Instant.now()) }));
                    retryPlan = readPlan(ps);
                }
                assertThat(retryPlan)
                    .contains("run_queue_pkey")
                    .doesNotContain("Seq Scan on run_queue");

                String mixedPlan;
                try (PreparedStatement ps = conn.prepareStatement("EXPLAIN (COSTS OFF) " + TaskFailer.SQL_FAIL_APPLY_MIXED)) {
                    bindNoAttemptErrors(conn, ps);
                    Timestamp ts = Timestamp.from(Instant.now());
                    ps.setArray(TaskFailer.ERR_PARAMS + 1, conn.createArrayOf("bigint", new Long[] { 1L }));
                    ps.setArray(TaskFailer.ERR_PARAMS + 2, conn.createArrayOf("text", new String[] { "c" }));
                    ps.setTimestamp(TaskFailer.ERR_PARAMS + 3, ts);
                    ps.setArray(TaskFailer.ERR_PARAMS + 4, conn.createArrayOf("bigint", new Long[] { 2L }));
                    ps.setArray(TaskFailer.ERR_PARAMS + 5, conn.createArrayOf("int4", new Integer[] { 3 }));
                    ps.setArray(TaskFailer.ERR_PARAMS + 6, conn.createArrayOf("text", new String[] { "d" }));
                    ps.setTimestamp(TaskFailer.ERR_PARAMS + 7, ts);
                    ps.setArray(TaskFailer.ERR_PARAMS + 8, conn.createArrayOf("bigint", new Long[] { 3L }));
                    ps.setArray(TaskFailer.ERR_PARAMS + 9, conn.createArrayOf("int2", new Short[] { 2 }));
                    ps.setArray(TaskFailer.ERR_PARAMS + 10, conn.createArrayOf("int4", new Integer[] { 1 }));
                    ps.setArray(TaskFailer.ERR_PARAMS + 11, conn.createArrayOf("timestamptz", new Timestamp[] { ts }));
                    ps.setArray(TaskFailer.ERR_PARAMS + 12, conn.createArrayOf("timestamptz", new Timestamp[] { ts }));
                    mixedPlan = readPlan(ps);
                }
                assertThat(mixedPlan)
                    .contains("run_queue_pkey")
                    .doesNotContain("Seq Scan on run_queue");
            } finally {
                conn.rollback();
            }
        }
    }

    /** Binds the leading attempt-error parameters of a fail-apply statement with one sample row. */
    private static void bindNoAttemptErrors(Connection conn, PreparedStatement ps) throws java.sql.SQLException {
        ps.setArray(1, conn.createArrayOf("bigint", new Long[] { 1L }));
        ps.setArray(2, conn.createArrayOf("int4", new Integer[] { 1 }));
        ps.setArray(3, conn.createArrayOf("int2", new Short[] { 1 }));
        ps.setArray(4, conn.createArrayOf("int2", new Short[] { 0 }));
        ps.setArray(5, conn.createArrayOf("text", new String[] { "e" }));
        ps.setTimestamp(6, Timestamp.from(Instant.now()));
        ps.setLong(7, 1L);
    }

    @Test
    void scalarSinglePushUsesOneRttAndZeroJdbcArrayAllocations() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection raw = ds.getConnection()) {
            short topic = protocol.ensureTopic(raw, "opt-scalar-push", TopicOptions.builder().ordering(Ordering.FIFO).build());
            AtomicInteger rtts = new AtomicInteger();
            AtomicInteger arrayAllocs = new AtomicInteger();
            Connection counting = countingConnection(raw, rtts, arrayAllocs);

            List<PushResult> res = protocol.pushBatch(counting, topic, List.of(
                new EncodedPush(
                    "single-1", "text", "hello".getBytes(StandardCharsets.UTF_8), "{\"a\":\"1\"}", "{\"t\":\"x\"}",
                    Insertion.APPEND, (short) 3, null, null, null, 10L, 5L, 60_000_000L, 120_000_000L
                )
            ));

            assertThat(res).hasSize(1);
            assertThat(res.getFirst().status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(rtts.get()).isEqualTo(1);
            assertThat(arrayAllocs.get()).isZero();

            // Verify state=2 (delayed), priority=3, expires_at = created_at + 120s, run_at = created_at + 60s
            try (PreparedStatement ps = raw.prepareStatement("""
                SELECT state, priority,
                       extract(epoch FROM (run_at - created_at))::int,
                       extract(epoch FROM (expires_at - created_at))::int,
                       parent_id, root_id
                FROM varde.run_queue
                WHERE task_id = ?
                """)) {
                ps.setLong(1, res.getFirst().taskId());
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getShort(1)).isEqualTo((short) 2);
                    assertThat(rs.getShort(2)).isEqualTo((short) 3);
                    assertThat(rs.getInt(3)).isEqualTo(60);
                    assertThat(rs.getInt(4)).isEqualTo(120);
                    assertThat(rs.getLong(5)).isEqualTo(10L);
                    assertThat(rs.getLong(6)).isEqualTo(5L);
                }
            }
        }
    }

    @Test
    void dedupBatchHandlesInBatchAndDbDuplicatesDeterministicallyInOneRtt() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection raw = ds.getConnection()) {
            short topic = protocol.ensureTopic(raw, "opt-dedup-batch", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long preExisting = protocol.pushBatch(raw, topic, List.of(
                dedupItem("pre-ident", "dk-pre", "orig")
            )).getFirst().taskId();

            AtomicInteger rtts = new AtomicInteger();
            Connection counting = countingConnection(raw, rtts, new AtomicInteger());

            List<EncodedPush> batch = List.of(
                dedupItem("id-a1", "dk-new-1", "first"),      // 0: ENQUEUED
                dedupItem("id-pre", "dk-pre", "dup-db-1"),    // 1: DEDUPLICATED (db)
                dedupItem("id-a2", "dk-new-1", "second"),     // 2: DEDUPLICATED (in-batch dup of 0)
                dedupItem("id-b1", "dk-new-2", "only"),       // 3: ENQUEUED
                dedupItem("id-pre2", "dk-pre", "dup-db-2"),   // 4: DEDUPLICATED (in-batch dup of db)
                dedupItem("id-a3", "dk-new-1", "third")       // 5: DEDUPLICATED (in-batch dup of 0)
            );

            List<PushResult> res = protocol.pushBatch(counting, topic, batch);
            assertThat(rtts.get()).isEqualTo(1);
            assertThat(res).hasSize(6);

            long id1 = res.get(0).taskId();
            long id2 = res.get(3).taskId();
            assertThat(res.get(0)).isEqualTo(new PushResult(id1, PushResult.Status.ENQUEUED));
            assertThat(res.get(1)).isEqualTo(new PushResult(preExisting, PushResult.Status.DEDUPLICATED));
            assertThat(res.get(2)).isEqualTo(new PushResult(id1, PushResult.Status.DEDUPLICATED));
            assertThat(res.get(3)).isEqualTo(new PushResult(id2, PushResult.Status.ENQUEUED));
            assertThat(res.get(4)).isEqualTo(new PushResult(preExisting, PushResult.Status.DEDUPLICATED));
            assertThat(res.get(5)).isEqualTo(new PushResult(id1, PushResult.Status.DEDUPLICATED));

            // Winner body is "first", not overwritten by duplicates
            assertThat(payloadOf(raw, id1)).isEqualTo("first");
            assertThat(payloadOf(raw, preExisting)).isEqualTo("orig");
        }
    }

    @Test
    void coalesceBatchPreCollapsesInBatchDuplicatesAndMergesWithDbInOneRtt() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection raw = ds.getConnection()) {
            short topic = protocol.ensureTopic(raw, "opt-coal-batch", TopicOptions.builder().ordering(Ordering.SINGULAR).build());

            // Pre-seed "k-existing" delayed 1 hour, prio 1, parentId=10, rootId=1
            long existingId = protocol.pushBatch(raw, topic, List.of(
                new EncodedPush("k-existing", "text", "v0".getBytes(StandardCharsets.UTF_8), "{\"h\":\"0\"}", "{\"m\":\"0\"}",
                    Insertion.COALESCE, (short) 1, null, null, null, 10L, 1L, 3_600_000_000L, null)
            )).getFirst().taskId();

            AtomicInteger rtts = new AtomicInteger();
            Connection counting = countingConnection(raw, rtts, new AtomicInteger());

            // Batch has:
            // - 3 drafts for "k-new" (delayed 30s prio 2 parent=20 root=2 -> delayed 5s prio 5 parent=null -> delayed 60s prio 1 parent=30 root=null, ttl=90s)
            // - 2 drafts for "k-existing" (delayed 10s prio 0 -> immediate prio 4, parent=null, root=null)
            List<EncodedPush> batch = List.of(
                new EncodedPush("k-new", "text", "n1".getBytes(StandardCharsets.UTF_8), "{\"n\":\"1\"}", "{\"s\":\"1\"}",
                    Insertion.COALESCE, (short) 2, null, null, null, 20L, 2L, 30_000_000L, 500_000_000L),
                new EncodedPush("k-existing", "text", "e1".getBytes(StandardCharsets.UTF_8), "{\"e\":\"1\"}", "{\"s\":\"e1\"}",
                    Insertion.COALESCE, (short) 0, null, null, null, null, null, 10_000_000L, null),
                new EncodedPush("k-new", "text", "n2".getBytes(StandardCharsets.UTF_8), "{\"n\":\"2\"}", "{\"s\":\"2\"}",
                    Insertion.COALESCE, (short) 5, null, null, null, null, null, 5_000_000L, null),
                new EncodedPush("k-existing", "text", "e2".getBytes(StandardCharsets.UTF_8), "{\"e\":\"2\"}", "{\"s\":\"e2\"}",
                    Insertion.COALESCE, (short) 4, null, null, null, null, null, null, null),
                new EncodedPush("k-new", "text", "n3".getBytes(StandardCharsets.UTF_8), "{\"n\":\"3\"}", "{\"s\":\"3\"}",
                    Insertion.COALESCE, (short) 1, null, null, null, 30L, null, 60_000_000L, 90_000_000L)
            );

            List<PushResult> res = protocol.pushBatch(counting, topic, batch);
            assertThat(rtts.get()).isEqualTo(1);
            assertThat(res).hasSize(5);

            long newId = res.get(0).taskId();
            assertThat(res.get(0)).isEqualTo(new PushResult(newId, PushResult.Status.ENQUEUED));
            assertThat(res.get(1)).isEqualTo(new PushResult(existingId, PushResult.Status.COALESCED));
            assertThat(res.get(2)).isEqualTo(new PushResult(newId, PushResult.Status.COALESCED));
            assertThat(res.get(3)).isEqualTo(new PushResult(existingId, PushResult.Status.COALESCED));
            assertThat(res.get(4)).isEqualTo(new PushResult(newId, PushResult.Status.COALESCED));

            // Check k-new: maxPriority=5, minDelay=5s (state=2), latest payload="n3", headers={"n":"3"}, ttl=90s, parentId=30, rootId=2
            try (PreparedStatement ps = raw.prepareStatement("""
                SELECT state, priority,
                       extract(epoch FROM (run_at - created_at))::int,
                       extract(epoch FROM (expires_at - created_at))::int,
                       payload, headers::text, system_meta::text, parent_id, root_id
                FROM varde.run_queue
                WHERE task_id = ?
                """)) {
                ps.setLong(1, newId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getShort(1)).isEqualTo((short) 2);
                    assertThat(rs.getShort(2)).isEqualTo((short) 5);
                    assertThat(rs.getInt(3)).isEqualTo(5);
                    assertThat(rs.getInt(4)).isEqualTo(90);
                    assertThat(new String(rs.getBytes(5), StandardCharsets.UTF_8)).isEqualTo("n3");
                    assertThat(rs.getString(6)).contains("\"3\"");
                    assertThat(rs.getString(7)).contains("\"3\"");
                    assertThat(rs.getLong(8)).isEqualTo(30L);
                    assertThat(rs.getLong(9)).isEqualTo(2L);
                }
            }

            // Check k-existing: state=0 (promoted by immediate draft), maxPriority=4, payload="e2", preserved parentId=10, rootId=1
            try (PreparedStatement ps = raw.prepareStatement("""
                SELECT state, priority, payload, parent_id, root_id
                FROM varde.run_queue
                WHERE task_id = ?
                """)) {
                ps.setLong(1, existingId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getShort(1)).isEqualTo((short) 0);
                    assertThat(rs.getShort(2)).isEqualTo((short) 4);
                    assertThat(new String(rs.getBytes(3), StandardCharsets.UTF_8)).isEqualTo("e2");
                    assertThat(rs.getLong(4)).isEqualTo(10L);
                    assertThat(rs.getLong(5)).isEqualTo(1L);
                }
            }
        }
    }

    @Test
    void mixedPushAllPartitionsWithoutPerItemLoopAndPreservesIndexOrder() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection raw = ds.getConnection()) {
            short topic = protocol.ensureTopic(raw, "opt-mixed-push", TopicOptions.builder().ordering(Ordering.FIFO).build());
            AtomicInteger rtts = new AtomicInteger();
            Connection counting = countingConnection(raw, rtts, new AtomicInteger());

            List<EncodedPush> batch = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                batch.add(appendItem("app-" + i));
                batch.add(dedupItem("ded-" + i, "dk-" + (i % 5), "dv-" + i));
                batch.add(coalesceItem("coa-" + (i % 4), "cv-" + i));
            }

            List<PushResult> res = protocol.pushBatch(counting, topic, batch);
            // 30 items across 3 partitions -> strictly 3 RTTs total (instead of ~92)!
            assertThat(rtts.get()).isEqualTo(3);
            assertThat(res).hasSize(30);

            for (int i = 0; i < 10; i++) {
                PushResult app = res.get(i * 3);
                PushResult ded = res.get(i * 3 + 1);
                PushResult coa = res.get(i * 3 + 2);
                assertThat(app.status()).isEqualTo(PushResult.Status.ENQUEUED);
                assertThat(ded.status()).isEqualTo(i < 5 ? PushResult.Status.ENQUEUED : PushResult.Status.DEDUPLICATED);
                assertThat(coa.status()).isEqualTo(i < 4 ? PushResult.Status.ENQUEUED : PushResult.Status.COALESCED);
                if (i >= 5) {
                    assertThat(ded.taskId()).isEqualTo(res.get((i - 5) * 3 + 1).taskId());
                }
                if (i >= 4) {
                    assertThat(coa.taskId()).isEqualTo(res.get((i % 4) * 3 + 2).taskId());
                }
            }
        }
    }

    @Test
    void failBatchHandlesMixedDecisionsInTwoRttsAndAllFencedInOneRtt() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection raw = ds.getConnection()) {
            short retryTopic = protocol.ensureTopic(raw, "opt-fail-retry",
                TopicOptions.builder()
                    .ordering(Ordering.FIFO)
                    .retryPolicy(new RetryPolicy(Duration.ofSeconds(10), 2.0, Duration.ofMinutes(1), 0.0, 2, null))
                    .build());
            long node = protocol.registerNode(raw, "opt-fail-node", Duration.ofSeconds(60));

            List<Long> ids = protocol.pushBatch(raw, retryTopic, List.of(
                appendItem("f-retry-counted"),    // 0: counted retry -> state=2, failures=1
                appendItem("f-retry-uncounted"),  // 1: uncounted retry delay=0 -> state=0, failures=0
                appendItem("f-dead-explicit"),    // 2: explicit dead-letter (kind=2)
                appendItem("f-dead-exhausted"),   // 3: already failures=1, counted retry exhausts maxAttempts=2 -> dead
                appendItem("f-cancel-honored"),   // 4: cancel_requested + kind=0 -> cancelled outcome
                appendItem("f-cancel-dead"),      // 5: cancel_requested + kind=2 -> dead-letter (not cancelled!)
                appendItem("f-fenced")            // 6: stale claimToken -> fenced (skipped)
            )).stream().map(PushResult::taskId).toList();

            List<ClaimedRow> claimed = protocol.claim(raw, retryTopic, node, 10, 0);
            assertThat(claimed).hasSize(7);

            // Set failures=1 on task 3 and cancel_requested_at on tasks 4 & 5
            try (PreparedStatement ps = raw.prepareStatement("UPDATE varde.run_queue SET failures = 1 WHERE task_id = ?")) {
                ps.setLong(1, ids.get(3));
                ps.executeUpdate();
            }
            try (PreparedStatement ps = raw.prepareStatement(
                    "UPDATE varde.run_queue SET cancel_requested_at = now() WHERE task_id = ANY(?)")) {
                ps.setArray(1, raw.createArrayOf("bigint", new Long[] { ids.get(4), ids.get(5) }));
                ps.executeUpdate();
            }

            AtomicInteger rtts = new AtomicInteger();
            Connection counting = countingConnection(raw, rtts, new AtomicInteger());

            // Pass unsorted + duplicate taskId[0] to also test dedup + ascending lock order
            List<FailOutcome> outcomes = protocol.failBatchDetailed(
                counting,
                node,
                new long[] { ids.get(6), ids.get(5), ids.get(4), ids.get(3), ids.get(2), ids.get(1), ids.get(0), ids.get(0) },
                new int[]  { 999,        1,          1,          1,          1,          1,          1,          1 },
                new short[]{ 0,          2,          0,          0,          2,          1,          0,          2 },
                new String[]{ "fenced",  "cd-err",   "c-err",    "exh-err",  "dl-err",   "unc-err",  "cnt-err",  "dup-ignored" },
                new Long[] { null,       null,       null,       null,       null,       0L,         null,       null }
            );

            assertThat(rtts.get()).isEqualTo(2);
            assertThat(outcomes).hasSize(6); // task 6 fenced, duplicate task 0 ignored
            assertThat(outcomes).extracting(FailOutcome::taskId)
                .containsExactly(ids.get(0), ids.get(1), ids.get(2), ids.get(3), ids.get(4), ids.get(5));
            assertThat(outcomes.get(0).dead()).isFalse();
            assertThat(outcomes.get(0).nextRun()).isNotNull();
            assertThat(outcomes.get(1).dead()).isFalse();
            assertThat(outcomes.get(1).nextRun()).isNotNull();
            assertThat(outcomes.get(2).dead()).isTrue();
            assertThat(outcomes.get(3).dead()).isTrue();
            assertThat(outcomes.get(4).dead()).isFalse();
            assertThat(outcomes.get(4).nextRun()).isNull();
            assertThat(outcomes.get(5).dead()).isTrue();

            // Verify DB states
            assertQueueRow(raw, ids.get(0), (short) 2, 1);
            assertQueueRow(raw, ids.get(1), (short) 0, 0);
            assertDeadLetter(raw, ids.get(2), 1, "dl-err");
            assertDeadLetter(raw, ids.get(3), 2, "exh-err");
            assertCancelledOutcome(raw, ids.get(4), "c-err");
            assertDeadLetter(raw, ids.get(5), 1, "cd-err");
            assertQueueRow(raw, ids.get(6), (short) 1, 0); // untouched!

            // All-fenced failBatch uses only 1 RTT
            rtts.set(0);
            List<FailOutcome> none = protocol.failBatchDetailed(
                counting, node, new long[] { ids.get(6) }, new int[] { 777 },
                new short[] { 0 }, new String[] { "stale" }, new Long[] { null }
            );
            assertThat(none).isEmpty();
            assertThat(rtts.get()).isEqualTo(1);
        }
    }

    @VardeName("opt-engine-delay-ttl")
    interface OptEngineDelayTtl extends TopicSpec<String> {}
    @VardeName("opt-staged-parent")
    interface OptStagedParent extends TopicSpec<String> {}
    @VardeName("opt-staged-child")
    interface OptStagedChild extends TopicSpec<String> {}

    @Test
    void delayedAndTtlPushThroughEngineUsesOneSqlRttWithoutDbNow() throws Exception {
        AtomicInteger executeCalls = new AtomicInteger();
        DataSource countingDs = countingDataSource(ds, executeCalls);

        Varde engine = Varde.builder(countingDs)
            .nodeName("delay-rtt-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .processingEnabled(false)
            .producerTopic(OptEngineDelayTtl.class, _ -> {})
            .build();
        engine.start();
        try {
            // Single delayed + TTL push: strictly 1 SQL statement (no SELECT now() RTT!)
            executeCalls.set(0);
            PushResult single = engine.push(TaskDraft.builder(OptEngineDelayTtl.class, "d-1")
                .payload("p1")
                .delay(Duration.ofSeconds(30))
                .ttl(Duration.ofMinutes(5))
                .build());
            assertThat(single.status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(executeCalls.get()).isEqualTo(1);

            // Batch delayed + TTL push: strictly 1 SQL statement (no SELECT now() RTT!)
            executeCalls.set(0);
            List<PushResult> batch = engine.pushAll(List.of(
                TaskDraft.builder(OptEngineDelayTtl.class, "d-2").payload("p2").delay(Duration.ofSeconds(15)).ttl(Duration.ofMinutes(2)).build(),
                TaskDraft.builder(OptEngineDelayTtl.class, "d-3").payload("p3").ttl(Duration.ofMinutes(3)).build()
            ));
            assertThat(batch).hasSize(2).allMatch(r -> r.status() == PushResult.Status.ENQUEUED);
            assertThat(executeCalls.get()).isEqualTo(1);
        } finally {
            engine.close();
        }
    }

    @Test
    void stagedChildPushesAcrossBatchAreGroupedByTargetTopicWithDistinctLineageAndMeta() throws Exception {
        int batchCount = 20;

        AtomicInteger childPushSqlCount = new AtomicInteger();
        AtomicInteger observedChildPushes = new AtomicInteger();
        List<Long> capturedChildIds = new CopyOnWriteArrayList<>();
        CountDownLatch allChildrenDone = new CountDownLatch(batchCount);
        Map<String, Long> parentIdByKey = new HashMap<>();

        DataSource spyDs = sqlCountingDataSource(ds, sql -> {
            if (sql.contains("INSERT INTO varde.run_queue")) {
                childPushSqlCount.incrementAndGet();
            }
        });

        VardeObserver observer = new VardeObserver() {
            @Override
            public void onPush(String topic, PushResult.Status status) {
                if (topic.equals("opt-staged-child")) {
                    observedChildPushes.incrementAndGet();
                }
            }

            @Override
            public Map<String, String> captureSystemMeta(String topic) {
                return Map.of("captured-topic", topic, "thread", Thread.currentThread().getName());
            }
        };

        class ParentBatchHandler implements OptStagedParent, BatchTopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(batchCount).batchSize(batchCount).pollInterval(Duration.ofMillis(20));
            }
            @Override
            public Map<Long, Decision> handle(List<Task<String>> tasks) {
                Map<Long, Decision> out = new HashMap<>();
                for (var task : tasks) {
                    task.push(OptStagedChild.class, "child-" + task.identifier(), "from-" + task.identifier());
                    out.put(task.id(), Decision.success());
                }
                return out;
            }
        }
        class ChildHandler implements OptStagedChild, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(batchCount)
                    .batchSize(batchCount)
                    .retention(io.github.khopland.varde.Retention.allOutcomes(Duration.ofDays(7)))
                    .pollInterval(Duration.ofMillis(20));
            }
            @Override
            public Decision handle(Task<String> task) {
                allChildrenDone.countDown();
                return Decision.success();
            }
        }

        Varde engine = Varde.builder(spyDs)
            .nodeName("staged-group-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .observer(observer)
            .handler(new ParentBatchHandler())
            .handler(new ChildHandler())
            .build();

        ((VardeEngine) engine).testHooks().addPushCaptureListener((topicName, drafts, results) -> {
            if (topicName.equals("opt-staged-child")) {
                for (PushResult r : results) {
                    capturedChildIds.add(r.taskId());
                }
            }
        });

        engine.start();
        try {
            // Pause parent topic while pushing all 20 parents so a single batch claims all 20 together
            engine.admin().pause(OptStagedParent.class);
            List<TaskDraft<String>> parentDrafts = new ArrayList<>(batchCount);
            for (int i = 0; i < batchCount; i++) {
                parentDrafts.add(TaskDraft.of(OptStagedParent.class, "p-" + i, "v-" + i));
            }
            List<PushResult> parentRes = engine.pushAll(parentDrafts);
            for (int i = 0; i < batchCount; i++) {
                parentIdByKey.put("child-p-" + i, parentRes.get(i).taskId());
            }

            // Reset push SQL counter before resuming parent workers
            childPushSqlCount.set(0);
            engine.admin().resume(OptStagedParent.class);

            assertThat(allChildrenDone.await(10, TimeUnit.SECONDS)).isTrue();
            // All 20 staged child pushes from the single parent batch must have used 1 grouped push CTE (not 20!)
            assertThat(childPushSqlCount.get()).isEqualTo(1);
            assertThat(observedChildPushes.get()).isEqualTo(batchCount);
            assertThat(capturedChildIds).hasSize(batchCount);

            // Verify every child outcome has its exact distinct parent_id, root_id, and system_meta
            long outcomeDeadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            int verified = 0;
            while (System.nanoTime() < outcomeDeadline) {
                verified = 0;
                try (Connection conn = ds.getConnection();
                     PreparedStatement ps = conn.prepareStatement("""
                         SELECT identifier, parent_id, root_id, system_meta::text
                         FROM varde.task_outcome
                         WHERE task_id = ANY(?)
                         """)) {
                    ps.setArray(1, conn.createArrayOf("bigint", capturedChildIds.toArray(Long[]::new)));
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) {
                            String ident = rs.getString(1);
                            long expectedParent = parentIdByKey.get(ident);
                            assertThat(rs.getLong(2)).isEqualTo(expectedParent);
                            assertThat(rs.getLong(3)).isEqualTo(expectedParent);
                            assertThat(rs.getString(4)).contains("opt-staged-child");
                            verified++;
                        }
                    }
                }
                if (verified == batchCount) {
                    break;
                }
                Thread.sleep(20);
            }
            assertThat(verified).isEqualTo(batchCount);
        } finally {
            engine.close();
        }
    }

    private static EncodedPush appendItem(String ident) {
        return new EncodedPush(
            ident, "text", ident.getBytes(StandardCharsets.UTF_8), "{}", "{}",
            false, (short) 0, null, null, null, null, null
        );
    }

    private static EncodedPush dedupItem(String ident, String dedupKey, String body) {
        return new EncodedPush(
            ident, "text", body.getBytes(StandardCharsets.UTF_8), "{}", "{}",
            false, (short) 0, dedupKey, null, null, null, null
        );
    }

    private static EncodedPush coalesceItem(String ident, String body) {
        return new EncodedPush(
            ident, "text", body.getBytes(StandardCharsets.UTF_8), "{}", "{}",
            true, (short) 0, null, null, null, null, null
        );
    }

    private static String payloadOf(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT payload FROM varde.run_queue WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return new String(rs.getBytes(1), StandardCharsets.UTF_8);
            }
        }
    }

    private static void assertQueueRow(Connection conn, long taskId, short state, int failures) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT state, failures FROM varde.run_queue WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getShort(1)).isEqualTo(state);
                assertThat(rs.getInt(2)).isEqualTo(failures);
            }
        }
    }

    private static void assertDeadLetter(Connection conn, long taskId, int failures, String lastError) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT failures, last_error FROM varde.dead_letter WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isEqualTo(failures);
                assertThat(rs.getString(2)).isEqualTo(lastError);
            }
        }
    }

    private static void assertCancelledOutcome(Connection conn, long taskId, String lastError) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT outcome, last_error FROM varde.task_outcome WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getShort(1)).isEqualTo((short) 2);
                assertThat(rs.getString(2)).isEqualTo(lastError);
            }
        }
    }

    private static String readPlan(PreparedStatement ps) throws SQLException {
        StringBuilder sb = new StringBuilder();
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                sb.append(rs.getString(1)).append('\n');
            }
        }
        return sb.toString();
    }

    private static Connection countingConnection(Connection delegate, AtomicInteger rtts, AtomicInteger arrayAllocs) {
        Set<String> execMethods = new HashSet<>(List.of("execute", "executeQuery", "executeUpdate", "executeLargeUpdate"));
        return (Connection) Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] { Connection.class },
            (proxy, method, args) -> {
                if ("createArrayOf".equals(method.getName())) {
                    arrayAllocs.incrementAndGet();
                }
                Object res = method.invoke(delegate, args);
                if ("prepareStatement".equals(method.getName()) && res instanceof PreparedStatement ps) {
                    return Proxy.newProxyInstance(
                        PreparedStatement.class.getClassLoader(),
                        new Class<?>[] { PreparedStatement.class },
                        (psProxy, psMethod, psArgs) -> {
                            if (execMethods.contains(psMethod.getName())) {
                                rtts.incrementAndGet();
                            }
                            return psMethod.invoke(ps, psArgs);
                        }
                    );
                }
                return res;
            }
        );
    }

    private static DataSource countingDataSource(DataSource delegate, AtomicInteger executeCalls) {
        return sqlCountingDataSource(delegate, _ -> executeCalls.incrementAndGet());
    }

    private static DataSource sqlCountingDataSource(DataSource delegate, java.util.function.Consumer<String> onExecSql) {
        Set<String> execMethods = new HashSet<>(List.of("execute", "executeQuery", "executeUpdate", "executeLargeUpdate"));
        return (DataSource) Proxy.newProxyInstance(
            DataSource.class.getClassLoader(),
            new Class<?>[] { DataSource.class },
            (proxy, method, args) -> {
                Object res = method.invoke(delegate, args);
                if ("getConnection".equals(method.getName()) && res instanceof Connection conn) {
                    return Proxy.newProxyInstance(
                        Connection.class.getClassLoader(),
                        new Class<?>[] { Connection.class },
                        (cProxy, cMethod, cArgs) -> {
                            Object cRes = cMethod.invoke(conn, cArgs);
                            if ("prepareStatement".equals(cMethod.getName()) && cArgs != null && cArgs.length > 0
                                && cArgs[0] instanceof String sql && cRes instanceof PreparedStatement ps) {
                                return Proxy.newProxyInstance(
                                    PreparedStatement.class.getClassLoader(),
                                    new Class<?>[] { PreparedStatement.class },
                                    (psProxy, psMethod, psArgs) -> {
                                        if (execMethods.contains(psMethod.getName())) {
                                            onExecSql.accept(sql);
                                        }
                                        return psMethod.invoke(ps, psArgs);
                                    }
                                );
                            }
                            return cRes;
                        }
                    );
                }
                return res;
            }
        );
    }
}
