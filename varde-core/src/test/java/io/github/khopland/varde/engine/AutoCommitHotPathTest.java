package io.github.khopland.varde.engine;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;
import io.github.khopland.varde.engine.PostgresProtocol.EncodedPush;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies the {@code autoCommit = true} single-statement hot paths (FIFO claim, FIFO E1
 * {@code completeAndClaim}, single-statement pushes), partial-batch E1, the 1-RTT {@code Decision.later},
 * strict zero-write fencing of auto-committed {@code completeAndClaim}, and once-per-batch system-meta capture.
 */
class AutoCommitHotPathTest {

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

    // -----------------------------------------------------------------------
    // Protocol level: strict fencing atomicity under autoCommit = true
    // -----------------------------------------------------------------------

    @Test
    void autoCommittedFifoCompleteAndClaimWithOneFencedTaskWritesNothing() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            assertThat(conn.getAutoCommit()).isTrue();
            int topic = protocol.ensureTopic(conn, "ac-fence-fifo", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long node = protocol.registerNode(conn, "ac-fence-node", Duration.ofSeconds(60));

            protocol.pushBatch(conn, topic, List.of(item("a"), item("b"), item("c")));
            List<ClaimedRow> active = protocol.claim(conn, topic, node, 3, 0);
            assertThat(active).hasSize(3);
            long[] ids = active.stream().mapToLong(ClaimedRow::taskId).toArray();
            int[] claims = active.stream().mapToInt(ClaimedRow::claimToken).toArray();

            // Ready work the E1 claim would take
            List<Long> ready = protocol.pushBatch(conn, topic, List.of(item("d"), item("e")))
                .stream().map(PushResult::taskId).toList();

            // Fence 1 of the 3 tasks: it was re-claimed elsewhere (claims bumped)
            exec(conn, "UPDATE varde.run_queue SET claims = claims + 1 WHERE task_id = " + ids[1]);

            assertThatThrownBy(() -> protocol.completeAndClaimFifoSingleStatement(conn, node, ids, claims, topic, 10, true))
                .isInstanceOf(SQLException.class)
                .extracting(e -> ((SQLException) e).getSQLState())
                .isEqualTo(PostgresProtocol.SQLSTATE_FENCED);
            assertThat(conn.getAutoCommit()).isTrue();

            // Zero partial writes were committed: nothing deleted, no outcomes, nothing claimed
            for (long id : ids) {
                assertThat(queueStateOf(conn, id)).isEqualTo((short) 1);
                assertThat(outcomeCount(conn, id)).isZero();
            }
            for (long id : ready) {
                assertThat(queueStateOf(conn, id)).isEqualTo((short) 0);
            }

            // Unfenced retry of the two healthy tasks (with a duplicated id) completes both and claims the rest
            long[] healthy = { ids[0], ids[2], ids[0] };
            int[] healthyClaims = { claims[0], claims[2], claims[0] };
            List<ClaimedRow> next = protocol.completeAndClaimFifoSingleStatement(conn, node, healthy, healthyClaims, topic, 10, true);
            assertThat(next).isNotNull();
            assertThat(next).extracting(ClaimedRow::taskId).containsExactlyElementsOf(ready);
            assertThat(outcomeCount(conn, ids[0])).isZero();
            assertThat(outcomeCount(conn, ids[2])).isZero();
            assertThat(queueStateOf(conn, ids[0])).isNull();
            assertThat(queueStateOf(conn, ids[1])).isEqualTo((short) 1);
        }
    }

    @Test
    void autoCommittedFifoPathsSignalSingularTopicWithoutClaiming() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            int topic = protocol.ensureTopic(conn, "ac-redirect", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long node = protocol.registerNode(conn, "ac-redirect-node", Duration.ofSeconds(60));
            protocol.pushBatch(conn, topic, List.of(item("k1"), item("k2")));

            // Stale FIFO hint: the single statement detects SINGULAR, changes nothing and flips the hint
            assertThat(protocol.isFifoHint(topic)).isTrue();
            assertThat(protocol.claimFifoSingleStatement(conn, topic, node, 5, true)).isNull();
            assertThat(protocol.isFifoHint(topic)).isFalse();
            assertThat(activeCount(conn, topic)).isZero();

            List<ClaimedRow> claimed = protocol.claim(conn, topic, node, 1, 0);
            assertThat(claimed).hasSize(1);
            ClaimedRow row = claimed.getFirst();

            // Completion still applies; the caller then claims SINGULAR work separately
            PostgresProtocol fresh = PostgresProtocol.create(() -> Duration.ZERO);
            assertThat(fresh.completeAndClaimFifoSingleStatement(
                conn, node, new long[] { row.taskId() }, new int[] { row.claimToken() }, topic, 5, true)).isNull();
            assertThat(queueStateOf(conn, row.taskId())).isNull();
            assertThat(activeCount(conn, topic)).isZero();
        }
    }

    // -----------------------------------------------------------------------
    // Engine level: round trips and COMMITs
    // -----------------------------------------------------------------------

    @VardeName("ac-push")
    interface AcPush extends TopicSpec<String> {}
    @VardeName("ac-worker-fifo")
    interface AcWorkerFifo extends TopicSpec<String> {}
    @VardeName("ac-worker-singular")
    interface AcWorkerSingular extends TopicSpec<String> {}
    @VardeName("ac-later")
    interface AcLater extends TopicSpec<String> {}
    @VardeName("ac-meta")
    interface AcMeta extends TopicSpec<String> {}

    @Test
    void singleStatementPushesAutoCommitAndMultiStatementPushesUseOneTransaction() throws Exception {
        SqlLog log = new SqlLog();
        Varde engine = Varde.builder(log.wrap(ds))
            .nodeName("ac-push-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .processingEnabled(false)
            .producerTopic(AcPush.class, _ -> {})
            .build();
        engine.start();
        try {
            log.reset();
            engine.push(TaskDraft.of(AcPush.class, "p1", "v"));
            assertThat(log.autoCommitted()).hasSize(1);
            assertThat(log.commits()).isZero();

            log.reset();
            List<TaskDraft<String>> appends = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                appends.add(TaskDraft.of(AcPush.class, "batch-" + i, "v"));
            }
            assertThat(engine.pushAll(appends)).hasSize(50);
            assertThat(log.autoCommitted()).hasSize(1);
            assertThat(log.commits()).isZero();

            log.reset();
            List<PushResult> dedup = engine.pushAll(List.of(
                TaskDraft.builder(AcPush.class, "d1").payload("v").dedupKey("ac-dk-1").build(),
                TaskDraft.builder(AcPush.class, "d2").payload("v").dedupKey("ac-dk-1").build()
            ));
            assertThat(dedup).extracting(PushResult::status)
                .containsExactly(PushResult.Status.ENQUEUED, PushResult.Status.DEDUPLICATED);
            assertThat(log.autoCommitted()).hasSize(1);
            assertThat(log.commits()).isZero();

            log.reset();
            engine.pushAll(List.of(
                TaskDraft.builder(AcPush.class, "c1").payload("v").insertion(Insertion.COALESCE).build(),
                TaskDraft.builder(AcPush.class, "c1").payload("w").insertion(Insertion.COALESCE).build()
            ));
            assertThat(log.autoCommitted()).hasSize(1);
            assertThat(log.commits()).isZero();

            // Mixed kinds take two statements: they stay atomic in one explicit transaction
            log.reset();
            engine.pushAll(List.of(
                TaskDraft.of(AcPush.class, "m1", "v"),
                TaskDraft.builder(AcPush.class, "m2").payload("v").dedupKey("ac-dk-2").build()
            ));
            assertThat(log.autoCommitted()).isEmpty();
            assertThat(log.committedTxs()).hasSize(1);
            assertThat(log.committedTxs().getFirst()).hasSize(2);

            // A push inside the caller's transaction never commits on its own
            log.reset();
            try (Connection caller = ds.getConnection()) {
                caller.setAutoCommit(false);
                engine.on(caller).push(TaskDraft.of(AcPush.class, "caller-1", "v"));
                caller.rollback();
                caller.setAutoCommit(true);
            }
            assertThat(log.autoCommitted()).isEmpty();
            assertThat(log.commits()).isZero();
        } finally {
            engine.close();
        }
    }

    @Test
    void fifoWorkerClaimsAndCompletesPartialBatchesWithoutExplicitCommits() throws Exception {
        SqlLog log = new SqlLog();
        AtomicInteger handled = new AtomicInteger();
        class FifoWorkerHandler implements AcWorkerFifo, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.FIFO).concurrency(1).batchSize(10).pollInterval(Duration.ofMillis(25));
            }
            @Override
            public Decision handle(io.github.khopland.varde.Task<String> task) {
                handled.incrementAndGet();
                return Decision.success();
            }
        }
        Varde engine = Varde.builder(log.wrap(ds))
            .nodeName("ac-worker-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .handler(new FifoWorkerHandler())
            .build();
        engine.start();
        try {
            // Hold claims while pushing so the worker sees one partial batch of 5 (< batchSize 10)
            engine.admin().pause(AcWorkerFifo.class);
            List<TaskDraft<String>> drafts = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                drafts.add(TaskDraft.of(AcWorkerFifo.class, "w-" + i, "v"));
            }
            engine.pushAll(drafts);
            log.reset();
            engine.admin().resume(AcWorkerFifo.class);

            awaitCondition(() -> handled.get() == 5 && countRows("SELECT count(*) FROM varde.run_queue q "
                + "JOIN varde.topic t ON t.id = q.topic_id WHERE t.name = 'ac-worker-fifo'") == 0);
            assertThat(countRows("SELECT count(*) FROM varde.task_outcome o "
                + "JOIN varde.topic t ON t.id = o.topic_id WHERE t.name = 'ac-worker-fifo'")).isZero();
        } finally {
            engine.close();
        }

        // The partial batch was completed by the lean auto-committed E1 statement (no completeBatch + claim pair)
        assertThat(log.autoCommitted()).contains(HotPlan.pin(TaskCompleter.SQL_COMPLETE_AND_CLAIM_FIFO_LEAN).autoCommit());
        assertThat(log.autoCommitted()).contains(HotPlan.pin(TaskClaimer.SQL_CLAIM_FIFO_WITH_CONTEXT).autoCommit());
        assertThat(log.allExecuted()).noneMatch(AutoCommitHotPathTest::isCompleteBatchSql);
        // No FIFO claim / E1 statement ever paid an explicit COMMIT
        for (List<String> tx : log.committedTxs()) {
            assertThat(tx).doesNotContain(HotPlan.pin(TaskCompleter.SQL_COMPLETE_AND_CLAIM_FIFO).autoCommit(), HotPlan.pin(TaskClaimer.SQL_CLAIM_FIFO_WITH_CONTEXT).autoCommit());
        }
    }

    @Test
    void autoCommittedSingularCompleteAndClaimWithOneFencedTaskWritesNothing() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            assertThat(conn.getAutoCommit()).isTrue();
            int topic = protocol.ensureTopic(conn, "ac-fence-singular", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long node = protocol.registerNode(conn, "ac-fence-sing-node", Duration.ofSeconds(60));

            protocol.pushBatch(conn, topic, List.of(item("k1"), item("k2"), item("k3")));
            List<ClaimedRow> active = protocol.claimSingularSingleStatement(conn, topic, node, 3, 0, true);
            assertThat(active).isNotNull().hasSize(3);
            long[] ids = active.stream().mapToLong(ClaimedRow::taskId).toArray();
            int[] claims = active.stream().mapToInt(ClaimedRow::claimToken).toArray();

            // Ready follow-up work for the same identifiers and a new one
            List<Long> ready = protocol.pushBatch(conn, topic, List.of(item("k1"), item("k4")))
                .stream().map(PushResult::taskId).toList();

            // Fence 1 of the 3 tasks
            exec(conn, "UPDATE varde.run_queue SET claims = claims + 1 WHERE task_id = " + ids[1]);

            assertThatThrownBy(() -> protocol.completeAndClaimSingularSingleStatement(conn, node, ids, claims, topic, 10, 0, true))
                .isInstanceOf(SQLException.class)
                .extracting(e -> ((SQLException) e).getSQLState())
                .isEqualTo(PostgresProtocol.SQLSTATE_FENCED);
            assertThat(conn.getAutoCommit()).isTrue();

            for (long id : ids) {
                assertThat(queueStateOf(conn, id)).isEqualTo((short) 1);
            }
            for (long id : ready) {
                assertThat(queueStateOf(conn, id)).isEqualTo((short) 0);
            }

            // Healthy retry completes both unfenced tasks and claims the next work in 1 auto-commit RTT
            long[] healthy = { ids[0], ids[2] };
            int[] healthyClaims = { claims[0], claims[2] };
            List<ClaimedRow> next = protocol.completeAndClaimSingularSingleStatement(conn, node, healthy, healthyClaims, topic, 10, 0, true);
            assertThat(next).isNotNull();
            assertThat(queueStateOf(conn, ids[0])).isNull();
            assertThat(queueStateOf(conn, ids[1])).isEqualTo((short) 1);
            assertThat(queueStateOf(conn, ids[2])).isNull();
        }
    }

    @Test
    void singularWorkerRunsAutoCommitClaimAndCompleteWithoutExplicitCommits() throws Exception {
        SqlLog log = new SqlLog();
        AtomicInteger handled = new AtomicInteger();
        class SingularWorkerHandler implements AcWorkerSingular, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.SINGULAR).concurrency(1).batchSize(5).pollInterval(Duration.ofMillis(25));
            }
            @Override
            public Decision handle(io.github.khopland.varde.Task<String> task) {
                handled.incrementAndGet();
                return Decision.success();
            }
        }
        Varde engine = Varde.builder(log.wrap(ds))
            .nodeName("ac-worker-sing-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .handler(new SingularWorkerHandler())
            .build();
        engine.start();
        try {
            engine.admin().pause(AcWorkerSingular.class);
            List<TaskDraft<String>> drafts = new ArrayList<>();
            for (int i = 0; i < 15; i++) {
                drafts.add(TaskDraft.of(AcWorkerSingular.class, "sk-" + i, "v"));
            }
            engine.pushAll(drafts);
            log.reset();
            engine.admin().resume(AcWorkerSingular.class);

            awaitCondition(() -> handled.get() == 15 && countRows("SELECT count(*) FROM varde.run_queue q "
                + "JOIN varde.topic t ON t.id = q.topic_id WHERE t.name = 'ac-worker-singular'") == 0);
        } finally {
            engine.close();
        }

        assertThat(log.autoCommitted()).contains(HotPlan.pin(TaskClaimer.SQL_CLAIM_SINGULAR_OWNED_LEAN).autoCommit());
        assertThat(log.autoCommitted()).contains(HotPlan.pin(TaskCompleter.SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN).autoCommit());
        assertThat(log.allExecuted()).noneMatch(AutoCommitHotPathTest::isCompleteBatchSql);
    }

    @Test
    void singularShardLeasesRecoverAfterClockJumpAndExternalExpiry() throws Exception {
        var offset = new java.util.concurrent.atomic.AtomicReference<>(Duration.ZERO);
        PostgresProtocol protocol = PostgresProtocol.create(offset::get);
        try (Connection conn = ds.getConnection()) {
            assertThat(conn.getAutoCommit()).isTrue();
            int topic = protocol.ensureTopic(
                conn, "ac-singular-lease-recover", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long node = protocol.registerNode(conn, "ac-singular-lease-node", Duration.ofHours(2));

            // Acquire shard lease and claim initial task
            protocol.pushBatch(conn, topic, List.of(item("k-1")));
            List<ClaimedRow> first = protocol.claimSingularSingleStatement(conn, topic, node, 5, 0, true);
            assertThat(first).hasSize(1);
            protocol.completeBatch(conn, node,
                new long[] { first.getFirst().taskId() }, new int[] { first.getFirst().claimToken() });

            // 1. Virtual clock jump past the 30s shard lease TTL while JVM nanoTime barely moved
            offset.set(Duration.ofMinutes(6));
            protocol.pushBatch(conn, topic, List.of(item("k-1")));
            List<ClaimedRow> afterJump = protocol.claimSingularSingleStatement(conn, topic, node, 5, 0, true);
            assertThat(afterJump).hasSize(1);
            protocol.completeBatch(conn, node,
                new long[] { afterJump.getFirst().taskId() }, new int[] { afterJump.getFirst().claimToken() });

            // 2. External lease expiry behind JVM's back (simulating a GC pause) must not skip the shard
            exec(conn, "UPDATE varde.singular_shard SET lease_until = now() - interval '1 hour' WHERE topic_id = " + topic);
            protocol.pushBatch(conn, topic, List.of(item("k-1")));
            List<ClaimedRow> afterExpiry = protocol.claimSingularSingleStatement(conn, topic, node, 5, 0, true);
            assertThat(afterExpiry).hasSize(1);
        }
    }

    @Test
    void decisionLaterRunsInOneStatementWithoutDbNow() throws Exception {
        SqlLog log = new SqlLog();
        CountDownLatch ran = new CountDownLatch(1);
        class LaterHandler implements AcLater, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.FIFO).concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(25));
            }
            @Override
            public Decision handle(io.github.khopland.varde.Task<String> task) {
                ran.countDown();
                return Decision.later(Duration.ofHours(1));
            }
        }
        Varde engine = Varde.builder(log.wrap(ds))
            .nodeName("ac-later-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .handler(new LaterHandler())
            .build();
        engine.start();
        long taskId;
        try {
            taskId = engine.push(TaskDraft.of(AcLater.class, "later-1", "v")).taskId();
            assertThat(ran.await(10, TimeUnit.SECONDS)).isTrue();
            awaitCondition(() -> countRows("SELECT count(*) FROM varde.run_queue WHERE state = 2 AND task_id = " + taskId) == 1);
        } finally {
            engine.close();
        }

        List<List<String>> laterTxs = log.committedTxs().stream()
            .filter(tx -> tx.stream().anyMatch(AutoCommitHotPathTest::isLaterSql))
            .toList();
        // The whole Decision.later commit is one statement: run_at is computed in the UPDATE, no SELECT now()
        assertThat(laterTxs).hasSize(1);
        assertThat(laterTxs.getFirst()).hasSize(1).allMatch(AutoCommitHotPathTest::isLaterSql);

        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "SELECT extract(epoch FROM (run_at - now()))::bigint, node_id FROM varde.run_queue WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1)).isBetween(3500L, 3600L);
                rs.getLong(2);
                assertThat(rs.wasNull()).isTrue();
            }
        }
    }

    // -----------------------------------------------------------------------
    // System meta capture
    // -----------------------------------------------------------------------

    @Test
    void systemMetaIsCapturedOncePerPushAllBatch() throws Exception {
        AtomicInteger captures = new AtomicInteger();
        VardeObserver observer = new VardeObserver() {
            @Override
            public Map<String, String> captureSystemMeta(String topicName) {
                captures.incrementAndGet();
                return Map.of("trace", "t-" + captures.get());
            }
        };
        Varde engine = Varde.builder(ds)
            .nodeName("ac-meta-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .processingEnabled(false)
            .observer(observer)
            .producerTopic(AcMeta.class, _ -> {})
            .build();
        engine.start();
        try {
            captures.set(0);
            List<TaskDraft<String>> drafts = new ArrayList<>();
            for (int i = 0; i < 40; i++) {
                drafts.add(TaskDraft.of(AcMeta.class, "meta-" + i, "v"));
            }
            List<PushResult> res = engine.pushAll(drafts);
            assertThat(captures.get()).isEqualTo(1);

            // A mixed-kind (two statement) batch also captures once
            engine.pushAll(List.of(
                TaskDraft.of(AcMeta.class, "meta-mixed-1", "v"),
                TaskDraft.builder(AcMeta.class, "meta-mixed-2").payload("v").dedupKey("ac-meta-dk").build()
            ));
            assertThat(captures.get()).isEqualTo(2);

            try (Connection conn = ds.getConnection();
                 PreparedStatement ps = conn.prepareStatement(
                     "SELECT count(DISTINCT system_meta::text), min(system_meta->>'trace') FROM varde.run_queue WHERE task_id = ANY(?)")) {
                ps.setArray(1, conn.createArrayOf("bigint", res.stream().map(PushResult::taskId).toArray(Long[]::new)));
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getInt(1)).isEqualTo(1);
                    assertThat(rs.getString(2)).isEqualTo("t-1");
                }
            }
        } finally {
            engine.close();
        }
    }

    @Test
    void singularOwnedForShareEpochFencesStaleSnapshotOfTheSameNode() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection setup = ds.getConnection();
             Connection txA = ds.getConnection();
             Connection connB = ds.getConnection()) {
            assertThat(setup.getAutoCommit()).isTrue();
            assertThat(connB.getAutoCommit()).isTrue();
            int topic = protocol.ensureTopic(
                setup, "ac-epoch-fence", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long node = protocol.registerNode(setup, "ac-epoch-node", Duration.ofSeconds(60));

            short laneShard;
            try (PreparedStatement ps = setup.prepareStatement("SELECT (hashtext(?) & 63)::smallint")) {
                ps.setString(1, "same-key");
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    laneShard = rs.getShort(1);
                }
            }

            // Warm local shard lease cache for this node starting at laneShard while queue is empty
            assertThat(protocol.claimSingularSingleStatement(setup, topic, node, 1, laneShard, true)).isEmpty();

            List<PushResult> pushed = protocol.pushBatch(setup, topic, List.of(item("same-key"), item("same-key")));
            long t1 = pushed.get(0).taskId();
            long t2 = pushed.get(1).taskId();
            try (PreparedStatement ps = setup.prepareStatement("SELECT lane_shard FROM varde.run_queue WHERE task_id = ?")) {
                ps.setLong(1, t1);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getShort(1)).isEqualTo(laneShard);
                }
            }

            // txA holds FOR UPDATE on singular_shard (as a node of an older version does for a claim in a transaction)
            txA.setAutoCommit(false);
            try (PreparedStatement ps = txA.prepareStatement(
                "SELECT 1 FROM varde.singular_shard WHERE topic_id = ? AND lane_shard = ? FOR UPDATE")) {
                ps.setInt(1, topic);
                ps.setShort(2, laneShard);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                }
            }

            // connB runs the 1-RTT FOR SHARE owned-shard claim: Postgres takes its snapshot BEFORE
            // blocking on FOR SHARE OF ss, so its snapshot sees both t1 and t2 as state = 0 (ready).
            AtomicInteger connBPid = new AtomicInteger();
            CountDownLatch pidReady = new CountDownLatch(1);
            var staleResult = new java.util.concurrent.atomic.AtomicReference<List<ClaimedRow>>();
            var staleError = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            Thread tB = new Thread(() -> {
                try {
                    try (Statement st = connB.createStatement();
                         ResultSet rs = st.executeQuery("SELECT pg_backend_pid()")) {
                        rs.next();
                        connBPid.set(rs.getInt(1));
                    }
                    pidReady.countDown();
                    staleResult.set(protocol.claimSingularSingleStatement(connB, topic, node, 2, laneShard, true));
                } catch (Throwable t) {
                    staleError.set(t);
                    pidReady.countDown();
                }
            });
            tB.start();

            assertThat(pidReady.await(5, TimeUnit.SECONDS)).isTrue();
            // Wait deterministically until connB is blocked waiting for txA's lock on singular_shard
            awaitCondition(() -> countRows(
                "SELECT count(*) FROM pg_locks WHERE pid = " + connBPid.get() + " AND NOT granted") > 0);

            // txA activates t1 for the SAME node, bumping singular_shard.epoch, and commits
            exec(txA, "UPDATE varde.singular_shard SET epoch = epoch + 1 WHERE topic_id = " + topic
                + " AND lane_shard = " + laneShard);
            exec(txA, "UPDATE varde.run_queue SET state = 1, claims = 1, node_id = " + node + " WHERE task_id = " + t1);
            txA.commit();
            txA.setAutoCommit(true);

            tB.join(10_000);
            assertThat(tB.isAlive()).isFalse();
            assertThat(staleError.get()).isNull();

            // Without epoch fencing, connB would pass EPQ on (node_id, lease_until) and claim t2
            // from its stale snapshot, violating SINGULAR MUTEX. With epoch fencing, it claims 0.
            assertThat(staleResult.get()).isEmpty();
            assertThat(queueStateOf(setup, t1)).isEqualTo((short) 1);
            assertThat(queueStateOf(setup, t2)).isEqualTo((short) 0);

            // Recovery: once t1 completes, the node re-acquires the shard and claims t2 normally
            assertThat(protocol.completeBatch(setup, node, new long[] { t1 }, new int[] { 1 }))
                .isEqualTo(1);
            assertThat(protocol.claimSingularSingleStatement(setup, topic, node, 2, laneShard, true))
                .extracting(ClaimedRow::taskId)
                .containsExactly(t2);
        }
    }

    @Test
    void singularCompleteAndClaimInATransactionThrowsWhenOneTaskIsFenced() throws Exception {
        for (int retentionDays : new int[] { 0, 7 }) {
            PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
            try (Connection conn = ds.getConnection()) {
                assertThat(conn.getAutoCommit()).isTrue();
                int topic = protocol.ensureTopic(
                    conn,
                    "ac-tx-fence-singular-" + retentionDays,
                    TopicOptions.builder()
                        .ordering(Ordering.SINGULAR)
                        .succeededRetentionDays(retentionDays)
                        .build()
                );
                long node = protocol.registerNode(conn, "ac-tx-fence-node-" + retentionDays, Duration.ofSeconds(60));

                protocol.pushBatch(conn, topic, List.of(item("k1"), item("k2")));
                // Two keys, so maybe two shards and two claims
                List<ClaimedRow> active = new ArrayList<>(protocol.claim(conn, topic, node, 2, 0));
                if (active.size() < 2) {
                    active.addAll(protocol.claim(conn, topic, node, 2, 0));
                }
                assertThat(active).hasSize(2);
                long[] ids = active.stream().mapToLong(ClaimedRow::taskId).toArray();
                int[] claims = active.stream().mapToInt(ClaimedRow::claimToken).toArray();

                // Fence only the second task in the batch
                exec(conn, "UPDATE varde.run_queue SET claims = claims + 1 WHERE task_id = " + ids[1]);

                conn.setAutoCommit(false);
                try {
                    assertThatThrownBy(() -> protocol.completeAndClaim(conn, node, ids, claims, topic, 10))
                        .isInstanceOf(SQLException.class)
                        .extracting(e -> ((SQLException) e).getSQLState())
                        .isEqualTo(PostgresProtocol.SQLSTATE_FENCED);
                } finally {
                    conn.rollback();
                    conn.setAutoCommit(true);
                }

                assertThat(queueStateOf(conn, ids[0])).isEqualTo((short) 1);
                assertThat(queueStateOf(conn, ids[1])).isEqualTo((short) 1);
                assertThat(outcomeCount(conn, ids[0])).isZero();
                assertThat(outcomeCount(conn, ids[1])).isZero();
            }
        }
    }

    @Test
    void coalesceUpdateMovingCtidDoesNotDropTaskDuringSingularOwnedClaim() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection setup = ds.getConnection();
             Connection txA = ds.getConnection();
             Connection connB = ds.getConnection()) {
            int topic = protocol.ensureTopic(
                setup, "ac-ctid-move", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long node = protocol.registerNode(setup, "ac-ctid-node", Duration.ofSeconds(60));

            short laneShard;
            try (PreparedStatement ps = setup.prepareStatement("SELECT (hashtext(?) & 63)::smallint")) {
                ps.setString(1, "same-key");
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    laneShard = rs.getShort(1);
                }
            }

            // Warm local shard lease cache starting at laneShard while queue is empty
            assertThat(protocol.claimSingularSingleStatement(setup, topic, node, 1, laneShard, true)).isEmpty();

            long t1 = protocol.pushBatch(setup, topic, List.of(new EncodedPush(
                "same-key", "text", "v1".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                true, (short) 0, null, null, null, null, null
            ))).getFirst().taskId();
            try (PreparedStatement ps = setup.prepareStatement("SELECT lane_shard FROM varde.run_queue WHERE task_id = ?")) {
                ps.setLong(1, t1);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getShort(1)).isEqualTo(laneShard);
                }
            }

            // Hold FOR UPDATE on singular_shard (without changing epoch) while updating t1 via COALESCE (moving its ctid)
            txA.setAutoCommit(false);
            try (PreparedStatement ps = txA.prepareStatement(
                "SELECT 1 FROM varde.singular_shard WHERE topic_id = ? AND lane_shard = ? FOR UPDATE")) {
                ps.setInt(1, topic);
                ps.setShort(2, laneShard);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                }
            }

            AtomicInteger connBPid = new AtomicInteger();
            CountDownLatch pidReady = new CountDownLatch(1);
            var claimedRef = new java.util.concurrent.atomic.AtomicReference<List<ClaimedRow>>();
            var errRef = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            Thread tB = new Thread(() -> {
                try {
                    try (Statement st = connB.createStatement();
                         ResultSet rs = st.executeQuery("SELECT pg_backend_pid()")) {
                        rs.next();
                        connBPid.set(rs.getInt(1));
                    }
                    pidReady.countDown();
                    claimedRef.set(protocol.claimSingularSingleStatement(connB, topic, node, 2, laneShard, true));
                } catch (Throwable t) {
                    errRef.set(t);
                    pidReady.countDown();
                }
            });
            tB.start();

            assertThat(pidReady.await(5, TimeUnit.SECONDS)).isTrue();
            awaitCondition(() -> countRows(
                "SELECT count(*) FROM pg_locks WHERE pid = " + connBPid.get() + " AND NOT granted") > 0);

            // COALESCE update creates a new tuple version (new ctid) for t1 without changing singular_shard.epoch
            long coalescedId = protocol.pushBatch(txA, topic, List.of(new EncodedPush(
                "same-key", "text", "v2".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                true, (short) 0, null, null, null, null, null
            ))).getFirst().taskId();
            assertThat(coalescedId).isEqualTo(t1);
            txA.commit();
            txA.setAutoCommit(true);

            tB.join(10_000);
            assertThat(tB.isAlive()).isFalse();
            assertThat(errRef.get()).isNull();

            // Joining picked on q.task_id = heads.task_id still claims t1 even though its ctid moved
            assertThat(claimedRef.get()).hasSize(1);
            assertThat(claimedRef.get().getFirst().taskId()).isEqualTo(t1);
            assertThat(new String(claimedRef.get().getFirst().payload(), StandardCharsets.UTF_8)).isEqualTo("v2");
        }
    }

    @Test
    void concurrentCancelMovingCtidDoesNotLeaveCompletedTaskStuckInActiveState() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection setup = ds.getConnection();
             Connection txA = ds.getConnection();
             Connection connB = ds.getConnection()) {
            int topic = protocol.ensureTopic(
                setup, "ac-cancel-ctid", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long node = protocol.registerNode(setup, "ac-cancel-ctid-node", Duration.ofSeconds(60));

            List<PushResult> pushed = protocol.pushBatch(setup, topic, List.of(item("same-key"), item("same-key")));
            long t1 = pushed.get(0).taskId();
            long t2 = pushed.get(1).taskId();
            ClaimedRow active = protocol.claim(setup, topic, node, 1, 0).getFirst();
            assertThat(active.taskId()).isEqualTo(t1);

            // txA requests cancel on active t1 (creating a new tuple version / ctid) and holds the row lock
            txA.setAutoCommit(false);
            try (PreparedStatement ps = txA.prepareStatement(
                "UPDATE varde.run_queue SET cancel_requested_at = now() WHERE task_id = ?")) {
                ps.setLong(1, t1);
                assertThat(ps.executeUpdate()).isEqualTo(1);
            }

            AtomicInteger connBPid = new AtomicInteger();
            CountDownLatch pidReady = new CountDownLatch(1);
            var nextRef = new java.util.concurrent.atomic.AtomicReference<List<ClaimedRow>>();
            var errRef = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            Thread tB = new Thread(() -> {
                try {
                    try (Statement st = connB.createStatement();
                         ResultSet rs = st.executeQuery("SELECT pg_backend_pid()")) {
                        rs.next();
                        connBPid.set(rs.getInt(1));
                    }
                    pidReady.countDown();
                    nextRef.set(protocol.completeAndClaim(
                        connB, node, new long[] { t1 }, new int[] { active.claimToken() }, topic, 2));
                } catch (Throwable t) {
                    errRef.set(t);
                    pidReady.countDown();
                }
            });
            tB.start();

            assertThat(pidReady.await(5, TimeUnit.SECONDS)).isTrue();
            awaitCondition(() -> countRows(
                "SELECT count(*) FROM pg_locks WHERE pid = " + connBPid.get() + " AND NOT granted") > 0);

            txA.commit();
            txA.setAutoCommit(true);

            tB.join(10_000);
            assertThat(tB.isAlive()).isFalse();
            assertThat(errRef.get()).isNull();

            // Joining del on q.task_id (not stale ctid) deletes t1 and allows claiming t2
            assertThat(queueStateOf(setup, t1)).isNull();
            assertThat(nextRef.get()).isEmpty();
            assertThat(protocol.claim(setup, topic, node, 2, 0)).extracting(ClaimedRow::taskId).containsExactly(t2);
        }
    }

    @Test
    void inTransactionHotPathsRestoreCallerPlannerSettings() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            int topic = protocol.ensureTopic(conn, "ac-guc-singular", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long node = protocol.registerNode(conn, "ac-guc-node", Duration.ofSeconds(60));
            protocol.pushBatch(conn, topic, List.of(item("k1"), item("k2"), item("k3")));

            List<ClaimedRow> claimed = protocol.claim(conn, topic, node, 1, 0);
            assertThat(claimed).hasSize(1);
            List<ClaimedRow> next = protocol.claim(conn, topic, node, 1, 0);
            assertThat(next).hasSize(1);
            assertThat(plannerSettings(conn)).isEqualTo("auto/on");

            conn.setAutoCommit(false);
            try {
                // SINGULAR completeAndClaim inside a caller transaction must restore planner settings
                protocol.completeAndClaim(
                    conn, node,
                    new long[] {claimed.getFirst().taskId()},
                    new int[] {claimed.getFirst().claimToken()},
                    topic, 1
                );
                assertThat(plannerSettings(conn)).isEqualTo("auto/on");

                // failBatch inside a caller transaction must restore planner settings
                protocol.failBatch(
                    conn, node,
                    new long[] {next.getFirst().taskId()},
                    new int[] {next.getFirst().claimToken()},
                    new short[] {0},
                    new String[] {"boom"},
                    new Long[] {null}
                );
                assertThat(plannerSettings(conn)).isEqualTo("auto/on");
                conn.commit();
            } catch (Throwable t) {
                conn.rollback();
                throw t;
            } finally {
                conn.setAutoCommit(true);
            }
        }
    }

    private static String plannerSettings(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                 "SELECT current_setting('plan_cache_mode'), current_setting('enable_bitmapscan')")) {
            rs.next();
            return rs.getString(1) + "/" + rs.getString(2);
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static boolean isCompleteBatchSql(String sql) {
        return sql.contains("d.topic_id, d.identifier, ?, d.claims, d.failures");
    }

    private static boolean isLaterSql(String sql) {
        return sql.contains("UPDATE varde.run_queue q") && sql.contains("delay_us");
    }

    private static EncodedPush item(String ident) {
        return new EncodedPush(
            ident, "text", ident.getBytes(StandardCharsets.UTF_8), "{}", "{}",
            false, (short) 0, null, null, null, null, null
        );
    }

    private static void exec(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private static Short queueStateOf(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT state FROM varde.run_queue WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getShort(1) : null;
            }
        }
    }

    private static Short outcomeOf(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT outcome FROM varde.task_outcome WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getShort(1) : null;
            }
        }
    }

    private static int outcomeCount(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM varde.task_outcome WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private static int activeCount(Connection conn, int topic) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT count(*) FROM varde.run_queue WHERE topic_id = ? AND state = 1")) {
            ps.setInt(1, topic);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private static long countRows(String sql) {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void awaitCondition(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Condition not met within 15s");
            }
            Thread.sleep(10);
        }
    }

    /**
     * Records, per pooled connection, which prepared statements ran auto-committed and which ran inside an
     * explicit transaction that ended in {@code commit()}.
     */
    private static final class SqlLog {
        private static final Set<String> EXEC = Set.of("execute", "executeQuery", "executeUpdate", "executeLargeUpdate");

        private final List<String> autoCommitted = new CopyOnWriteArrayList<>();
        private final List<List<String>> committedTxs = new CopyOnWriteArrayList<>();
        private final List<String> allExecuted = new CopyOnWriteArrayList<>();

        void reset() {
            autoCommitted.clear();
            committedTxs.clear();
            allExecuted.clear();
        }

        List<String> autoCommitted() {
            return List.copyOf(autoCommitted);
        }

        List<List<String>> committedTxs() {
            return List.copyOf(committedTxs);
        }

        int commits() {
            return committedTxs.size();
        }

        List<String> allExecuted() {
            return List.copyOf(allExecuted);
        }

        DataSource wrap(DataSource delegate) {
            return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] { DataSource.class },
                (proxy, method, args) -> {
                    Object res = invoke(method, delegate, args);
                    if ("getConnection".equals(method.getName()) && res instanceof Connection conn) {
                        return wrapConnection(conn);
                    }
                    return res;
                }
            );
        }

        private Connection wrapConnection(Connection conn) throws SQLException {
            boolean[] auto = { conn.getAutoCommit() };
            List<String> pending = new ArrayList<>();
            return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] { Connection.class },
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "setAutoCommit" -> {
                            boolean next = (Boolean) args[0];
                            if (next && !auto[0] && !pending.isEmpty()) {
                                // JDBC commits an open transaction when switching to auto-commit
                                committedTxs.add(List.copyOf(pending));
                            }
                            pending.clear();
                            auto[0] = next;
                        }
                        case "commit" -> {
                            committedTxs.add(List.copyOf(pending));
                            pending.clear();
                        }
                        case "rollback" -> pending.clear();
                        default -> { }
                    }
                    Object res = invoke(method, conn, args);
                    if ("prepareStatement".equals(method.getName()) && args != null && args[0] instanceof String sql
                        && res instanceof PreparedStatement ps) {
                        return Proxy.newProxyInstance(
                            PreparedStatement.class.getClassLoader(),
                            new Class<?>[] { PreparedStatement.class },
                            (psProxy, psMethod, psArgs) -> {
                                Object out = invoke(psMethod, ps, psArgs);
                                if (EXEC.contains(psMethod.getName())) {
                                    allExecuted.add(sql);
                                    if (auto[0]) {
                                        autoCommitted.add(sql);
                                    } else {
                                        pending.add(sql);
                                    }
                                }
                                return out;
                            }
                        );
                    }
                    return res;
                }
            );
        }

        private static Object invoke(java.lang.reflect.Method m, Object target, Object[] args) throws Throwable {
            try {
                return m.invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }
    }
}
