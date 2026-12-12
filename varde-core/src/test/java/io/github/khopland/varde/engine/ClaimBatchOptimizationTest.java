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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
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
 * Verifies RTT budgets, forced-generic query plans of the actual hot-path CTEs, and edge cases for
 * batched {@code SINGULAR} claiming and 1-RTT {@code FIFO} {@code claim}/{@code completeAndClaim}.
 */
class ClaimBatchOptimizationTest {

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
    void actualHotPathSqlUsesPartialIndexesAndNoSeqScanUnderForceGenericPlan() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            short fifoTopic = protocol.ensureTopic(conn, "opt-plan-fifo", TopicOptions.builder().ordering(Ordering.FIFO).build());
            short singularTopic = protocol.ensureTopic(conn, "opt-plan-singular",
                TopicOptions.builder().ordering(Ordering.SINGULAR).blockLaneOnDeadLetter(true).build());
            long nodeId = protocol.registerNode(conn, "opt-plan-node", Duration.ofSeconds(60));

            try (Statement st = conn.createStatement()) {
                st.execute("""
                    INSERT INTO varde.task_body (id, created_at, topic_id, identifier, content_type, payload)
                    SELECT nextval('varde.task_id_seq'), now(), %d, 'f-' || g, 'text', '\\x616263'::bytea
                    FROM generate_series(1, 1000) g
                    """.formatted(fifoTopic));
                st.execute("""
                    INSERT INTO varde.run_queue (task_id, created_at, topic_id, lane_shard, identifier, state, run_at)
                    SELECT id, created_at, topic_id, NULL, identifier, 0, created_at
                    FROM varde.task_body WHERE topic_id = %d
                    """.formatted(fifoTopic));

                st.execute("""
                    INSERT INTO varde.task_body (id, created_at, topic_id, identifier, content_type, payload)
                    SELECT nextval('varde.task_id_seq'), now(), %d, 's-' || (g %% 100), 'text', '\\x616263'::bytea
                    FROM generate_series(1, 1000) g
                    """.formatted(singularTopic));
                st.execute("""
                    INSERT INTO varde.run_queue (task_id, created_at, topic_id, lane_shard, identifier, state, run_at)
                    SELECT id, created_at, topic_id, (hashtext(identifier) & 63)::smallint, identifier, 0, created_at
                    FROM varde.task_body WHERE topic_id = %d
                    """.formatted(singularTopic));

                st.execute("""
                    UPDATE varde.run_queue SET state = 1, node_id = %d, claims = 1
                    WHERE task_id IN (SELECT task_id FROM varde.run_queue WHERE topic_id = %d LIMIT 20)
                    """.formatted(nodeId, singularTopic));
                st.execute("""
                    UPDATE varde.run_queue SET state = 2, claims = 1, run_at = now() + interval '1 hour'
                    WHERE task_id IN (SELECT task_id FROM varde.run_queue WHERE topic_id = %d AND state = 0 LIMIT 5)
                    """.formatted(singularTopic));
                st.execute("""
                    UPDATE varde.run_queue SET cancel_requested_at = now()
                    WHERE task_id IN (SELECT task_id FROM varde.run_queue WHERE topic_id = %d AND state = 0 LIMIT 5)
                    """.formatted(fifoTopic));
                st.execute("ANALYZE varde.run_queue");
                st.execute("ANALYZE varde.task_body");
                st.execute("SET plan_cache_mode = 'force_generic_plan'");
            }

            conn.setAutoCommit(false);
            try {
                // 1) Fused 1-RTT FIFO claim
                String fifoClaimPlan;
                try (PreparedStatement ps = conn.prepareStatement("EXPLAIN (COSTS OFF) " + TaskClaimer.SQL_CLAIM_FIFO_WITH_CONTEXT)) {
                    ps.setLong(1, 0L);
                    ps.setLong(2, nodeId);
                    ps.setLong(3, 0L);
                    ps.setShort(4, fifoTopic);
                    ps.setShort(5, fifoTopic);
                    ps.setInt(6, 50);
                    ps.setShort(7, fifoTopic);
                    ps.setInt(8, 50);
                    ps.setLong(9, nodeId);
                    fifoClaimPlan = readPlan(ps);
                }
                assertThat(fifoClaimPlan)
                    .contains("run_queue_fifo_ready_idx")
                    .contains("run_queue_cancel_ready_idx")
                    .contains("Tid Scan on run_queue")
                    .doesNotContain("Seq Scan on run_queue");

                // 2) Fused 1-RTT FIFO completeAndClaim (gated, auto-commit safe): checked under both custom and
                // generic plans. The gate's FOR UPDATE lock and the gated DELETE must seek this node's active rows
                // via run_queue_active_node_idx, and the claim must keep the Tid Scan on
                // ctid = ANY(ARRAY(SELECT tid FROM picked)).
                for (String mode : List.of("force_custom_plan", "force_generic_plan")) {
                    try (Statement st = conn.createStatement()) {
                        st.execute("SET plan_cache_mode = '" + mode + "'");
                    }
                    String fifoE1Plan;
                    try (PreparedStatement ps = conn.prepareStatement("EXPLAIN (COSTS OFF) " + TaskCompleter.SQL_COMPLETE_AND_CLAIM_FIFO)) {
                        bindCompleteAndClaimFifo(ps, conn, nodeId, fifoTopic, new Long[] { 1L, 2L }, new Integer[] { 1, 1 }, 2, 50);
                        fifoE1Plan = readPlan(ps);
                    }
                    assertThat(fifoE1Plan)
                        .as("E1 plan under %s", mode)
                        .contains("CTE locked\n    ->  LockRows")
                        .contains("run_queue_active_node_idx")
                        .contains("One-Time Filter")
                        .contains("run_queue_fifo_ready_idx")
                        .contains("run_queue_cancel_ready_idx")
                        .contains("Tid Scan on run_queue")
                        .doesNotContain("Seq Scan on run_queue");
                }
                try (Statement st = conn.createStatement()) {
                    st.execute("SET plan_cache_mode = 'force_generic_plan'");
                }

                // 3) SINGULAR Statement 1 (context + shard discovery + advisory lock)
                String singularLockPlan;
                try (PreparedStatement ps = conn.prepareStatement("EXPLAIN (COSTS OFF) " + TaskClaimer.SQL_LOCK_SHARDS_WITH_CONTEXT)) {
                    ps.setLong(1, 0L);
                    ps.setLong(2, nodeId);
                    ps.setLong(3, 0L);
                    ps.setShort(4, singularTopic);
                    ps.setInt(5, 0);
                    ps.setShort(6, singularTopic);
                    ps.setInt(7, TaskClaimer.topicLockBase(singularTopic));
                    ps.setInt(8, 10);
                    singularLockPlan = readPlan(ps);
                }
                assertThat(singularLockPlan)
                    .contains("run_queue_shard_ready_idx")
                    .doesNotContain("run_queue_fifo_ready_idx")
                    .doesNotContain("run_queue_topic_state_id_idx")
                    .doesNotContain("Seq Scan on run_queue");

                // 4) SINGULAR completeAndClaim Statement 1
                String singularCompleteLockPlan;
                try (PreparedStatement ps = conn.prepareStatement(
                        "EXPLAIN (COSTS OFF) " + TaskCompleter.SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR)) {
                    ps.setLong(1, 0L);
                    ps.setLong(2, nodeId);
                    ps.setLong(3, 0L);
                    ps.setShort(4, singularTopic);
                    ps.setArray(5, conn.createArrayOf("bigint", new Long[] { 1L }));
                    ps.setArray(6, conn.createArrayOf("int4", new Integer[] { 1 }));
                    ps.setLong(7, nodeId);
                    ps.setInt(8, 1);
                    ps.setInt(9, 0);
                    ps.setShort(10, singularTopic);
                    ps.setInt(11, TaskClaimer.topicLockBase(singularTopic));
                    ps.setInt(12, 10);
                    singularCompleteLockPlan = readPlan(ps);
                }
                assertThat(singularCompleteLockPlan)
                    .contains("run_queue_shard_ready_idx")
                    .doesNotContain("run_queue_topic_state_id_idx")
                    .doesNotContain("Seq Scan on run_queue");

                // 5) SINGULAR Statement 2 (batched candidates + heads + lock + activate + body join)
                String singularBatchPlan;
                try (PreparedStatement ps = conn.prepareStatement("EXPLAIN (COSTS OFF) " + TaskClaimer.SQL_CLAIM_SINGULAR_BATCH_NO_DL)) {
                    var shards = conn.createArrayOf("smallint", new Short[] { 0, 1, 2, 3, 4 });
                    ps.setShort(1, singularTopic);
                    ps.setArray(2, shards);
                    ps.setShort(3, singularTopic);
                    ps.setArray(4, shards);
                    ps.setShort(5, singularTopic);
                    ps.setShort(6, singularTopic);
                    ps.setInt(7, 10);
                    ps.setShort(8, singularTopic);
                    ps.setInt(9, 10);
                    ps.setTimestamp(10, Timestamp.from(Instant.now()));
                    ps.setLong(11, nodeId);
                    ps.setInt(12, 10);
                    singularBatchPlan = readPlan(ps);
                }
                assertThat(singularBatchPlan)
                    .contains("run_queue_shard_ready_idx")
                    .contains("run_queue_active_ident_idx")
                    .contains("run_queue_lane_wait_idx")
                    .contains("Tid Scan on run_queue")
                    .doesNotContain("Seq Scan on run_queue");

                String singularBatchDlPlan;
                try (PreparedStatement ps = conn.prepareStatement("EXPLAIN (COSTS OFF) " + TaskClaimer.SQL_CLAIM_SINGULAR_BATCH_WITH_DL)) {
                    var shards = conn.createArrayOf("smallint", new Short[] { 0, 1, 2, 3, 4 });
                    ps.setShort(1, singularTopic);
                    ps.setArray(2, shards);
                    ps.setShort(3, singularTopic);
                    ps.setArray(4, shards);
                    ps.setShort(5, singularTopic);
                    ps.setShort(6, singularTopic);
                    ps.setShort(7, singularTopic);
                    ps.setInt(8, 10);
                    ps.setShort(9, singularTopic);
                    ps.setInt(10, 10);
                    ps.setTimestamp(11, Timestamp.from(Instant.now()));
                    ps.setLong(12, nodeId);
                    ps.setInt(13, 10);
                    singularBatchDlPlan = readPlan(ps);
                }
                assertThat(singularBatchDlPlan)
                    .contains("run_queue_shard_ready_idx")
                    .contains("run_queue_active_ident_idx")
                    .contains("run_queue_lane_wait_idx")
                    .doesNotContain("Seq Scan on run_queue");
            } finally {
                conn.rollback();
            }
        }
    }

    @Test
    void jdbcRttBudgetsForFifoAndSingularClaimAndCompleteAndClaim() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection raw = ds.getConnection()) {
            short fifoTopic = protocol.ensureTopic(raw, "rtt-fifo", TopicOptions.builder().ordering(Ordering.FIFO).build());
            short singularTopic = protocol.ensureTopic(raw, "rtt-singular", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long nodeId = protocol.registerNode(raw, "rtt-node", Duration.ofSeconds(60));

            List<EncodedPush> fifoPushes = new ArrayList<>();
            List<EncodedPush> singularPushes = new ArrayList<>();
            for (int i = 0; i < 40; i++) {
                fifoPushes.add(pushItem("f-" + i, (short) 0));
                singularPushes.add(pushItem("s-" + i, (short) 0));
            }
            protocol.pushBatch(raw, fifoTopic, fifoPushes);
            protocol.pushBatch(raw, singularTopic, singularPushes);

            AtomicInteger rtts = new AtomicInteger();
            Connection counting = countingConnection(raw, rtts);

            // FIFO claim: 1 RTT
            rtts.set(0);
            List<ClaimedRow> fifo1 = protocol.claim(counting, fifoTopic, nodeId, 10, 0);
            assertThat(fifo1).hasSize(10);
            assertThat(rtts.get()).isEqualTo(1);

            // FIFO completeAndClaim (E1): 1 RTT
            rtts.set(0);
            List<ClaimedRow> fifo2 = protocol.completeAndClaim(
                counting, nodeId,
                fifo1.stream().mapToLong(ClaimedRow::taskId).toArray(),
                fifo1.stream().mapToInt(ClaimedRow::claimToken).toArray(),
                fifoTopic, 10, 0
            );
            assertThat(fifo2).hasSize(10);
            assertThat(rtts.get()).isEqualTo(1);

            // Warm SINGULAR hint with 1st claim, then assert steady-state 2 RTTs for 10 tasks across multiple shards
            List<ClaimedRow> warm = protocol.claim(raw, singularTopic, nodeId, 1, 0);
            assertThat(warm).hasSize(1);

            rtts.set(0);
            List<ClaimedRow> sing1 = protocol.claim(counting, singularTopic, nodeId, 10, 0);
            assertThat(sing1).hasSize(10);
            assertThat(rtts.get()).isEqualTo(2);

            // SINGULAR completeAndClaim: 2 RTTs
            rtts.set(0);
            List<ClaimedRow> sing2 = protocol.completeAndClaim(
                counting, nodeId,
                sing1.stream().mapToLong(ClaimedRow::taskId).toArray(),
                sing1.stream().mapToInt(ClaimedRow::claimToken).toArray(),
                singularTopic, 10, 17
            );
            assertThat(sing2).hasSize(10);
            assertThat(rtts.get()).isEqualTo(2);
        }
    }

    @Test
    void singularCancelRequestedHeadsUnblockNextTaskAndPreserveTrailingCancels() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            short topic = protocol.ensureTopic(conn, "opt-sing-cancel-head", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long node = protocol.registerNode(conn, "cancel-node", Duration.ofSeconds(60));

            // Push 5 tasks for the same key "k-chain": c1 (cancel), c2 (cancel), t3 (normal), c4 (cancel behind t3), t5 (normal)
            List<Long> ids = protocol.pushBatch(conn, topic, List.of(
                pushItem("k-chain", (short) 0),
                pushItem("k-chain", (short) 0),
                pushItem("k-chain", (short) 0),
                pushItem("k-chain", (short) 0),
                pushItem("k-chain", (short) 0)
            )).stream().map(r -> r.taskId()).toList();
            long c1 = ids.get(0);
            long c2 = ids.get(1);
            long t3 = ids.get(2);
            long c4 = ids.get(3);
            long t5 = ids.get(4);

            // Mark c1, c2, and c4 as cancel_requested while ready (simulating requeued cancel-requested tasks)
            try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE varde.run_queue SET cancel_requested_at = now() WHERE task_id = ANY(?)")) {
                ps.setArray(1, conn.createArrayOf("bigint", new Long[] { c1, c2, c4 }));
                assertThat(ps.executeUpdate()).isEqualTo(3);
            }

            // Single claim must drain c1 & c2, activate t3, and leave c4 & t5 untouched in run_queue!
            List<ClaimedRow> claimed = protocol.claim(conn, topic, node, 10, 0);
            assertThat(claimed).extracting(ClaimedRow::taskId).containsExactly(t3);
            assertThat(outcomeOf(conn, c1)).isEqualTo((short) 2);
            assertThat(outcomeOf(conn, c2)).isEqualTo((short) 2);
            assertThat(outcomeOf(conn, c4)).isNull();
            assertThat(queueStateOf(conn, c4)).isEqualTo((short) 0);
            assertThat(queueStateOf(conn, t5)).isEqualTo((short) 0);

            // Completing t3 via completeAndClaim must drain c4 and immediately activate t5!
            List<ClaimedRow> next = protocol.completeAndClaim(
                conn, node, new long[] { t3 }, new int[] { claimed.getFirst().claimToken() }, topic, 10, 0);
            assertThat(next).extracting(ClaimedRow::taskId).containsExactly(t5);
            assertThat(outcomeOf(conn, c4)).isEqualTo((short) 2);
        }
    }

    @Test
    void lockedCancelRequestedHeadBlocksSubsequentTaskForSameKey() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection();
             Connection locker = ds.getConnection()) {
            short topic = protocol.ensureTopic(conn, "opt-locked-cancel", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long node = protocol.registerNode(conn, "lock-cancel-node", Duration.ofSeconds(60));

            List<Long> ids = protocol.pushBatch(conn, topic, List.of(
                pushItem("k-lock", (short) 0),
                pushItem("k-lock", (short) 0),
                pushItem("k-other", (short) 0)
            )).stream().map(r -> r.taskId()).toList();
            long c1 = ids.get(0);
            long t2 = ids.get(1);
            long other = ids.get(2);

            try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE varde.run_queue SET cancel_requested_at = now() WHERE task_id = ?")) {
                ps.setLong(1, c1);
                ps.executeUpdate();
            }

            // Hold a row lock on c1 in another open transaction
            locker.setAutoCommit(false);
            try (PreparedStatement ps = locker.prepareStatement(
                    "SELECT 1 FROM varde.run_queue WHERE task_id = ? FOR UPDATE")) {
                ps.setLong(1, c1);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                }
            }

            // Claim must skip c1 AND must NOT activate t2, while still claiming unrelated k-other!
            List<ClaimedRow> claimed = protocol.claim(conn, topic, node, 10, 0);
            assertThat(claimed).extracting(ClaimedRow::taskId).containsExactly(other);
            assertThat(queueStateOf(conn, c1)).isEqualTo((short) 0);
            assertThat(queueStateOf(conn, t2)).isEqualTo((short) 0);

            locker.rollback();

            // Once unlocked, c1 is drained and t2 is activated
            List<ClaimedRow> afterUnlock = protocol.claim(conn, topic, node, 10, 0);
            assertThat(afterUnlock).extracting(ClaimedRow::taskId).containsExactly(t2);
            assertThat(outcomeOf(conn, c1)).isEqualTo((short) 2);
        }
    }

    @Test
    void multipleTasksSameIdentifierAndSameShardActivateOnlyOneHeadPerKey() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            short topic = protocol.ensureTopic(conn, "opt-same-shard", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long node = protocol.registerNode(conn, "same-shard-node", Duration.ofSeconds(60));

            // Find two distinct keys that map to the same shard
            String keyA = "same-a";
            String keyB = findKeyInSameShard(conn, keyA);

            List<Long> ids = protocol.pushBatch(conn, topic, List.of(
                pushItem(keyA, (short) 0),
                pushItem(keyA, (short) 1), // higher priority -> must win for keyA
                pushItem(keyB, (short) 0),
                pushItem(keyB, (short) 0)
            )).stream().map(r -> r.taskId()).toList();

            List<ClaimedRow> claimed = protocol.claim(conn, topic, node, 10, 0);
            assertThat(claimed).extracting(ClaimedRow::taskId).containsExactlyInAnyOrder(ids.get(1), ids.get(2));
            assertThat(queueStateOf(conn, ids.get(0))).isEqualTo((short) 0);
            assertThat(queueStateOf(conn, ids.get(3))).isEqualTo((short) 0);
        }
    }

    @Test
    void blockLaneOnDeadLetterAndPausedCompleteAndClaimAndFencedRollback() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            short dlTopic = protocol.ensureTopic(conn, "opt-dl-block",
                TopicOptions.builder()
                    .ordering(Ordering.SINGULAR)
                    .blockLaneOnDeadLetter(true)
                    .retryPolicy(RetryPolicy.none())
                    .build());
            short fifoTopic = protocol.ensureTopic(conn, "opt-fence-fifo", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long node = protocol.registerNode(conn, "edge-node", Duration.ofSeconds(60));

            // 1) blockLaneOnDeadLetter blocks remaining tasks for that identifier while other keys still run
            List<Long> dlIds = protocol.pushBatch(conn, dlTopic, List.of(
                pushItem("blocked-k", (short) 0),
                pushItem("blocked-k", (short) 0),
                pushItem("free-k", (short) 0)
            )).stream().map(r -> r.taskId()).toList();

            List<ClaimedRow> first = protocol.claim(conn, dlTopic, node, 10, 0);
            assertThat(first).extracting(ClaimedRow::taskId).containsExactlyInAnyOrder(dlIds.get(0), dlIds.get(2));

            // Dead-letter blocked-k#0, complete free-k#2
            protocol.failBatch(conn, node, new long[] { dlIds.get(0) }, new int[] { 1 },
                new short[] { 2 }, new String[] { "poison" }, new Long[] { null });
            protocol.completeBatch(conn, node, new long[] { dlIds.get(2) }, new int[] { 1 });

            // blocked-k#1 must remain blocked by the dead letter
            assertThat(protocol.claim(conn, dlTopic, node, 10, 0)).isEmpty();

            // 2) Paused topic: completeAndClaim completes done task, claims nothing
            long free2 = protocol.pushBatch(conn, dlTopic, List.of(pushItem("free-2", (short) 0))).getFirst().taskId();
            long free3 = protocol.pushBatch(conn, dlTopic, List.of(pushItem("free-3", (short) 0))).getFirst().taskId();
            List<ClaimedRow> claimedFree2 = protocol.claim(conn, dlTopic, node, 1, 0);
            assertThat(claimedFree2).hasSize(1);
            long claimedId = claimedFree2.getFirst().taskId();
            long otherFree = claimedId == free2 ? free3 : free2;

            protocol.pauseTopic(conn, dlTopic);
            List<ClaimedRow> pausedRes = protocol.completeAndClaim(
                conn, node, new long[] { claimedId }, new int[] { 1 }, dlTopic, 10, 0);
            assertThat(pausedRes).isEmpty();
            assertThat(outcomeOf(conn, claimedId)).isEqualTo((short) 1);
            assertThat(queueStateOf(conn, otherFree)).isEqualTo((short) 0);
            protocol.resumeTopic(conn, dlTopic);

            // 3) Fenced partial-match completeAndClaim (1 valid + 1 stale) on both FIFO and SINGULAR:
            // must throw P0409, claim nothing, drain no cancel-requested rows, and roll back cleanly.
            List<Long> fIds = protocol.pushBatch(conn, fifoTopic, List.of(
                pushItem("f1", (short) 0),
                pushItem("f2", (short) 0),
                pushItem("f3", (short) 0),
                pushItem("f4-cancel", (short) 0)
            )).stream().map(r -> r.taskId()).toList();
            try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE varde.run_queue SET cancel_requested_at = now() WHERE task_id = ?")) {
                ps.setLong(1, fIds.get(3));
                ps.executeUpdate();
            }
            List<ClaimedRow> fActive = protocol.claim(conn, fifoTopic, node, 2, 0);
            assertThat(fActive).hasSize(2);
            // Re-push a cancel-requested task so we can verify fenced completeAndClaim does not drain it
            long fCancel = protocol.pushBatch(conn, fifoTopic, List.of(pushItem("f5-cancel", (short) 0))).getFirst().taskId();
            try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE varde.run_queue SET cancel_requested_at = now() WHERE task_id = ?")) {
                ps.setLong(1, fCancel);
                ps.executeUpdate();
            }

            conn.setAutoCommit(false);
            assertThatThrownBy(() -> protocol.completeAndClaim(
                conn, node,
                new long[] { fActive.get(0).taskId(), fActive.get(1).taskId() },
                new int[] { fActive.get(0).claimToken(), 999 },
                fifoTopic, 10, 0
            )).isInstanceOf(SQLException.class)
              .extracting(e -> ((SQLException) e).getSQLState())
              .isEqualTo(PostgresProtocol.SQLSTATE_FENCED);
            conn.rollback();
            conn.setAutoCommit(true);

            // Both active tasks still active, f3 still ready, fCancel still ready (not drained!)
            assertThat(queueStateOf(conn, fActive.get(0).taskId())).isEqualTo((short) 1);
            assertThat(queueStateOf(conn, fActive.get(1).taskId())).isEqualTo((short) 1);
            assertThat(queueStateOf(conn, fIds.get(2))).isEqualTo((short) 0);
            assertThat(queueStateOf(conn, fCancel)).isEqualTo((short) 0);

            // Same fenced check for SINGULAR completeAndClaim
            List<ClaimedRow> sActive = protocol.claim(conn, dlTopic, node, 1, 0);
            assertThat(sActive).extracting(ClaimedRow::taskId).containsExactly(otherFree);
            long sReady = protocol.pushBatch(conn, dlTopic, List.of(pushItem("free-4", (short) 0))).getFirst().taskId();

            conn.setAutoCommit(false);
            assertThatThrownBy(() -> protocol.completeAndClaim(
                conn, node,
                new long[] { otherFree },
                new int[] { 777 },
                dlTopic, 10, 0
            )).isInstanceOf(SQLException.class)
              .extracting(e -> ((SQLException) e).getSQLState())
              .isEqualTo(PostgresProtocol.SQLSTATE_FENCED);
            conn.rollback();
            conn.setAutoCommit(true);

            assertThat(queueStateOf(conn, otherFree)).isEqualTo((short) 1);
            assertThat(queueStateOf(conn, sReady)).isEqualTo((short) 0);
        }
    }

    @Test
    void orderingSwitchSelfHealsHintAcrossClaimAndCompleteAndClaim() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            short topic = protocol.ensureTopic(conn, "opt-switch", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long node = protocol.registerNode(conn, "switch-node", Duration.ofSeconds(60));

            long t1 = protocol.pushBatch(conn, topic, List.of(pushItem("k1", (short) 0))).getFirst().taskId();
            long t2 = protocol.pushBatch(conn, topic, List.of(pushItem("k2", (short) 0))).getFirst().taskId();

            // Warm FIFO hint
            List<ClaimedRow> c1 = protocol.claim(conn, topic, node, 1, 0);
            assertThat(c1).extracting(ClaimedRow::taskId).containsExactly(t1);

            // Switch FIFO -> SINGULAR while hint still says FIFO, then call completeAndClaim
            protocol.ensureTopic(conn, "opt-switch", TopicOptions.builder().ordering(Ordering.SINGULAR).settingsVersion(1).build());
            List<ClaimedRow> c2 = protocol.completeAndClaim(
                conn, node, new long[] { t1 }, new int[] { 1 }, topic, 5, 0);
            assertThat(c2).extracting(ClaimedRow::taskId).containsExactly(t2);

            // Switch SINGULAR -> FIFO while hint now says SINGULAR, then call completeAndClaim
            long t3 = protocol.pushBatch(conn, topic, List.of(pushItem("k3", (short) 0))).getFirst().taskId();
            protocol.ensureTopic(conn, "opt-switch", TopicOptions.builder().ordering(Ordering.FIFO).settingsVersion(2).build());
            List<ClaimedRow> c3 = protocol.completeAndClaim(
                conn, node, new long[] { t2 }, new int[] { 1 }, topic, 5, 0);
            assertThat(c3).extracting(ClaimedRow::taskId).containsExactly(t3);
        }
    }

    private static EncodedPush pushItem(String ident, short priority) {
        return new EncodedPush(
            ident, "text", ident.getBytes(StandardCharsets.UTF_8), "{}", "{}",
            false, priority, null, null, null, null, null
        );
    }

    static void bindCompleteAndClaimFifo(
        PreparedStatement ps,
        Connection conn,
        long nodeId,
        short topic,
        Long[] ids,
        Integer[] claims,
        long expected,
        int limit
    ) throws SQLException {
        ps.setLong(1, 0L);
        ps.setLong(2, nodeId);
        ps.setLong(3, 0L);
        ps.setShort(4, topic);
        ps.setArray(5, conn.createArrayOf("bigint", ids));
        ps.setArray(6, conn.createArrayOf("int4", claims));
        ps.setLong(7, nodeId);
        ps.setLong(8, expected);
        ps.setLong(9, nodeId);
        ps.setShort(10, topic);
        ps.setInt(11, limit);
        ps.setShort(12, topic);
        ps.setInt(13, limit);
        ps.setLong(14, nodeId);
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

    private static String findKeyInSameShard(Connection conn, String referenceKey) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
            SELECT 'same-b-' || g
            FROM generate_series(1, 10000) g
            WHERE (hashtext('same-b-' || g) & 63) = (hashtext(?) & 63)
            LIMIT 1
            """)) {
            ps.setString(1, referenceKey);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getString(1);
            }
        }
    }

    /** Wraps a JDBC {@link Connection} to count {@link PreparedStatement#executeQuery}/{@code executeUpdate}/{@code execute} RTTs. */
    private static Connection countingConnection(Connection delegate, AtomicInteger counter) {
        Set<String> execMethods = new HashSet<>(List.of("execute", "executeQuery", "executeUpdate", "executeLargeUpdate"));
        return (Connection) Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] { Connection.class },
            (proxy, method, args) -> {
                Object res = method.invoke(delegate, args);
                if ("prepareStatement".equals(method.getName()) && res instanceof PreparedStatement ps) {
                    return Proxy.newProxyInstance(
                        PreparedStatement.class.getClassLoader(),
                        new Class<?>[] { PreparedStatement.class },
                        (psProxy, psMethod, psArgs) -> {
                            if (execMethods.contains(psMethod.getName())) {
                                counter.incrementAndGet();
                            }
                            return psMethod.invoke(ps, psArgs);
                        }
                    );
                }
                return res;
            }
        );
    }
}
