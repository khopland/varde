package io.github.khopland.varde.engine;

import java.lang.reflect.InvocationTargetException;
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
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;
import io.github.khopland.varde.engine.PostgresProtocol.EncodedPush;
import io.github.khopland.varde.engine.PostgresProtocol.HousekeepResult;
import io.github.khopland.varde.engine.PostgresProtocol.ProgressUpdate;
import io.github.khopland.varde.engine.PostgresProtocol.TickResult;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * RTT budgets, edge cases and forced-generic plans of the fused background statements: the 1-RTT
 * {@code nodeTick} heartbeat and the 1-RTT (healthy) / 2-RTT (dead-node requeue) {@code promoteAndExpire}.
 */
class BackgroundFusionTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;
    private static final PostgresProtocol PROTOCOL = PostgresProtocol.create(() -> Duration.ZERO);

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

    /** Housekeeping is global, so every test starts from an empty queue and node table. */
    @BeforeEach
    void cleanTables() throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("TRUNCATE varde.run_queue, varde.node, varde.dead_letter, varde.task_outcome, varde.task_body");
        }
    }

    // -----------------------------------------------------------------------
    // nodeTick
    // -----------------------------------------------------------------------

    @Test
    void tickIsOneRttWithAndWithoutProgressAndReportsActiveTasksAndCancelFlags() throws Exception {
        try (Connection raw = ds.getConnection()) {
            raw.setAutoCommit(true);
            short topic = PROTOCOL.ensureTopic(raw, "tick-fifo", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long nodeId = PROTOCOL.registerNode(raw, "tick-node", Duration.ofSeconds(30));
            long otherNode = PROTOCOL.registerNode(raw, "tick-other", Duration.ofSeconds(30));
            push(raw, topic, "a", "b", "c", "d");
            List<ClaimedRow> mine = PROTOCOL.claim(raw, topic, nodeId, 3, 0);
            List<ClaimedRow> theirs = PROTOCOL.claim(raw, topic, otherNode, 1, 0);
            assertThat(mine).hasSize(3);
            assertThat(theirs).hasSize(1);
            long cancelledId = mine.get(1).taskId();
            exec(raw, "UPDATE varde.run_queue SET cancel_requested_at = now() WHERE task_id = " + cancelledId);
            exec(raw, "UPDATE varde.run_queue SET cancel_requested_at = now() WHERE task_id = " + theirs.getFirst().taskId());

            AtomicInteger rtts = new AtomicInteger();
            Connection counting = countingConnection(raw, rtts, null);

            // No progress: 1 RTT
            TickResult t1 = PROTOCOL.nodeTick(counting, nodeId, Duration.ofSeconds(30), List.of());
            assertThat(rtts.get()).isEqualTo(1);
            assertThat(t1.alive()).isTrue();
            assertThat(t1.cancelRequestedIds()).containsExactly(cancelledId);
            assertThat(activePairs(t1)).containsExactlyInAnyOrderElementsOf(
                mine.stream().map(r -> r.taskId() + ":" + r.claimToken()).toList());
            assertThat(nodeExpiresAt(raw, nodeId)).isEqualTo(t1.serverNow().plusSeconds(30));

            // With progress: still 1 RTT. A stale claim token and another node's task are fenced out.
            ClaimedRow p0 = mine.get(0);
            ClaimedRow p2 = mine.get(2);
            ClaimedRow foreign = theirs.getFirst();
            rtts.set(0);
            TickResult t2 = PROTOCOL.nodeTick(counting, nodeId, Duration.ofSeconds(45), List.of(
                new ProgressUpdate(p0.taskId(), p0.claimToken(), 42, "halfway"),
                new ProgressUpdate(p2.taskId(), p2.claimToken() + 7, 99, "stale"),
                new ProgressUpdate(foreign.taskId(), foreign.claimToken(), 77, "not mine")
            ));
            assertThat(rtts.get()).isEqualTo(1);
            assertThat(t2.alive()).isTrue();
            assertThat(t2.activeTaskIds()).hasSize(3);
            assertThat(t2.cancelRequestedIds()).containsExactly(cancelledId);
            assertThat(nodeExpiresAt(raw, nodeId)).isEqualTo(t2.serverNow().plusSeconds(45));

            // autoCommit: visible from another session right away
            try (Connection other = ds.getConnection()) {
                assertThat(progress(other, p0.taskId())).isEqualTo("42|halfway|" + t2.serverNow());
                assertThat(progress(other, p2.taskId())).isEqualTo("null|null|null");
                assertThat(progress(other, foreign.taskId())).isEqualTo("null|null|null");
            }

            // A node with nothing active: alive with an empty set
            long idle = PROTOCOL.registerNode(raw, "tick-idle", Duration.ofSeconds(30));
            rtts.set(0);
            TickResult t3 = PROTOCOL.nodeTick(counting, idle, Duration.ofSeconds(30), List.of());
            assertThat(rtts.get()).isEqualTo(1);
            assertThat(t3.alive()).isTrue();
            assertThat(t3.activeTaskIds()).isEmpty();
            assertThat(t3.cancelRequestedIds()).isEmpty();
        }
    }

    @Test
    void expiredOrStoppedNodeTickIsFencedFlushesNoProgressAndSeesNoActiveTasks() throws Exception {
        try (Connection raw = ds.getConnection()) {
            raw.setAutoCommit(true);
            short topic = PROTOCOL.ensureTopic(raw, "tick-fenced", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long expired = PROTOCOL.registerNode(raw, "tick-expired", Duration.ofSeconds(30));
            long stopped = PROTOCOL.registerNode(raw, "tick-stopped", Duration.ofSeconds(30));
            push(raw, topic, "x", "y");
            ClaimedRow ex = PROTOCOL.claim(raw, topic, expired, 1, 0).getFirst();
            ClaimedRow st = PROTOCOL.claim(raw, topic, stopped, 1, 0).getFirst();
            exec(raw, "UPDATE varde.run_queue SET cancel_requested_at = now() WHERE state = 1");
            exec(raw, "UPDATE varde.node SET expires_at = clock_timestamp() - interval '1 second' WHERE id = " + expired);
            exec(raw, "UPDATE varde.node SET stopped_at = clock_timestamp() WHERE id = " + stopped);
            Instant expiredBefore = nodeExpiresAt(raw, expired);
            Instant stoppedBefore = nodeExpiresAt(raw, stopped);

            AtomicInteger rtts = new AtomicInteger();
            Connection counting = countingConnection(raw, rtts, null);
            for (long[] c : new long[][] { { expired, ex.taskId(), ex.claimToken() }, { stopped, st.taskId(), st.claimToken() } }) {
                rtts.set(0);
                TickResult t = PROTOCOL.nodeTick(counting, c[0], Duration.ofSeconds(30),
                    List.of(new ProgressUpdate(c[1], (int) c[2], 50, "late")));
                assertThat(rtts.get()).isEqualTo(1);
                assertThat(t.alive()).isFalse();
                assertThat(t.activeTaskIds()).isEmpty();
                assertThat(t.activeClaims()).isEmpty();
                assertThat(t.cancelRequestedIds()).isEmpty();
                assertThat(progress(raw, c[1])).isEqualTo("null|null|null");

                // Without progress too
                rtts.set(0);
                assertThat(PROTOCOL.nodeTick(counting, c[0], Duration.ofSeconds(30), List.of()).alive()).isFalse();
                assertThat(rtts.get()).isEqualTo(1);
            }
            // Lease not extended
            assertThat(nodeExpiresAt(raw, expired)).isEqualTo(expiredBefore);
            assertThat(nodeExpiresAt(raw, stopped)).isEqualTo(stoppedBefore);
            // Missing node
            assertThat(PROTOCOL.nodeTick(raw, 987_654_321L, Duration.ofSeconds(30), List.of()).alive()).isFalse();
        }
    }

    // -----------------------------------------------------------------------
    // promoteAndExpire
    // -----------------------------------------------------------------------

    @Test
    void healthyHousekeepingIsOneRttAndPromotesExpiresReconcilesAndComputesNextWake() throws Exception {
        try (Connection raw = ds.getConnection()) {
            raw.setAutoCommit(true);
            short fifo = PROTOCOL.ensureTopic(raw, "hk-fifo", TopicOptions.builder().ordering(Ordering.FIFO).build());
            short singular = PROTOCOL.ensureTopic(raw, "hk-singular", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long node = PROTOCOL.registerNode(raw, "hk-node", Duration.ofHours(3));
            push(raw, fifo, "active");
            ClaimedRow active = PROTOCOL.claim(raw, fifo, node, 1, 0).getFirst();

            long dueFifo = push(raw, fifo, "due-fifo").getFirst();
            long dueSingular = push(raw, singular, "due-singular").getFirst();
            long future = push(raw, fifo, "future").getFirst();
            long dueButExpired = push(raw, fifo, "due-expired").getFirst();
            long readyExpired = push(raw, singular, "ready-expired").getFirst();
            long ttlLater = push(raw, fifo, "ttl-later").getFirst();
            long misSingular = push(raw, singular, "mis-singular").getFirst();
            long misFifo = push(raw, fifo, "mis-fifo").getFirst();

            exec(raw, "UPDATE varde.run_queue SET state = 2, lane_shard = NULL, run_at = now() - interval '1 second' WHERE task_id IN (%d, %d)"
                .formatted(dueFifo, dueSingular));
            exec(raw, "UPDATE varde.run_queue SET state = 2, run_at = now() + interval '1 hour' WHERE task_id = " + future);
            exec(raw, "UPDATE varde.run_queue SET state = 2, run_at = now() - interval '1 second', expires_at = now() - interval '1 second' WHERE task_id = " + dueButExpired);
            exec(raw, "UPDATE varde.run_queue SET expires_at = now() - interval '1 second' WHERE task_id = " + readyExpired);
            exec(raw, "UPDATE varde.run_queue SET expires_at = now() + interval '30 minutes' WHERE task_id = " + ttlLater);
            exec(raw, "UPDATE varde.run_queue SET lane_shard = NULL WHERE task_id = " + misSingular);
            exec(raw, "UPDATE varde.run_queue SET lane_shard = 5 WHERE task_id = " + misFifo);
            Instant expectedWake = queryInstant(raw, "SELECT expires_at FROM varde.run_queue WHERE task_id = " + ttlLater);

            AtomicInteger rtts = new AtomicInteger();
            Connection counting = countingConnection(raw, rtts, null);
            HousekeepResult res = PROTOCOL.promoteAndExpire(counting, 500);
            assertThat(rtts.get()).isEqualTo(1);

            // Same counts as promote-then-expire: the due-and-expired row is promoted and expired
            assertThat(res.promoted()).isEqualTo(3);
            assertThat(res.expiredTtl()).isEqualTo(2);
            assertThat(res.requeued()).isZero();
            assertThat(res.topicIds()).containsExactlyInAnyOrder(fifo, singular);
            // The promoted rows' past run_at must not drag next_wake_at into the past
            assertThat(res.nextWakeAt()).isEqualTo(expectedWake);
            assertThat(res.serverNow()).isBetween(Instant.now().minusSeconds(5), Instant.now().plusSeconds(5));

            assertThat(row(raw, dueFifo)).isEqualTo("0|null");
            assertThat(row(raw, dueSingular)).isEqualTo("0|" + shardOf(raw, "due-singular"));
            assertThat(row(raw, future)).isEqualTo("2|null");
            assertThat(row(raw, dueButExpired)).isNull();
            assertThat(row(raw, readyExpired)).isNull();
            assertThat(outcome(raw, dueButExpired)).isEqualTo((short) 3);
            assertThat(outcome(raw, readyExpired)).isEqualTo((short) 3);
            assertThat(row(raw, misSingular)).isEqualTo("0|" + shardOf(raw, "mis-singular"));
            assertThat(row(raw, misFifo)).isEqualTo("0|null");
            assertThat(row(raw, active.taskId())).isEqualTo("1|null");

            // Steady state: 1 RTT, nothing to do, same wake target
            rtts.set(0);
            HousekeepResult idle = PROTOCOL.promoteAndExpire(counting, 500);
            assertThat(rtts.get()).isEqualTo(1);
            assertThat(idle.promoted() + idle.expiredTtl() + idle.requeued()).isZero();
            assertThat(idle.topicIds()).isEmpty();
            assertThat(idle.nextWakeAt()).isEqualTo(expectedWake);

            // A live node whose lease ends sooner becomes the wake target
            long shortLease = PROTOCOL.registerNode(raw, "hk-short", Duration.ofSeconds(20));
            Instant shortExpiry = nodeExpiresAt(raw, shortLease);
            assertThat(PROTOCOL.promoteAndExpire(raw, 500).nextWakeAt()).isEqualTo(shortExpiry);
        }
    }

    @Test
    void expiredIdleNodeIsMarkedStoppedInTheSingleHealthyStatement() throws Exception {
        try (Connection raw = ds.getConnection()) {
            raw.setAutoCommit(true);
            long node = PROTOCOL.registerNode(raw, "hk-idle-dead", Duration.ofSeconds(30));
            exec(raw, "UPDATE varde.node SET expires_at = clock_timestamp() - interval '1 second' WHERE id = " + node);
            AtomicInteger rtts = new AtomicInteger();
            HousekeepResult res = PROTOCOL.promoteAndExpire(countingConnection(raw, rtts, null), 500);
            assertThat(rtts.get()).isEqualTo(1);
            assertThat(res.nextWakeAt()).isNull();
            assertThat(nodeStopped(raw, node)).isTrue();
        }
    }

    @Test
    void deadNodeTasksAreRequeuedOrDeadLetteredInOneFencedFollowUpStatementAndNodeIsStopped() throws Exception {
        try (Connection raw = ds.getConnection()) {
            raw.setAutoCommit(true);
            short topic = PROTOCOL.ensureTopic(raw, "hk-dead", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long dead = PROTOCOL.registerNode(raw, "hk-dead-node", Duration.ofSeconds(30));
            long live = PROTOCOL.registerNode(raw, "hk-live-node", Duration.ofHours(1));
            push(raw, topic, "r1", "r2", "crash", "live");
            List<ClaimedRow> deadRows = PROTOCOL.claim(raw, topic, dead, 3, 0);
            ClaimedRow liveRow = PROTOCOL.claim(raw, topic, live, 1, 0).getFirst();
            ClaimedRow crash = deadRows.get(2);
            exec(raw, "UPDATE varde.run_queue SET lease_requeues = 10, progress = 10 WHERE task_id = " + crash.taskId());
            exec(raw, "UPDATE varde.run_queue SET progress = 33, progress_message = 'm', progress_at = now() WHERE task_id = " + deadRows.get(0).taskId());
            exec(raw, "UPDATE varde.node SET expires_at = clock_timestamp() - interval '1 second' WHERE id = " + dead);

            AtomicInteger rtts = new AtomicInteger();
            Connection counting = countingConnection(raw, rtts, null);
            HousekeepResult res = PROTOCOL.promoteAndExpire(counting, 500);
            assertThat(rtts.get()).isEqualTo(2);
            assertThat(res.requeued()).isEqualTo(2);
            assertThat(res.topicIds()).containsExactly(topic);

            for (ClaimedRow r : deadRows.subList(0, 2)) {
                assertThat(scalar(raw, "SELECT state || '|' || coalesce(node_id::text, 'null') || '|' || lease_requeues || '|' || coalesce(progress::text, 'null') FROM varde.run_queue WHERE task_id = " + r.taskId()))
                    .isEqualTo("0|null|1|null");
            }
            assertThat(row(raw, crash.taskId())).isNull();
            assertThat(scalar(raw, "SELECT last_error FROM varde.dead_letter WHERE task_id = " + crash.taskId()))
                .isEqualTo("Exceeded maximum claim limit (suspected crash loop)");
            assertThat(row(raw, liveRow.taskId())).isEqualTo("1|null");
            // Stopped in the same pass, once its last active tasks were released
            assertThat(nodeStopped(raw, dead)).isTrue();
            assertThat(nodeStopped(raw, live)).isFalse();

            // Back to the 1-RTT steady state
            rtts.set(0);
            HousekeepResult again = PROTOCOL.promoteAndExpire(counting, 500);
            assertThat(rtts.get()).isEqualTo(1);
            assertThat(again.requeued()).isZero();
        }
    }

    /**
     * {@code ClaimRequeueUnfenced} shape: between the phase-1 read and the phase-2 apply, the dead node's late
     * completion commits, another task is re-claimed by a live node, and a crash-loop candidate completes. The
     * fenced apply must touch none of them, and the dead node may only be stopped if it owns nothing active.
     */
    @Test
    void fencedRequeueLeavesTasksThatCompletedOrWereReclaimedAfterThePhaseOneRead() throws Exception {
        try (Connection raw = ds.getConnection()) {
            raw.setAutoCommit(true);
            short topic = PROTOCOL.ensureTopic(raw, "hk-race", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long dead = PROTOCOL.registerNode(raw, "hk-race-dead", Duration.ofSeconds(30));
            long live = PROTOCOL.registerNode(raw, "hk-race-live", Duration.ofHours(1));
            push(raw, topic, "completes", "reclaimed", "crash-completes", "requeued", "requeued-too");
            List<ClaimedRow> rows = PROTOCOL.claim(raw, topic, dead, 5, 0);
            assertThat(rows).hasSize(5);
            ClaimedRow completes = rows.get(0);
            ClaimedRow reclaimed = rows.get(1);
            ClaimedRow crashCompletes = rows.get(2);
            ClaimedRow requeued = rows.get(3);
            exec(raw, "UPDATE varde.run_queue SET lease_requeues = 10 WHERE task_id = " + crashCompletes.taskId());
            exec(raw, "UPDATE varde.node SET expires_at = clock_timestamp() - interval '1 second' WHERE id = " + dead);

            AtomicInteger rtts = new AtomicInteger();
            Connection counting = countingConnection(raw, rtts, () -> {
                try (Connection other = ds.getConnection()) {
                    other.setAutoCommit(true);
                    assertThat(PROTOCOL.completeBatch(other, dead,
                        new long[] { completes.taskId(), crashCompletes.taskId() },
                        new int[] { completes.claimToken(), crashCompletes.claimToken() })).isEqualTo(2);
                    // Requeued elsewhere and re-claimed by the live node: claims moves on
                    exec(other, "UPDATE varde.run_queue SET node_id = %d, claims = claims + 1 WHERE task_id = %d"
                        .formatted(live, reclaimed.taskId()));
                }
            });
            HousekeepResult res = PROTOCOL.promoteAndExpire(counting, 500);
            assertThat(rtts.get()).isEqualTo(2);
            assertThat(res.requeued()).isEqualTo(2);

            assertThat(row(raw, completes.taskId())).isNull();
            assertThat(outcome(raw, completes.taskId())).isEqualTo((short) 1);
            assertThat(outcome(raw, crashCompletes.taskId())).isEqualTo((short) 1);
            assertThat(scalar(raw, "SELECT count(*)::text FROM varde.dead_letter")).isEqualTo("0");
            assertThat(scalar(raw, "SELECT state || '|' || node_id || '|' || claims FROM varde.run_queue WHERE task_id = " + reclaimed.taskId()))
                .isEqualTo("1|" + live + "|" + (reclaimed.claimToken() + 1));
            assertThat(row(raw, requeued.taskId())).isEqualTo("0|null");
            assertThat(row(raw, rows.get(4).taskId())).isEqualTo("0|null");
            assertThat(nodeStopped(raw, dead)).isTrue();
        }
    }

    @Test
    void deadNodeIsNotStoppedWhileItStillOwnsActiveTasksBeyondTheScanLimit() throws Exception {
        try (Connection raw = ds.getConnection()) {
            raw.setAutoCommit(true);
            short topic = PROTOCOL.ensureTopic(raw, "hk-limit", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long dead = PROTOCOL.registerNode(raw, "hk-limit-dead", Duration.ofSeconds(30));
            push(raw, topic, "l1", "l2", "l3");
            assertThat(PROTOCOL.claim(raw, topic, dead, 3, 0)).hasSize(3);
            exec(raw, "UPDATE varde.node SET expires_at = clock_timestamp() - interval '1 second' WHERE id = " + dead);

            HousekeepResult first = PROTOCOL.promoteAndExpire(raw, 2);
            assertThat(first.requeued()).isEqualTo(2);
            assertThat(nodeStopped(raw, dead)).isFalse();
            HousekeepResult second = PROTOCOL.promoteAndExpire(raw, 2);
            assertThat(second.requeued()).isEqualTo(1);
            assertThat(nodeStopped(raw, dead)).isTrue();
        }
    }

    @Test
    void housekeepingInsideAnExplicitTransactionStillWorks() throws Exception {
        try (Connection raw = ds.getConnection()) {
            short topic = PROTOCOL.ensureTopic(raw, "hk-tx", TopicOptions.builder().ordering(Ordering.FIFO).build());
            long dead = PROTOCOL.registerNode(raw, "hk-tx-dead", Duration.ofSeconds(30));
            push(raw, topic, "t1");
            PROTOCOL.claim(raw, topic, dead, 1, 0);
            exec(raw, "UPDATE varde.node SET expires_at = clock_timestamp() - interval '1 second' WHERE id = " + dead);
            raw.setAutoCommit(false);
            try {
                assertThat(PROTOCOL.promoteAndExpire(raw, 500).requeued()).isEqualTo(1);
                raw.commit();
            } finally {
                raw.setAutoCommit(true);
            }
            assertThat(nodeStopped(raw, dead)).isTrue();
        }
    }

    // -----------------------------------------------------------------------
    // Plans
    // -----------------------------------------------------------------------

    @Test
    void fusedBackgroundStatementsAvoidSeqScanOnRunQueueUnderForceGenericPlan() throws Exception {
        try (Connection conn = ds.getConnection()) {
            short fifo = PROTOCOL.ensureTopic(conn, "plan-bg-fifo", TopicOptions.builder().ordering(Ordering.FIFO).build());
            short singular = PROTOCOL.ensureTopic(conn, "plan-bg-singular", TopicOptions.builder().ordering(Ordering.SINGULAR).build());
            long nodeId = PROTOCOL.registerNode(conn, "plan-bg-node", Duration.ofSeconds(60));
            seedForPlans(conn, fifo, singular, nodeId);

            conn.setAutoCommit(false);
            try {
                String tick = explain(conn, NodeLeaseStore.SQL_TICK, 0L, 30_000L, nodeId);
                assertThat(tick).contains("run_queue_active_node_idx").doesNotContain("Seq Scan on run_queue");

                String tickProgress = explain(conn, NodeLeaseStore.SQL_TICK_WITH_PROGRESS, 0L, 30_000L, nodeId,
                    conn.createArrayOf("bigint", new Long[] { 1L, 2L }),
                    conn.createArrayOf("int4", new Integer[] { 1, 1 }),
                    conn.createArrayOf("int2", new Short[] { 1, 2 }),
                    conn.createArrayOf("text", new String[] { "a", "b" }));
                assertThat(tickProgress).contains("run_queue_active_node_idx").doesNotContain("Seq Scan on run_queue");

                String housekeep = explain(conn, HousekeepingStore.SQL_HOUSEKEEP, 0L, 0L, 500, 500, 500, 500, 500, 500, 500);
                assertThat(housekeep)
                    .contains("run_queue_sched_idx")
                    .contains("run_queue_ttl_idx")
                    .contains("run_queue_fifo_ready_idx")
                    .contains("run_queue_shard_ready_idx")
                    .contains("run_queue_active_node_idx")
                    .contains("Tid Scan on run_queue")
                    .doesNotContain("Seq Scan on run_queue");

                String requeue = explain(conn, HousekeepingStore.SQL_REQUEUE_DEAD, 0L, 0L,
                    conn.createArrayOf("bigint", new Long[] { 1L }), conn.createArrayOf("int4", new Integer[] { 1 }),
                    conn.createArrayOf("bigint", new Long[] { 2L }), conn.createArrayOf("int4", new Integer[] { 1 }));
                assertThat(requeue).contains("run_queue_pkey").doesNotContain("Seq Scan on run_queue");
            } finally {
                conn.rollback();
                conn.setAutoCommit(true);
                exec(conn, "RESET plan_cache_mode");
            }
        }
    }

    static void seedForPlans(Connection conn, short fifo, short singular, long nodeId) throws SQLException {
        try (Statement st = conn.createStatement()) {
            for (short topic : new short[] { fifo, singular }) {
                st.execute("""
                    INSERT INTO varde.task_body (id, created_at, topic_id, identifier, content_type, payload)
                    SELECT nextval('varde.task_id_seq'), now(), %d, 'p-' || g, 'text', '\\x616263'::bytea
                    FROM generate_series(1, 2000) g
                    """.formatted(topic));
                st.execute("""
                    INSERT INTO varde.run_queue (task_id, created_at, topic_id, lane_shard, identifier, state, run_at)
                    SELECT id, created_at, topic_id, %s, identifier, 0, created_at
                    FROM varde.task_body WHERE topic_id = %d
                    """.formatted(topic == singular ? "(hashtext(identifier) & 63)::smallint" : "NULL", topic));
            }
            st.execute("""
                UPDATE varde.run_queue SET state = 1, node_id = %d, claims = 1
                WHERE task_id IN (SELECT task_id FROM varde.run_queue WHERE topic_id = %d LIMIT 20)
                """.formatted(nodeId, fifo));
            st.execute("""
                UPDATE varde.run_queue SET state = 2, run_at = now() + interval '1 hour'
                WHERE task_id IN (SELECT task_id FROM varde.run_queue WHERE topic_id = %d AND state = 0 LIMIT 20)
                """.formatted(singular));
            st.execute("""
                UPDATE varde.run_queue SET expires_at = now() + interval '1 hour'
                WHERE task_id IN (SELECT task_id FROM varde.run_queue WHERE topic_id = %d AND state = 0 LIMIT 20)
                """.formatted(fifo));
            st.execute("ANALYZE varde.run_queue");
            st.execute("ANALYZE varde.node");
            st.execute("ANALYZE varde.task_body");
            st.execute("SET plan_cache_mode = 'force_generic_plan'");
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static List<Long> push(Connection conn, short topic, String... idents) throws SQLException {
        List<EncodedPush> items = new ArrayList<>();
        for (String ident : idents) {
            items.add(new EncodedPush(ident, "text", ident.getBytes(StandardCharsets.UTF_8), "{}", "{}",
                false, (short) 0, null, null, null, null, null));
        }
        return PROTOCOL.pushBatch(conn, topic, items).stream().map(r -> r.taskId()).toList();
    }

    private static List<String> activePairs(TickResult t) {
        List<String> out = new ArrayList<>();
        for (int i = 0; i < t.activeTaskIds().length; i++) {
            out.add(t.activeTaskIds()[i] + ":" + t.activeClaims()[i]);
        }
        return out;
    }

    private static void exec(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private static String scalar(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private static Instant queryInstant(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getTimestamp(1).toInstant();
        }
    }

    private static Instant nodeExpiresAt(Connection conn, long nodeId) throws SQLException {
        return queryInstant(conn, "SELECT expires_at FROM varde.node WHERE id = " + nodeId);
    }

    private static boolean nodeStopped(Connection conn, long nodeId) throws SQLException {
        return "t".equals(scalar(conn, "SELECT (stopped_at IS NOT NULL)::text::char FROM varde.node WHERE id = " + nodeId));
    }

    /** {@code state|lane_shard} of a run_queue row, or {@code null} when the row is gone. */
    private static String row(Connection conn, long taskId) throws SQLException {
        return scalar(conn, "SELECT state || '|' || coalesce(lane_shard::text, 'null') FROM varde.run_queue WHERE task_id = " + taskId);
    }

    private static String shardOf(Connection conn, String ident) throws SQLException {
        return scalar(conn, "SELECT (hashtext('" + ident + "') & 63)::text");
    }

    private static String progress(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT progress, progress_message, progress_at FROM varde.run_queue WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                Object p = rs.getObject(1);
                Timestamp at = rs.getTimestamp(3);
                return p + "|" + rs.getString(2) + "|" + (at != null ? at.toInstant() : null);
            }
        }
    }

    private static Short outcome(Connection conn, long taskId) throws SQLException {
        String s = scalar(conn, "SELECT outcome::text FROM varde.task_outcome WHERE task_id = " + taskId);
        return s != null ? Short.valueOf(s) : null;
    }

    private static String explain(Connection conn, String sql, Object... params) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("EXPLAIN (COSTS OFF) " + sql)) {
            for (int i = 0; i < params.length; i++) {
                ps.setObject(i + 1, params[i]);
            }
            StringBuilder sb = new StringBuilder();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    sb.append(rs.getString(1)).append('\n');
                }
            }
            return sb.toString();
        }
    }

    @FunctionalInterface
    interface SqlHook {
        void run() throws Exception;
    }

    /**
     * Wraps a JDBC {@link Connection} to count statement executions (wire RTTs). When {@code afterFirst} is
     * set, it runs right after the first execution returns, to interleave a concurrent session's commit.
     */
    private static Connection countingConnection(Connection delegate, AtomicInteger counter, SqlHook afterFirst) {
        Set<String> execMethods = Set.of("execute", "executeQuery", "executeUpdate", "executeLargeUpdate");
        return (Connection) Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] { Connection.class },
            (proxy, method, args) -> {
                Object res = invoke(delegate, method, args);
                if ("prepareStatement".equals(method.getName()) && res instanceof PreparedStatement ps) {
                    return Proxy.newProxyInstance(
                        PreparedStatement.class.getClassLoader(),
                        new Class<?>[] { PreparedStatement.class },
                        (psProxy, psMethod, psArgs) -> {
                            Object out = invoke(ps, psMethod, psArgs);
                            if (execMethods.contains(psMethod.getName())) {
                                if (counter.incrementAndGet() == 1 && afterFirst != null) {
                                    afterFirst.run();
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

    private static Object invoke(Object target, java.lang.reflect.Method m, Object[] args) throws Throwable {
        try {
            return m.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
