package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.VardeEngine;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies Phase 1 resilience properties:
 * - dedicated heartbeatDataSource prevents self-fencing under worker pool saturation
 * - expired node self-fences promptly
 * - long-running reportProgress() and cooperative cancel_requested_at delivery via _node_tick
 * - retry clears stale cancel_requested_at
 * - DETACH PARTITION CONCURRENTLY drops expired partitions while protecting live run_queue bodies
 */
class VardeResilienceAndLongRunningTest {

    private static final TopicRef<String> LONG_JOB = TopicRef.of("long-job", String.class);
    private static final TopicRef<String> RETRY_CANCEL = TopicRef.of("retry-cancel", String.class);

    private final CountDownLatch jobStarted = new CountDownLatch(1);
    private final CountDownLatch cancelObserved = new CountDownLatch(1);
    private final AtomicBoolean handlerSawCancel = new AtomicBoolean();

    private final CountDownLatch retryFirstStarted = new CountDownLatch(1);
    private final CountDownLatch proceedRetry = new CountDownLatch(1);
    private final AtomicInteger retryAttempts = new AtomicInteger();
    private final AtomicBoolean secondAttemptSawCancel = new AtomicBoolean(true);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .heartbeatInterval(Duration.ofMillis(100))
        .nodeLease(Duration.ofSeconds(2))
        .topic(LONG_JOB, TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).build(), task -> {
            task.reportProgress(42, "halfway");
            jobStarted.countDown();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (System.nanoTime() < deadline && !task.isCancelRequested()) {
                try {
                    Thread.sleep(15);
                } catch (InterruptedException ignored) {
                    // Cancel request also interrupts the handler's virtual thread
                    break;
                }
            }
            handlerSawCancel.set(task.isCancelRequested());
            cancelObserved.countDown();
            return Decision.success();
        })
        .topic(RETRY_CANCEL, TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).build(), task -> {
            int attempt = retryAttempts.incrementAndGet();
            if (attempt == 1) {
                retryFirstStarted.countDown();
                proceedRetry.await(5, TimeUnit.SECONDS);
                return Decision.retryAfter(Duration.ZERO, new RuntimeException("transient"));
            }
            secondAttemptSawCancel.set(task.isCancelRequested());
            return Decision.success();
        })
    );

    @Test
    void dedicatedHeartbeatPoolSurvivesWorkerPoolSaturation() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource saturatedWorkerPool = db.newPool(1);
             HikariDataSource dedicatedHeartbeatPool = db.newPool(2)) {

            Varde engine = Varde.builder(saturatedWorkerPool)
                .heartbeatDataSource(dedicatedHeartbeatPool)
                .migrateSchema(false)
                .managePartitions(false)
                .listenNotifications(false)
                .heartbeatInterval(Duration.ofMillis(150))
                .nodeLease(Duration.ofSeconds(1))
                .build();
            engine.start();
            try {
                // Exhaust 100% of the worker pool for 1400ms (> 1000ms lease!)
                try (Connection held = saturatedWorkerPool.getConnection()) {
                    assertThat(held.isValid(1)).isTrue();
                    Thread.sleep(1400);
                }
                // Dedicated heartbeat pool kept renewing the lease -> never self-fenced!
                assertThat(engine.isHealthy()).isTrue();
                assertThat(engine.isRunning()).isTrue();
            } finally {
                engine.close();
            }
        }
    }

    @Test
    void expiredLeaseSelfFencesNodeOnNextHeartbeat() throws Exception {
        assertThat(ext.varde().isHealthy()).isTrue();
        // Advance clock past 800ms lease without extending the node's lease
        ext.advanceClockWithoutHeartbeat(Duration.ofSeconds(5));

        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline && ext.varde().isHealthy()) {
            Thread.sleep(20);
        }
        assertThat(ext.varde().isHealthy()).isFalse();
        assertThat(ext.varde().isRunning()).isFalse();
    }

    @Test
    void longRunningTaskFlushesProgressAndReceivesCooperativeCancel() throws Exception {
        PushResult res = ext.varde().push(TaskDraft.of(LONG_JOB, "job-1", "payload"));
        assertThat(jobStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // Wait for _node_tick to flush progress=42, 'halfway' to Postgres
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        int observedPct = -1;
        String observedMsg = null;
        while (System.nanoTime() < deadline && observedPct != 42) {
            try (Connection conn = ext.dataSource().getConnection();
                 PreparedStatement ps = conn.prepareStatement("SELECT progress, progress_message FROM varde.run_queue WHERE task_id = ?")) {
                ps.setLong(1, res.taskId());
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        observedPct = rs.getInt(1);
                        observedMsg = rs.getString(2);
                    }
                }
            }
            if (observedPct != 42) {
                Thread.sleep(20);
            }
        }
        assertThat(observedPct).isEqualTo(42);
        assertThat(observedMsg).isEqualTo("halfway");

        // Request cancellation while running -> delivered on next _node_tick
        assertThat(ext.varde().admin().cancel(res.taskId())).isEqualTo(1);
        assertThat(cancelObserved.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(handlerSawCancel.get()).isTrue();
    }

    @Test
    void failOnCancelRequestedTaskHonorsCancellationInsteadOfRetrying() throws Exception {
        PushResult res = ext.varde().push(TaskDraft.of(RETRY_CANCEL, "rc-1", "x"));
        assertThat(retryFirstStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // Mark cancel_requested_at on the active task, then let attempt 1 fail -> M4 honors cancellation!
        assertThat(ext.varde().admin().cancel(res.taskId())).isEqualTo(1);
        proceedRetry.countDown();

        ext.awaitIdle(RETRY_CANCEL, Duration.ofSeconds(5));
        assertThat(retryAttempts.get()).isEqualTo(1);
        var outcomes = ext.varde().admin().recentOutcomes(RETRY_CANCEL, 5);
        assertThat(outcomes).hasSize(1);
        assertThat(outcomes.getFirst().outcome()).isEqualTo(io.github.khopland.varde.VardeAdmin.Outcome.CANCELLED);
    }

    @Test
    void concurrentPartitionDetachDropsExpiredAndPreservesLiveBodyPartitions() throws Exception {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE varde.task_outcome_20200101 PARTITION OF varde.task_outcome "
                + "FOR VALUES FROM ('2020-01-01 00:00:00+00') TO ('2020-01-02 00:00:00+00')");
            st.execute("CREATE TABLE varde.task_body_20200101 PARTITION OF varde.task_body "
                + "FOR VALUES FROM ('2020-01-01 00:00:00+00') TO ('2020-01-02 00:00:00+00')");
            st.execute("CREATE TABLE varde.task_body_20200102 PARTITION OF varde.task_body "
                + "FOR VALUES FROM ('2020-01-02 00:00:00+00') TO ('2020-01-03 00:00:00+00')");

            // Insert a live scheduled task referencing 2020-01-02 body partition
            st.execute("INSERT INTO varde.task_body (id, created_at, topic_id, identifier, content_type, payload) "
                + "VALUES (999999, '2020-01-02 12:00:00+00', 1, 'pinned', 'text', '\\x61'::bytea)");
            st.execute("INSERT INTO varde.run_queue (task_id, created_at, topic_id, lane_shard, identifier, state, run_at) "
                + "VALUES (999999, '2020-01-02 12:00:00+00', 1, 0, 'pinned', 2, now() + interval '10 days')");
        }

        VardeEngine engine = (VardeEngine) ext.varde();
        int dropped = engine.maintainPartitionsOnce();
        assertThat(dropped).isEqualTo(2); // task_outcome_20200101 + task_body_20200101

        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            assertThat(tableExists(st, "varde.task_outcome_20200101")).isFalse();
            assertThat(tableExists(st, "varde.task_body_20200101")).isFalse();
            // Still referenced by live run_queue row -> preserved!
            assertThat(tableExists(st, "varde.task_body_20200102")).isTrue();
        }
    }

    private static boolean tableExists(Statement st, String regclass) throws Exception {
        try (ResultSet rs = st.executeQuery("SELECT to_regclass('" + regclass + "') IS NOT NULL")) {
            rs.next();
            return rs.getBoolean(1);
        }
    }
}
