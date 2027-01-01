package io.github.khopland.varde.junit;


import io.github.khopland.varde.TaskOutcome;
import io.github.khopland.varde.TopicRef;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.VardeEngine;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** What becomes of running tasks when the pool is full, the lease is lost or somebody cancels them. */
class LeaseAndCancelTest {

    static final TopicRef<String> LONG_JOB_TOPIC = TopicRef.of("long-job", String.class);
    interface LongJobTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return LONG_JOB_TOPIC; }
    }

    static final TopicRef<String> RETRY_CANCEL_TOPIC = TopicRef.of("retry-cancel", String.class);
    interface RetryCancelTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return RETRY_CANCEL_TOPIC; }
    }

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
        .handler(new LongJobTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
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
            }
        })
        .handler(new RetryCancelTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) throws Exception {
                int attempt = retryAttempts.incrementAndGet();
                if (attempt == 1) {
                    retryFirstStarted.countDown();
                    proceedRetry.await(5, TimeUnit.SECONDS);
                    return Decision.retryAfter(Duration.ZERO, new RuntimeException("transient"));
                }
                secondAttemptSawCancel.set(task.isCancelRequested());
                return Decision.success();
            }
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
                .listenNotifications(false)
                .heartbeatInterval(Duration.ofMillis(100))
                .build();
            engine.start();
            try {
                // Nobody else gets a connection from the worker pool, so what renews the lease came through the other one.
                // The first heartbeat may have begun before, but not the second.
                try (Connection held = saturatedWorkerPool.getConnection()) {
                    Instant lease = leaseEnd(held);
                    for (int heartbeat = 0; heartbeat < 2; heartbeat++) {
                        lease = awaitLaterThan(lease, held);
                    }
                }
                assertThat(engine.isHealthy()).isTrue();
                assertThat(engine.isRunning()).isTrue();
            } finally {
                engine.close();
            }
        }
    }

    private static Instant awaitLaterThan(Instant lease, Connection conn) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        Instant now = leaseEnd(conn);
        while (!now.isAfter(lease)) {
            assertThat(System.nanoTime()).as("the lease is renewed").isLessThan(deadline);
            Thread.sleep(10);
            now = leaseEnd(conn);
        }
        return now;
    }

    private static Instant leaseEnd(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT max(expires_at) FROM varde.node")) {
            rs.next();
            return rs.getTimestamp(1).toInstant();
        }
    }

    @Test
    void aNodeThatLostItsLeaseInterruptsItsTasksAndRunsThemAgainAsANewNode() throws Exception {
        PushResult task = ext.varde().push(TaskDraft.of(LONG_JOB_TOPIC, "lease-1", "payload"));
        assertThat(jobStarted.await(5, TimeUnit.SECONDS)).isTrue();

        ext.simulateLeaseLoss();

        // The first attempt returned success after its interrupt, which must not count
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (ext.varde().admin().find(task.taskId()).orElseThrow().claims() < 2) {
            assertThat(System.nanoTime()).isLessThan(deadline);
            Thread.sleep(10);
        }
        assertThat(ext.varde().admin().tasks(task.taskId()).cancel()).isEqualTo(1);
        ext.awaitIdle(LONG_JOB_TOPIC, Duration.ofSeconds(10));
        assertThat(ext.varde().admin().find(task.taskId()).orElseThrow().claims()).isEqualTo(2);
    }

    @Test
    void longRunningTaskReceivesCooperativeCancel() throws Exception {
        PushResult res = ext.varde().push(TaskDraft.of(LONG_JOB_TOPIC, "job-1", "payload"));
        assertThat(jobStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // Request cancellation while running -> delivered on next nodeTick
        assertThat(ext.varde().admin().tasks(res.taskId()).cancel()).isEqualTo(1);
        assertThat(cancelObserved.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(handlerSawCancel.get()).isTrue();
    }

    @Test
    void failOnCancelRequestedTaskHonorsCancellationInsteadOfRetrying() throws Exception {
        PushResult res = ext.varde().push(TaskDraft.of(RETRY_CANCEL_TOPIC, "rc-1", "x"));
        assertThat(retryFirstStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // Mark cancel_requested_at on the active task, then let attempt 1 fail -> M4 honors cancellation!
        assertThat(ext.varde().admin().tasks(res.taskId()).cancel()).isEqualTo(1);
        proceedRetry.countDown();

        ext.awaitIdle(RETRY_CANCEL_TOPIC, Duration.ofSeconds(5));
        assertThat(retryAttempts.get()).isEqualTo(1);
        var outcomes = ext.varde().admin().topic(RETRY_CANCEL_TOPIC).recentOutcomes(5);
        assertThat(outcomes).hasSize(1);
        assertThat(outcomes.getFirst().outcome()).isEqualTo(TaskOutcome.CANCELLED);
    }

    @Test
    void purgeExpiredOutcomesDeletesOldRowsFromPlainTable() throws Exception {
        int topicId;
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT id FROM varde.topic WHERE name = ?")) {
            ps.setString(1, LONG_JOB_TOPIC.name());
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                topicId = rs.getInt(1);
            }
        }
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 INSERT INTO varde.task_outcome (
                     task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, content_type, payload
                 ) VALUES (999999, '2020-01-01 00:00:00+00', '2020-01-01 00:01:00+00', ?, 'old', 2, 1, 0, 'text', '\\x61'::bytea)
                 """)) {
            ps.setInt(1, topicId);
            ps.executeUpdate();
        }

        // The node's own housekeeping may be deleting the row already
        VardeEngine engine = (VardeEngine) ext.varde();
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        int rows;
        do {
            engine.purgeOnce();
            try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT count(*) FROM varde.task_outcome WHERE task_id = 999999")) {
                rs.next();
                rows = rs.getInt(1);
            }
        } while (rows > 0 && System.nanoTime() < deadline);
        assertThat(rows).isZero();
    }
}
