package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.engine.PostgresProtocol;
import io.github.khopland.varde.engine.VardeEngine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for Critical & High findings from the Phase 0–2 code review:
 * C1 (RuntimeException rollback in CommitHook), H1 (live-node orphan reconciliation + NUL stripping),
 * H2 (Throwable in handler preserves worker slot), H3 (graceful drain commits in-flight work),
 * H5 (expired node marked stopped so next_wake_at doesn't spin), H6 (backoff overflow at high attempts),
 * H8 (_claim refuses dead/expired node), M4 (Decision.cancelled()).
 */
class ReviewRegressionTest {

    @VardeName("rev-hook-rollback")
    interface HookRollbackTopic extends TopicHandler<String> {}

    @VardeName("rev-error-survive")
    interface ErrorSurviveTopic extends TopicHandler<String> {}

    @VardeName("rev-nul-error")
    interface NulErrorTopic extends TopicHandler<String> {}

    @VardeName("rev-cancel-decision")
    interface CancelDecisionTopic extends TopicHandler<String> {}

    @VardeName("rev-orphan")
    interface OrphanTopic extends TopicHandler<String> {}

    @VardeName("rev-sof")
    interface SofTopic extends TopicHandler<String> {}

    @VardeName("rev-fatal-batch")
    interface FatalBatchTopic extends TopicHandler<String> {}

    @VardeName("rev-drain")
    interface DrainTopic extends TopicHandler<String> {}

    private final AtomicBoolean failHookOnce = new AtomicBoolean(true);
    private final AtomicInteger hookAttempts = new AtomicInteger();

    private final List<String> survivedPayloads = new CopyOnWriteArrayList<>();
    private final AtomicBoolean throwErrorOnce = new AtomicBoolean(true);

    private final List<String> orphanHandled = new CopyOnWriteArrayList<>();
    private final List<String> sofHandled = new CopyOnWriteArrayList<>();
    private final AtomicBoolean throwSofOnce = new AtomicBoolean(true);
    private final List<String> fatalBatchHandled = new CopyOnWriteArrayList<>();
    private final AtomicBoolean throwInternalOnce = new AtomicBoolean(true);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .heartbeatInterval(Duration.ofMillis(80))
        .nodeLease(Duration.ofSeconds(3))
        .handler(new HookRollbackTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                hookAttempts.incrementAndGet();
                task.onCommit(conn -> {
                    try (Statement st = conn.createStatement()) {
                        st.execute("CREATE TABLE IF NOT EXISTS rev_hook_writes (id int)");
                        st.execute("INSERT INTO rev_hook_writes VALUES (1)");
                    }
                    if (failHookOnce.compareAndSet(true, false)) {
                        throw new IllegalStateException("business runtime error inside CommitHook");
                    }
                });
                return Decision.success();
            }
        })
        .handler(new ErrorSurviveTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1)
                    .batchSize(1)
                    .retryPolicy(new RetryPolicy(Duration.ofMillis(10), 1.0, Duration.ofMillis(10), 0.0, 3, null))
                    .pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                if ("boom".equals(task.payload()) && throwErrorOnce.compareAndSet(true, false)) {
                    throw new AssertionError("simulated Error in handler");
                }
                survivedPayloads.add(task.payload());
                return Decision.success();
            }
        })
        .handler(new NulErrorTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.retryPolicy(RetryPolicy.none())
                    .concurrency(1)
                    .batchSize(1)
                    .pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                return Decision.deadLetter(new RuntimeException("bad\0nul\0message"));
            }
        })
        .handler(new CancelDecisionTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                return Decision.cancelled();
            }
        })
        .handler(new OrphanTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                orphanHandled.add(task.payload());
                return Decision.success();
            }
        })
        .handler(new SofTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1)
                    .batchSize(1)
                    .retryPolicy(new RetryPolicy(Duration.ofMillis(10), 1.0, Duration.ofMillis(10), 0.0, 3, null))
                    .pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                if ("sof-1".equals(task.payload()) && throwSofOnce.compareAndSet(true, false)) {
                    throw new StackOverflowError("simulated stack overflow");
                }
                sofHandled.add(task.payload());
                return Decision.success();
            }
        })
        .handler(new FatalBatchTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                // Two claim loops of 3 (concurrency counts running handlers), so one survives the fatal error
                o.concurrency(6)
                    .batchSize(3)
                    .retryPolicy(new RetryPolicy(Duration.ofMillis(10), 1.0, Duration.ofMillis(10), 0.0, 3, null))
                    .pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                if ("fatal-first".equals(task.payload()) && throwInternalOnce.compareAndSet(true, false)) {
                    throw new InternalError("simulated fatal VM error on task 1 of batch");
                }
                fatalBatchHandled.add(task.payload());
                return Decision.success();
            }
        })
    );

    @Test
    void c1RuntimeExceptionInCommitHookRollsBackCompletionAndHookWrites() throws Exception {
        // Pre-create table so DDL isn't rolled back before our check
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS rev_hook_writes (id int)");
        }

        ext.varde().push(TaskDraft.of(HookRollbackTopic.class, "hk-1", "v1"));

        // Attempt 1 throws RuntimeException inside CommitHook -> rolled back (not committed!),
        // then live-node orphan reconciliation requeues it and attempt 2 succeeds cleanly!
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && hookAttempts.get() < 2) {
            Thread.sleep(25);
        }
        ext.awaitIdle(HookRollbackTopic.class, Duration.ofSeconds(5));

        assertThat(hookAttempts.get()).isEqualTo(2);
        // Only ONE row inserted into rev_hook_writes (attempt 1's INSERT rolled back completely!)
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM rev_hook_writes")) {
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(1);
        }
    }

    @Test
    void h1OrphanedActiveTaskOnLiveNodeIsReconciledAndNulInErrorIsStripped() throws Exception {
        long myNodeId = ((VardeEngine) ext.varde()).nodeId();
        // Manually insert an orphaned active task assigned to this live node (not in local activeTasks!)
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            short topicId = protocol.getOrCreateTopic(conn, "rev-orphan");
            protocol.pushBatch(conn, topicId, List.of(new PostgresProtocol.EncodedPush(
                "o-1", "text", "orphan".getBytes(java.nio.charset.StandardCharsets.UTF_8), "{}", "{}",
                false, (short) 0, null, null, null, null, null
            )));
            st.execute("UPDATE varde.run_queue SET state = 1, node_id = " + myNodeId + ", claims = 1 WHERE identifier = 'o-1'");
        }

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && orphanHandled.isEmpty()) {
            Thread.sleep(25);
        }
        assertThat(orphanHandled).containsExactly("orphan");

        // NUL characters in exception message must be stripped so Postgres dead_letter accepts it
        ext.varde().push(TaskDraft.of(NulErrorTopic.class, "n-1", "p"));
        ext.awaitIdle(NulErrorTopic.class, Duration.ofSeconds(5));
        var dls = ext.varde().admin().deadLetters(NulErrorTopic.class, 5);
        assertThat(dls).hasSize(1);
        assertThat(dls.getFirst().lastError()).contains("badnulmessage");
    }

    @Test
    void h2AssertionErrorInHandlerDoesNotKillWorkerSlot() throws Exception {
        ext.varde().push(TaskDraft.of(ErrorSurviveTopic.class, "e-1", "boom"));
        ext.varde().push(TaskDraft.of(ErrorSurviveTopic.class, "e-2", "after-boom"));

        // Wait for after-boom + the 10ms scheduled retry of boom to both finish
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && survivedPayloads.size() < 2) {
            Thread.sleep(20);
        }
        ext.awaitIdle(ErrorSurviveTopic.class, Duration.ofSeconds(5));
        assertThat(survivedPayloads).containsExactlyInAnyOrder("boom", "after-boom");
    }

    @Test
    void h3GracefulShutdownDrainsAndCommitsInFlightHandler() throws Exception {
        CountDownLatch inHandler = new CountDownLatch(1);
        CountDownLatch allowFinish = new CountDownLatch(1);

        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            Varde engine = Varde.builder(db.dataSource())
                .migrateSchema(false)
                .defaultRetention(io.github.khopland.varde.Retention.allOutcomes(Duration.ofDays(7)))
                .heartbeatInterval(Duration.ofMillis(100))
                .nodeLease(Duration.ofSeconds(2))
                .shutdownDrainTimeout(Duration.ofSeconds(5))
                .handler(new DrainTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
                    }

                    @Override
                    public Decision handle(Task<String> task) throws Exception {
                        inHandler.countDown();
                        allowFinish.await(5, TimeUnit.SECONDS);
                        return Decision.success();
                    }
                })
                .build();
            engine.start();
            engine.push(TaskDraft.of(DrainTopic.class, "d-1", "work"));
            assertThat(inHandler.await(5, TimeUnit.SECONDS)).isTrue();

            // Trigger close() on a background thread while handler is mid-flight, then let handler finish
            Thread closer = Thread.ofVirtual().start(engine::close);
            Thread.sleep(100);
            allowFinish.countDown();
            closer.join(15_000);
            assertThat(closer.isAlive()).isFalse();

            // Verify task committed SUCCEEDED during drain (NOT discarded & requeued!)
            try (Connection conn = db.dataSource().getConnection();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                     "SELECT outcome FROM varde.task_outcome WHERE identifier = 'd-1'")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getShort(1)).isEqualTo((short) 1);
            }
        }
    }

    @Test
    void h5H6H8SqlInvariantsExpiredNodeStoppedBackoffNoOverflowAndDeadNodeCannotClaim() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Connection conn = db.dataSource().getConnection()) {
            // H5 + H8: Register a node, force expire it, verify claim returns nothing and promoteAndExpire marks it stopped
            long deadNode = protocol.registerNode(conn, "crashed", Duration.ofSeconds(60));
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.node SET expires_at = now() - interval '1 minute' WHERE id = ?")) {
                ps.setLong(1, deadNode);
                ps.executeUpdate();
            }

            // H8: Dead node cannot claim ready work
            short h8Topic = protocol.getOrCreateTopic(conn, "h8-topic");
            protocol.pushBatch(conn, h8Topic, List.of(new PostgresProtocol.EncodedPush(
                "k1", "text", "1".getBytes(java.nio.charset.StandardCharsets.UTF_8), "{}", "{}",
                false, (short) 0, null, null, null, null, null
            )));
            assertThat(protocol.claim(conn, h8Topic, deadNode, 5, 0)).isEmpty();

            // H5: promoteAndExpire marks dead node stopped_at so next_wake_at is NOT in the past
            var hk = protocol.promoteAndExpire(conn, 500);
            if (hk.nextWakeAt() != null) {
                assertThat(hk.nextWakeAt()).isAfter(java.time.Instant.now().minusSeconds(5));
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT stopped_at FROM varde.node WHERE id = ?")) {
                ps.setLong(1, deadNode);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    assertThat(rs.getTimestamp(1)).isNotNull();
                }
            }

            // H6: High failure count (failures = 60, max_attempts = 100) never overflows long
            long liveNode = protocol.registerNode(conn, "h6-live", Duration.ofSeconds(60));
            short highRetryTopic = protocol.ensureTopic(conn, "h6-high-retry", TopicOptions.builder()
                .retryPolicy(RetryPolicy.standard().attempts(100))
                .build());
            long highTaskId = protocol.pushBatch(conn, highRetryTopic, List.of(new PostgresProtocol.EncodedPush(
                "big-retry", "text", "1".getBytes(java.nio.charset.StandardCharsets.UTF_8), "{}", "{}",
                false, (short) 0, null, null, null, null, null
            ))).getFirst().taskId();
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.run_queue SET state = 1, node_id = ?, claims = 61, failures = 60 WHERE task_id = ?")) {
                ps.setLong(1, liveNode);
                ps.setLong(2, highTaskId);
                ps.executeUpdate();
            }
            var failOutcomes = protocol.failBatchDetailed(conn, liveNode, new long[] { highTaskId }, new int[] { 61 },
                new short[] { 0 }, new String[] { "err" }, new Long[] { null });
            assertThat(failOutcomes).hasSize(1);
            assertThat(failOutcomes.getFirst().dead()).isFalse();
            assertThat(failOutcomes.getFirst().nextRun()).isNotNull();
            assertThat(highRetryTopic).isGreaterThan((short) 0);
        }
    }

    @Test
    void m4DecisionCancelledRecordsCancelledOutcome() {
        ext.varde().push(TaskDraft.of(CancelDecisionTopic.class, "cd-1", "p"));
        ext.awaitIdle(CancelDecisionTopic.class, Duration.ofSeconds(5));
        var outcomes = ext.varde().admin().recentOutcomes(CancelDecisionTopic.class, 5);
        assertThat(outcomes).hasSize(1);
        assertThat(outcomes.getFirst().outcome()).isEqualTo(VardeAdmin.Outcome.CANCELLED);
    }

    @Test
    void haFatalErrorInBatchRetriesUnrunSiblingsInsteadOfCompletingThemAsSucceeded() throws Exception {
        // Push 3 tasks together so one claim loop takes them in a single batch (batchSize=3) and runs them in parallel.
        // Task 1 throws InternalError (fatal) and kills that loop. Siblings keep their own decisions; any sibling
        // without one is retried (never silently SUCCEEDED). The surviving loop then runs task 1 again.
        ext.varde().pushAll(List.of(
            TaskDraft.of(FatalBatchTopic.class, "fb-1", "fatal-first"),
            TaskDraft.of(FatalBatchTopic.class, "fb-2", "sibling-2"),
            TaskDraft.of(FatalBatchTopic.class, "fb-3", "sibling-3")
        ));

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && fatalBatchHandled.size() < 3) {
            Thread.sleep(20);
        }
        ext.awaitIdle(FatalBatchTopic.class, Duration.ofSeconds(5));
        assertThat(fatalBatchHandled).containsExactlyInAnyOrder("fatal-first", "sibling-2", "sibling-3");
    }

    @Test
    void m11StackOverflowErrorRetriesTaskWithoutKillingSingleConcurrencyWorkerSlot() throws Exception {
        ext.varde().push(TaskDraft.of(SofTopic.class, "s-1", "sof-1"));
        ext.varde().push(TaskDraft.of(SofTopic.class, "s-2", "after-sof"));

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && sofHandled.size() < 2) {
            Thread.sleep(20);
        }
        ext.awaitIdle(SofTopic.class, Duration.ofSeconds(5));
        assertThat(sofHandled).containsExactlyInAnyOrder("sof-1", "after-sof");
    }

    @Test
    void m12HighClaimsFromNormalRetriesOrLaterDoesNotTriggerFalseCrashLoopDeadLetterOnSingleNodeDeath() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Connection conn = db.dataSource().getConnection()) {
            long deadNode = protocol.registerNode(conn, "m12-dead", Duration.ofSeconds(60));
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.node SET expires_at = now() - interval '1 minute' WHERE id = ?")) {
                ps.setLong(1, deadNode);
                ps.executeUpdate();
            }
            short topicId = protocol.getOrCreateTopic(conn, "m12-topic");
            long tid = protocol.pushBatch(conn, topicId, List.of(new PostgresProtocol.EncodedPush(
                "poll-1", "text", "1".getBytes(java.nio.charset.StandardCharsets.UTF_8), "{}", "{}",
                false, (short) 0, null, null, null, null, null
            ))).getFirst().taskId();
            // Simulate a long-lived polling task with 25 normal claims (e.g. Decision.later()) but 0 lease_requeues
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.run_queue SET state = 1, node_id = ?, claims = 25, lease_requeues = 0 WHERE task_id = ?")) {
                ps.setLong(1, deadNode);
                ps.setLong(2, tid);
                ps.executeUpdate();
            }
            assertThat(protocol.promoteAndExpire(conn, 500).requeued()).isGreaterThanOrEqualTo(1);
            // Task must be requeued to ready (state=0, lease_requeues=1), NOT dead-lettered!
            try (PreparedStatement ps = conn.prepareStatement("SELECT state, lease_requeues FROM varde.run_queue WHERE task_id = ?")) {
                ps.setLong(1, tid);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getShort(1)).isEqualTo((short) 0);
                    assertThat(rs.getInt(2)).isEqualTo(1);
                }
            }
        }
    }
}
