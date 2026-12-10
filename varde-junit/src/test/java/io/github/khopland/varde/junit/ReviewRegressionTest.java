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
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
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

    private static final TopicRef<String> HOOK_ROLLBACK = TopicRef.of("rev-hook-rollback", String.class);
    private static final TopicRef<String> ERROR_SURVIVE = TopicRef.of("rev-error-survive", String.class);
    private static final TopicRef<String> NUL_ERROR = TopicRef.of("rev-nul-error", String.class);
    private static final TopicRef<String> CANCEL_DECISION = TopicRef.of("rev-cancel-decision", String.class);
    private static final TopicRef<String> ORPHAN_TOPIC = TopicRef.of("rev-orphan", String.class);
    private static final TopicRef<String> SOF_TOPIC = TopicRef.of("rev-sof", String.class);
    private static final TopicRef<String> FATAL_BATCH = TopicRef.of("rev-fatal-batch", String.class);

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
        .topic(HOOK_ROLLBACK, TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).build(), task -> {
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
        })
        .topic(ERROR_SURVIVE, TopicOptions.builder()
            .concurrency(1)
            .batchSize(1)
            .retryPolicy(new RetryPolicy(Duration.ofMillis(10), 1.0, Duration.ofMillis(10), 0.0, 3, null))
            .pollInterval(Duration.ofMillis(20))
            .build(), task -> {
            if ("boom".equals(task.payload()) && throwErrorOnce.compareAndSet(true, false)) {
                throw new AssertionError("simulated Error in handler");
            }
            survivedPayloads.add(task.payload());
            return Decision.success();
        })
        .topic(NUL_ERROR, TopicOptions.builder()
            .retryPolicy(RetryPolicy.none())
            .concurrency(1)
            .batchSize(1)
            .pollInterval(Duration.ofMillis(20))
            .build(), task -> Decision.deadLetter(new RuntimeException("bad\0nul\0message")))
        .topic(CANCEL_DECISION, TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).build(),
            task -> Decision.cancelled())
        .topic(ORPHAN_TOPIC, TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).build(), task -> {
            orphanHandled.add(task.payload());
            return Decision.success();
        })
        .topic(SOF_TOPIC, TopicOptions.builder()
            .concurrency(1)
            .batchSize(1)
            .retryPolicy(new RetryPolicy(Duration.ofMillis(10), 1.0, Duration.ofMillis(10), 0.0, 3, null))
            .pollInterval(Duration.ofMillis(20))
            .build(), task -> {
            if ("sof-1".equals(task.payload()) && throwSofOnce.compareAndSet(true, false)) {
                throw new StackOverflowError("simulated stack overflow");
            }
            sofHandled.add(task.payload());
            return Decision.success();
        })
        .topic(FATAL_BATCH, TopicOptions.builder()
            // Two claim loops of 3 (concurrency counts running handlers), so one survives the fatal error
            .concurrency(6)
            .batchSize(3)
            .retryPolicy(new RetryPolicy(Duration.ofMillis(10), 1.0, Duration.ofMillis(10), 0.0, 3, null))
            .pollInterval(Duration.ofMillis(20))
            .build(), task -> {
            if ("fatal-first".equals(task.payload()) && throwInternalOnce.compareAndSet(true, false)) {
                throw new InternalError("simulated fatal VM error on task 1 of batch");
            }
            fatalBatchHandled.add(task.payload());
            return Decision.success();
        })
    );

    @Test
    void c1RuntimeExceptionInCommitHookRollsBackCompletionAndHookWrites() throws Exception {
        // Pre-create table so DDL isn't rolled back before our check
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS rev_hook_writes (id int)");
        }

        ext.varde().push(TaskDraft.of(HOOK_ROLLBACK, "hk-1", "v1"));

        // Attempt 1 throws RuntimeException inside CommitHook -> rolled back (not committed!),
        // then live-node orphan reconciliation requeues it and attempt 2 succeeds cleanly!
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && hookAttempts.get() < 2) {
            Thread.sleep(25);
        }
        ext.awaitIdle(HOOK_ROLLBACK, Duration.ofSeconds(5));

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
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("SELECT varde.push('rev-orphan', 'o-1', '\\x6f727068616e'::bytea, 'text')");
            st.execute("UPDATE varde.run_queue SET state = 1, node_id = " + myNodeId + ", claims = 1 WHERE identifier = 'o-1'");
        }

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && orphanHandled.isEmpty()) {
            Thread.sleep(25);
        }
        assertThat(orphanHandled).containsExactly("orphan");

        // NUL characters in exception message must be stripped so Postgres dead_letter accepts it
        ext.varde().push(TaskDraft.of(NUL_ERROR, "n-1", "p"));
        ext.awaitIdle(NUL_ERROR, Duration.ofSeconds(5));
        var dls = ext.varde().admin().deadLetters(NUL_ERROR, 5);
        assertThat(dls).hasSize(1);
        assertThat(dls.getFirst().lastError()).contains("badnulmessage");
    }

    @Test
    void h2AssertionErrorInHandlerDoesNotKillWorkerSlot() throws Exception {
        ext.varde().push(TaskDraft.of(ERROR_SURVIVE, "e-1", "boom"));
        ext.varde().push(TaskDraft.of(ERROR_SURVIVE, "e-2", "after-boom"));

        // Wait for after-boom + the 10ms scheduled retry of boom to both finish
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && survivedPayloads.size() < 2) {
            Thread.sleep(20);
        }
        ext.awaitIdle(ERROR_SURVIVE, Duration.ofSeconds(5));
        assertThat(survivedPayloads).containsExactlyInAnyOrder("boom", "after-boom");
    }

    @Test
    void h3GracefulShutdownDrainsAndCommitsInFlightHandler() throws Exception {
        TopicRef<String> drainTopic = TopicRef.of("rev-drain", String.class);
        CountDownLatch inHandler = new CountDownLatch(1);
        CountDownLatch allowFinish = new CountDownLatch(1);

        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            Varde engine = Varde.builder(db.dataSource())
                .migrateSchema(false)
                .managePartitions(false)
                .heartbeatInterval(Duration.ofMillis(100))
                .nodeLease(Duration.ofSeconds(2))
                .shutdownDrainTimeout(Duration.ofSeconds(5))
                .topic(drainTopic, TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).build(), task -> {
                    inHandler.countDown();
                    allowFinish.await(5, TimeUnit.SECONDS);
                    return Decision.success();
                })
                .build();
            engine.start();
            engine.push(TaskDraft.of(drainTopic, "d-1", "work"));
            assertThat(inHandler.await(5, TimeUnit.SECONDS)).isTrue();

            // Trigger close() on a background thread while handler is mid-flight, then let handler finish
            Thread closer = Thread.ofVirtual().start(engine::close);
            Thread.sleep(100);
            allowFinish.countDown();
            closer.join(5_000);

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
        try (Connection conn = ext.dataSource().getConnection()) {
            // H5 + H8: Register a node, force expire it, verify _claim returns nothing and _promote_and_expire marks it stopped
            long deadNode;
            try (PreparedStatement ps = conn.prepareStatement("SELECT varde._register_node('crashed', 100)")) {
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    deadNode = rs.getLong(1);
                }
            }
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.node SET expires_at = now() - interval '1 minute' WHERE id = ?")) {
                ps.setLong(1, deadNode);
                ps.executeUpdate();
            }

            // H8: Dead node cannot claim ready work
            try (Statement st = conn.createStatement()) {
                st.execute("SELECT varde.push('h8-topic', 'k1', '\\x31'::bytea, 'text')");
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT task_id FROM varde.claim('h8-topic', ?, 5)")) {
                ps.setLong(1, deadNode);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isFalse();
                }
            }

            // H5: _promote_and_expire marks dead node stopped_at so next_wake_at is NOT in the past
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT next_wake_at FROM varde._promote_and_expire(500)")) {
                rs.next();
                var nextWake = rs.getTimestamp(1);
                if (nextWake != null) {
                    assertThat(nextWake.toInstant()).isAfter(java.time.Instant.now().minusSeconds(5));
                }
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT stopped_at FROM varde.node WHERE id = ?")) {
                ps.setLong(1, deadNode);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    assertThat(rs.getTimestamp(1)).isNotNull();
                }
            }

            // H6: High failure count (failures = 60, max_attempts = 100) never overflows bigint
            long liveNode = ((VardeEngine) ext.varde()).nodeId();
            short highRetryTopic;
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT varde._ensure_topic('h6-high-retry', 0::smallint, false, 0, 1000, 2.0, 300000, 0.2, 100, NULL, 7)")) {
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    highRetryTopic = rs.getShort(1);
                }
            }
            long highTaskId;
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT varde.push('h6-high-retry', 'big-retry', '\\x31'::bytea, 'text')")) {
                rs.next();
                highTaskId = rs.getLong(1);
            }
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.run_queue SET state = 1, node_id = ?, claims = 61, failures = 60 WHERE task_id = ?")) {
                ps.setLong(1, liveNode);
                ps.setLong(2, highTaskId);
                ps.executeUpdate();
            }
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT dead, next_run FROM varde._fail_batch(?, ARRAY[?]::bigint[], ARRAY[61]::int[], ARRAY[0::smallint], ARRAY['err'], ARRAY[NULL::bigint])")) {
                ps.setLong(1, liveNode);
                ps.setLong(2, highTaskId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getBoolean(1)).isFalse();
                    assertThat(rs.getTimestamp(2)).isNotNull();
                }
            }
            // Prevent highRetryTopic from polluting other assertions
            assertThat(highRetryTopic).isGreaterThan((short) 0);
        }
    }

    @Test
    void m4DecisionCancelledRecordsCancelledOutcome() {
        ext.varde().push(TaskDraft.of(CANCEL_DECISION, "cd-1", "p"));
        ext.awaitIdle(CANCEL_DECISION, Duration.ofSeconds(5));
        var outcomes = ext.varde().admin().recentOutcomes(CANCEL_DECISION, 5);
        assertThat(outcomes).hasSize(1);
        assertThat(outcomes.getFirst().outcome()).isEqualTo(VardeAdmin.Outcome.CANCELLED);
    }

    @Test
    void haFatalErrorInBatchRetriesUnrunSiblingsInsteadOfCompletingThemAsSucceeded() throws Exception {
        // Push 3 tasks together so one claim loop takes them in a single batch (batchSize=3) and runs them in parallel.
        // Task 1 throws InternalError (fatal) and kills that loop. Siblings keep their own decisions; any sibling
        // without one is retried (never silently SUCCEEDED). The surviving loop then runs task 1 again.
        ext.varde().pushAll(List.of(
            TaskDraft.of(FATAL_BATCH, "fb-1", "fatal-first"),
            TaskDraft.of(FATAL_BATCH, "fb-2", "sibling-2"),
            TaskDraft.of(FATAL_BATCH, "fb-3", "sibling-3")
        ));

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && fatalBatchHandled.size() < 3) {
            Thread.sleep(20);
        }
        ext.awaitIdle(FATAL_BATCH, Duration.ofSeconds(5));
        assertThat(fatalBatchHandled).containsExactlyInAnyOrder("fatal-first", "sibling-2", "sibling-3");
    }

    @Test
    void m11StackOverflowErrorRetriesTaskWithoutKillingSingleConcurrencyWorkerSlot() throws Exception {
        ext.varde().push(TaskDraft.of(SOF_TOPIC, "s-1", "sof-1"));
        ext.varde().push(TaskDraft.of(SOF_TOPIC, "s-2", "after-sof"));

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && sofHandled.size() < 2) {
            Thread.sleep(20);
        }
        ext.awaitIdle(SOF_TOPIC, Duration.ofSeconds(5));
        assertThat(sofHandled).containsExactlyInAnyOrder("sof-1", "after-sof");
    }

    @Test
    void m12HighClaimsFromNormalRetriesOrLaterDoesNotTriggerFalseCrashLoopDeadLetterOnSingleNodeDeath() throws Exception {
        try (Connection conn = ext.dataSource().getConnection()) {
            long deadNode;
            try (PreparedStatement ps = conn.prepareStatement("SELECT varde._register_node('m12-dead', 100)")) {
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    deadNode = rs.getLong(1);
                }
            }
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.node SET expires_at = now() - interval '1 minute' WHERE id = ?")) {
                ps.setLong(1, deadNode);
                ps.executeUpdate();
            }
            long tid;
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT varde.push('m12-topic', 'poll-1', '\\x31'::bytea, 'text')")) {
                rs.next();
                tid = rs.getLong(1);
            }
            // Simulate a long-lived polling task with 25 normal claims (e.g. Decision.later()) but 0 lease_requeues
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.run_queue SET state = 1, node_id = ?, claims = 25, lease_requeues = 0 WHERE task_id = ?")) {
                ps.setLong(1, deadNode);
                ps.setLong(2, tid);
                ps.executeUpdate();
            }
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT requeued FROM varde._promote_and_expire(500)")) {
                rs.next();
                assertThat(rs.getInt(1)).isGreaterThanOrEqualTo(1);
            }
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
