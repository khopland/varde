package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Bugs that a review once found: a RuntimeException in a commit hook rolls back, a NUL in an error is stripped, a worker slot
 * survives any Throwable, a graceful stop commits what runs, and a handler can decide {@code Decision.cancelled()}.
 */
class ReviewRegressionTest {

    static final TopicRef<String> HOOK_ROLLBACK_TOPIC = TopicRef.of("rev-hook-rollback", String.class);
    interface HookRollbackTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return HOOK_ROLLBACK_TOPIC; }
    }

    static final TopicRef<String> ERROR_SURVIVE_TOPIC = TopicRef.of("rev-error-survive", String.class);
    interface ErrorSurviveTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return ERROR_SURVIVE_TOPIC; }
    }

    static final TopicRef<String> NUL_ERROR_TOPIC = TopicRef.of("rev-nul-error", String.class);
    interface NulErrorTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return NUL_ERROR_TOPIC; }
    }

    static final TopicRef<String> CANCEL_DECISION_TOPIC = TopicRef.of("rev-cancel-decision", String.class);
    interface CancelDecisionTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return CANCEL_DECISION_TOPIC; }
    }

    static final TopicRef<String> SOF_TOPIC = TopicRef.of("rev-sof", String.class);
    interface SofTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return SOF_TOPIC; }
    }

    static final TopicRef<String> FATAL_BATCH_TOPIC = TopicRef.of("rev-fatal-batch", String.class);
    interface FatalBatchTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return FATAL_BATCH_TOPIC; }
    }

    static final TopicRef<String> DRAIN_TOPIC = TopicRef.of("rev-drain", String.class);
    interface DrainTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return DRAIN_TOPIC; }
    }

    private final AtomicBoolean failHookOnce = new AtomicBoolean(true);
    private final AtomicInteger hookAttempts = new AtomicInteger();

    private final List<String> survivedPayloads = new CopyOnWriteArrayList<>();
    private final AtomicBoolean throwErrorOnce = new AtomicBoolean(true);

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
                    .retryPolicy(RetryPolicy.standard().withBackoff(Duration.ofMillis(10), Duration.ofMillis(10)).withMultiplier(1.0).withJitter(0.0).attempts(3))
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
        .handler(new SofTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1)
                    .batchSize(1)
                    .retryPolicy(RetryPolicy.standard().withBackoff(Duration.ofMillis(10), Duration.ofMillis(10)).withMultiplier(1.0).withJitter(0.0).attempts(3))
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
                    .retryPolicy(RetryPolicy.standard().withBackoff(Duration.ofMillis(10), Duration.ofMillis(10)).withMultiplier(1.0).withJitter(0.0).attempts(3))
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

        ext.varde().push(TaskDraft.of(HOOK_ROLLBACK_TOPIC, "hk-1", "v1"));

        // Attempt 1 throws in its CommitHook, so it is rolled back and counts as failed. Attempt 2 succeeds.
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && hookAttempts.get() < 2) {
            Thread.sleep(25);
        }
        ext.awaitIdle(HOOK_ROLLBACK_TOPIC, Duration.ofSeconds(5));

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
    void h1NulInErrorIsStripped() {
        // NUL characters in exception message must be stripped so Postgres dead_letter accepts it
        ext.varde().push(TaskDraft.of(NUL_ERROR_TOPIC, "n-1", "p"));
        ext.awaitIdle(NUL_ERROR_TOPIC, Duration.ofSeconds(5));
        var dls = ext.varde().admin().topic(NUL_ERROR_TOPIC).deadLetters(5);
        assertThat(dls).hasSize(1);
        assertThat(dls.getFirst().lastError()).contains("badnulmessage");
    }

    @Test
    void h2AssertionErrorInHandlerDoesNotKillWorkerSlot() throws Exception {
        ext.varde().push(TaskDraft.of(ERROR_SURVIVE_TOPIC, "e-1", "boom"));
        ext.varde().push(TaskDraft.of(ERROR_SURVIVE_TOPIC, "e-2", "after-boom"));

        // Wait for after-boom + the 10ms scheduled retry of boom to both finish
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && survivedPayloads.size() < 2) {
            Thread.sleep(20);
        }
        ext.awaitIdle(ERROR_SURVIVE_TOPIC, Duration.ofSeconds(5));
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
            engine.push(TaskDraft.of(DRAIN_TOPIC, "d-1", "work"));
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
    void m4DecisionCancelledRecordsCancelledOutcome() {
        ext.varde().push(TaskDraft.of(CANCEL_DECISION_TOPIC, "cd-1", "p"));
        ext.awaitIdle(CANCEL_DECISION_TOPIC, Duration.ofSeconds(5));
        var outcomes = ext.varde().admin().topic(CANCEL_DECISION_TOPIC).recentOutcomes(5);
        assertThat(outcomes).hasSize(1);
        assertThat(outcomes.getFirst().outcome()).isEqualTo(VardeAdmin.Outcome.CANCELLED);
    }

    @Test
    void haFatalErrorInBatchRetriesUnrunSiblingsInsteadOfCompletingThemAsSucceeded() throws Exception {
        // Push 3 tasks together so one claim loop takes them in a single batch (batchSize=3) and runs them in parallel.
        // Task 1 throws InternalError (fatal) and kills that loop. Siblings keep their own decisions; any sibling
        // without one is retried (never silently SUCCEEDED). The surviving loop then runs task 1 again.
        ext.varde().pushAll(List.of(
            TaskDraft.of(FATAL_BATCH_TOPIC, "fb-1", "fatal-first"),
            TaskDraft.of(FATAL_BATCH_TOPIC, "fb-2", "sibling-2"),
            TaskDraft.of(FATAL_BATCH_TOPIC, "fb-3", "sibling-3")
        ));

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && fatalBatchHandled.size() < 3) {
            Thread.sleep(20);
        }
        ext.awaitIdle(FATAL_BATCH_TOPIC, Duration.ofSeconds(5));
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
}
