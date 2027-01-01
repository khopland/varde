package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What {@code task.once}, {@code saveCursor} and {@code complete} save when the handler has a transaction, and when that rolls back. */
class OnceTransactionIsolationTest {

    private HikariDataSource ds;
    private final ThreadLocal<ManualTx> boundTx = new ThreadLocal<>();
    private final BlockingQueue<TaskEvent.Outcome> outcomes = new LinkedBlockingQueue<>();
    /** The scopes of pushes to "next" that are still open. */
    private final AtomicInteger openPushes = new AtomicInteger();
    private final VardeObserver observer = new VardeObserver() {
        @Override
        public void onEvent(TaskEvent event) {
            if (event instanceof TaskEvent.Outcome outcome && !outcome.run().topic().equals("next")) {
                outcomes.add(outcome);
            }
        }

        @Override
        public PushScope openPushScope(String topic) {
            boolean counts = topic.equals("next");
            openPushes.addAndGet(counts ? 1 : 0);
            return new PushScope() {
                @Override
                public Map<String, String> systemMeta() {
                    return Map.of();
                }

                @Override
                public void close() {
                    openPushes.addAndGet(counts ? -1 : 0);
                }
            };
        }
    };

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(10);
    }

    @AfterEach
    void closePool() {
        boundTx.remove();
        ds.close();
    }

    private ManualTx beginTx() throws SQLException {
        Connection conn = ds.getConnection();
        conn.setAutoCommit(false);
        ManualTx tx = new ManualTx(conn);
        boundTx.set(tx);
        return tx;
    }

    private Varde startNode(String topic, io.github.khopland.varde.TaskHandler<String> handler) {
        TopicOptions options = TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.none()).succeededRetentionDays(1).build();
        Varde varde = Varde.builder(ds).nodeName("once-tx").migrateSchema(false).listenNotifications(false)
            .transactionBinding(() -> Optional.ofNullable(boundTx.get()))
            .observer(observer).internalTopic(InternalTopic.producerOnly("next", TestDb.STRING, null))
            .internalTopic(InternalTopic.of(topic, TestDb.STRING, options, handler)).build();
        varde.start();
        return varde;
    }

    private long query(String sql) {
        try {
            return TestDb.query(ds, sql);
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }

    private String onceJsonFromOutcome(long taskId) throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT system_meta ->> 'once' FROM varde.task_outcome WHERE task_id = " + taskId)) {
            assertThat(rs.next()).isTrue();
            return rs.getString(1);
        }
    }

    /** H2: Another thread calling the same step while thread A's transaction is open must fail fast, not execute twice. */
    @Test
    void concurrentCallToSameStepWhilePendingThrowsInsteadOfRunningTwice() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        CountDownLatch finished = new CountDownLatch(1);
        try (Varde varde = startNode("once-h2", task -> {
            TopicScope.Context ctx = TopicScope.capture();
            CountDownLatch aSaved = new CountDownLatch(1);
            CountDownLatch bChecked = new CountDownLatch(1);
            try (ExecutorService exec = Executors.newThreadPerTaskExecutor(ctx.threadFactory(Thread.ofVirtual().factory()))) {
                Future<?> threadA = exec.submit(() -> {
                    try (ManualTx tx = beginTx()) {
                        String r = task.once("charge", String.class, () -> "pay-" + runs.incrementAndGet());
                        assertThat(r).isEqualTo("pay-1");
                        // Same thread calling again in its own open tx sees its pending result without re-running
                        assertThat(task.once("charge", String.class, () -> "pay-" + runs.incrementAndGet())).isEqualTo("pay-1");
                        aSaved.countDown();
                        assertThat(bChecked.await(10, TimeUnit.SECONDS)).isTrue();
                        tx.rollback();
                    }
                    return null;
                });
                Future<?> threadB = exec.submit(() -> {
                    assertThat(aSaved.await(10, TimeUnit.SECONDS)).isTrue();
                    assertThatThrownBy(() -> task.once("charge", String.class, () -> "pay-" + runs.incrementAndGet()))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("runs already");
                    bChecked.countDown();
                    return null;
                });
                threadA.get(10, TimeUnit.SECONDS);
                threadB.get(10, TimeUnit.SECONDS);
            }
            // After thread A rolled back, the step is no longer pending and can run once and commit
            assertThat(runs).hasValue(1);
            String afterRollback = task.once("charge", String.class, () -> "pay-" + runs.incrementAndGet());
            assertThat(afterRollback).isEqualTo("pay-2");
            assertThat(runs).hasValue(2);
            finished.countDown();
            return Decision.success();
        })) {
            varde.push(TaskDraft.ofInternal("once-h2", TestDb.STRING, "k", "v"));
            assertThat(finished.await(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    /** A rolled-back transaction's step must never leak into Postgres when another thread commits a different step. */
    @Test
    void rolledBackTransactionStepDoesNotLeakWhenAnotherThreadCommits() throws Exception {
        CountDownLatch finished = new CountDownLatch(1);
        try (Varde varde = startNode("once-iso", task -> {
            TopicScope.Context ctx = TopicScope.capture();
            CountDownLatch aSaved = new CountDownLatch(1);
            CountDownLatch aRolledBack = new CountDownLatch(1);
            try (ExecutorService exec = Executors.newThreadPerTaskExecutor(ctx.threadFactory(Thread.ofVirtual().factory()))) {
                Future<?> threadA = exec.submit(() -> {
                    try (ManualTx tx = beginTx()) {
                        assertThat(task.once("step-a", String.class, () -> "from-a")).isEqualTo("from-a");
                        aSaved.countDown();
                        TestDb.awaitLockWait(ds);
                        tx.rollback();
                    }
                    aRolledBack.countDown();
                    return null;
                });
                Future<?> threadB = exec.submit(() -> {
                    assertThat(aSaved.await(10, TimeUnit.SECONDS)).isTrue();
                    try (ManualTx tx = beginTx()) {
                        assertThat(task.once("step-b", String.class, () -> "from-b")).isEqualTo("from-b");
                        tx.commit();
                    }
                    return null;
                });
                threadA.get(10, TimeUnit.SECONDS);
                threadB.get(10, TimeUnit.SECONDS);
                assertThat(aRolledBack.await(10, TimeUnit.SECONDS)).isTrue();
            }
            finished.countDown();
            return Decision.success();
        })) {
            long id = varde.push(TaskDraft.ofInternal("once-iso", TestDb.STRING, "k", "v")).taskId();
            assertThat(finished.await(10, TimeUnit.SECONDS)).isTrue();
            TestDb.await(() -> query("SELECT count(*) FROM varde.task_outcome WHERE task_id = " + id) == 1);
            Map<String, String> persisted = HeadersJson.decode(onceJsonFromOutcome(id));
            assertThat(persisted).containsOnlyKeys("step-b");
        }
    }

    /** M3: Interleaved once() calls across two open transactions must not deadlock on a Java lock vs PG row lock. */
    @Test
    void interleavedTransactionsSavingDistinctStepsDoNotDeadlock() throws Exception {
        CountDownLatch finished = new CountDownLatch(1);
        try (Varde varde = startNode("once-m3", task -> {
            TopicScope.Context ctx = TopicScope.capture();
            CountDownLatch aSavedFirst = new CountDownLatch(1);
            try (ExecutorService exec = Executors.newThreadPerTaskExecutor(ctx.threadFactory(Thread.ofVirtual().factory()))) {
                Future<?> threadA = exec.submit(() -> {
                    try (ManualTx tx = beginTx()) {
                        assertThat(task.once("a", String.class, () -> "va")).isEqualTo("va");
                        aSavedFirst.countDown();
                        // Wait until thread B is blocked on Postgres's row lock for step "b"
                        TestDb.awaitLockWait(ds);
                        // Saving "c" in A's own transaction must proceed without blocking on any Java lock held by B
                        assertThat(task.once("c", String.class, () -> "vc")).isEqualTo("vc");
                        tx.commit();
                    }
                    return null;
                });
                Future<?> threadB = exec.submit(() -> {
                    assertThat(aSavedFirst.await(10, TimeUnit.SECONDS)).isTrue();
                    try (ManualTx tx = beginTx()) {
                        assertThat(task.once("b", String.class, () -> "vb")).isEqualTo("vb");
                        tx.commit();
                    }
                    return null;
                });
                threadA.get(10, TimeUnit.SECONDS);
                threadB.get(10, TimeUnit.SECONDS);
            }
            finished.countDown();
            return Decision.success();
        })) {
            long id = varde.push(TaskDraft.ofInternal("once-m3", TestDb.STRING, "k", "v")).taskId();
            assertThat(finished.await(10, TimeUnit.SECONDS)).isTrue();
            TestDb.await(() -> query("SELECT count(*) FROM varde.task_outcome WHERE task_id = " + id) == 1);
            Map<String, String> persisted = HeadersJson.decode(onceJsonFromOutcome(id));
            assertThat(persisted).containsOnlyKeys("a", "b", "c");
        }
    }

    /** L4: A step rolled back to a savepoint before the outer transaction commits must not stay cached in memory. */
    @Test
    void partialRollbackToSavepointDoesNotCacheStepInMemory() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        CountDownLatch finished = new CountDownLatch(1);
        try (Varde varde = startNode("once-l4", task -> {
            try (ManualTx tx = beginTx()) {
                Savepoint sp = tx.conn.setSavepoint("before-once");
                assertThat(task.once("charge", String.class, () -> "pay-" + runs.incrementAndGet())).isEqualTo("pay-1");
                tx.conn.rollback(sp);
                tx.partlyRolledBack = true;
                tx.commit();
            }
            // The savepoint undid the DB write; the next call must re-run instead of returning a stale cached result
            assertThat(task.once("charge", String.class, () -> "pay-" + runs.incrementAndGet())).isEqualTo("pay-2");
            assertThat(runs).hasValue(2);
            finished.countDown();
            return Decision.success();
        })) {
            varde.push(TaskDraft.ofInternal("once-l4", TestDb.STRING, "k", "v"));
            assertThat(finished.await(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    /** Concurrent once() saves reserve their encoded size before talking to Postgres so combined results cannot exceed 64 KB. */
    @Test
    void concurrentSavesCannotExceedTheMaxSizeLimit() {
        OnceResults results = new OnceResults(null);
        String big = "text " + "a".repeat(40 * 1024);
        assertThat(results.begin("step-1")).isNull();
        assertThat(results.begin("step-2")).isNull();
        // step-1 reserves 40 KB while its DB write is in flight
        results.committedWith("step-1", big);
        // step-2 trying to reserve another 40 KB concurrently must be refused
        assertThatThrownBy(() -> results.committedWith("step-2", big))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("has run, but its result can't be saved");
        // If step-1 fails and ends without committing, its reservation is released so step-2 can proceed
        results.end("step-1");
        assertThat(results.committedWith("step-2", big)).contains("step-2");
        results.end("step-2");
    }

    private static final String NEXT = "SELECT count(*) FROM varde.run_queue JOIN varde.topic t ON t.id = topic_id WHERE t.name = 'next'";

    private TaskEvent.Outcome outcomeOf(io.github.khopland.varde.TaskHandler<String> handler) throws InterruptedException {
        try (Varde varde = startNode("mail", handler)) {
            varde.push(TaskDraft.ofInternal("mail", TestDb.STRING, "k", "v"));
            return Objects.requireNonNull(outcomes.poll(10, TimeUnit.SECONDS), "the task has not ended");
        }
    }

    @Test
    void aTaskThatItsHandlerFinishedIsNotFinishedAgain() throws Exception {
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            try (ManualTx tx = beginTx()) {
                task.push(TaskDraft.ofInternal("next", TestDb.STRING, "n", "v"));
                task.complete();
                tx.commit();
            }
            throw new IllegalStateException("too late to count");
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(query(NEXT)).isEqualTo(1);
        assertThat(openPushes).hasValue(0);
    }

    @Test
    void whatASavedCursorWroteIsWrittenAgainAfterARollback() throws Exception {
        AtomicInteger hooks = new AtomicInteger();
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            task.onCommit(_ -> hooks.incrementAndGet());
            task.push(TaskDraft.ofInternal("next", TestDb.STRING, "n", "v"));
            try (ManualTx tx = beginTx()) {
                task.saveCursor("1");
                assertThat(hooks).hasValue(1);
                tx.rollback();
            }
            assertThat(openPushes).hasValue(1);
            assertThat(query(NEXT)).isZero();
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(hooks).hasValue(2);
        assertThat(query(NEXT)).isEqualTo(1);
        assertThat(openPushes).hasValue(0);
    }

    @Test
    void whatASavedCursorWroteIsWrittenOnce() throws Exception {
        AtomicInteger hooks = new AtomicInteger();
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            for (boolean own : new boolean[] {false, true}) {
                task.onCommit(_ -> hooks.incrementAndGet());
                task.push(TaskDraft.ofInternal("next", TestDb.STRING, "n" + own, "v"));
                if (own) {
                    try (ManualTx tx = beginTx()) {
                        task.saveCursor("2");
                        assertThat(openPushes).as("its transaction may still roll back").hasValue(1);
                        tx.commit();
                    }
                } else {
                    task.saveCursor("1");
                }
                assertThat(openPushes).hasValue(0);
            }
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(hooks).hasValue(2);
        assertThat(query(NEXT)).isEqualTo(2);
    }

    /** What the hook pushed is gone with that cursor. What the handler pushes afterwards is not. */
    @Test
    void aHandlerCanGoOnAfterACursorThatCouldNotBeSaved() throws Exception {
        AtomicInteger hooks = new AtomicInteger();
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            task.onCommit(_ -> {
                task.push(TaskDraft.ofInternal("next", TestDb.STRING, "hook", "v"));
                if (hooks.incrementAndGet() == 1) {
                    throw new IllegalStateException("not now");
                }
            });
            assertThatThrownBy(() -> task.saveCursor("1")).hasStackTraceContaining("not now");
            assertThat(openPushes).hasValue(0);
            task.push(TaskDraft.ofInternal("next", TestDb.STRING, "handler", "v"));
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(query(NEXT + " AND identifier = 'hook'")).isEqualTo(1);
        assertThat(query(NEXT + " AND identifier = 'handler'")).isEqualTo(1);
    }

    private final class ManualTx implements TransactionBinding.ActiveTransaction, AutoCloseable {
        final Connection conn;
        final List<Consumer<Boolean>> callbacks = new ArrayList<>();
        boolean partlyRolledBack;
        boolean finished;

        ManualTx(Connection conn) {
            this.conn = conn;
        }

        @Override
        public Optional<Connection> connection() {
            return Optional.of(conn);
        }

        @Override
        public void afterCommit(Runnable action) {
            callbacks.add(committed -> {
                if (committed) {
                    action.run();
                }
            });
        }

        @Override
        public void afterCompletion(Consumer<Boolean> action) {
            callbacks.add(action);
        }

        @Override
        public boolean rolledBackPartly() {
            return partlyRolledBack;
        }

        void commit() throws SQLException {
            conn.commit();
            finish(true);
        }

        void rollback() throws SQLException {
            conn.rollback();
            finish(false);
        }

        private void finish(boolean committed) {
            if (!finished) {
                finished = true;
                boundTx.remove();
                callbacks.forEach(c -> c.accept(committed));
            }
        }

        @Override
        public void close() throws SQLException {
            try {
                if (!finished) {
                    rollback();
                }
            } finally {
                boundTx.remove();
                conn.close();
            }
        }
    }
}
