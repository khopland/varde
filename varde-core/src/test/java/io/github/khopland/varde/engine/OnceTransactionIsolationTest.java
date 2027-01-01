package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What {@code task.once}, {@code saveCursor} and {@code complete} save when the handler has a transaction, and when that rolls back. */
class OnceTransactionIsolationTest {

    private HikariDataSource ds;
    private final ThreadLocal<ManualTx> boundTx = new ThreadLocal<>();
    private final BlockingQueue<TaskEvent.Outcome> outcomes = new LinkedBlockingQueue<>();
    /** The scopes of pushes to "next" that are still open. */
    private final AtomicInteger openPushes = new AtomicInteger();
    private final List<String> announced = new CopyOnWriteArrayList<>();
    private final VardeObserver observer = new VardeObserver() {
        @Override
        public void onEvent(TaskEvent event) {
            if (event instanceof TaskEvent.Outcome outcome && !outcome.run().topic().equals("next")) {
                outcomes.add(outcome);
            } else if (event instanceof TaskEvent.Pushed push && push.topic().equals("next")) {
                announced.add(push.identifier());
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

    private static TopicOptions.Builder options() {
        return TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.none()).succeededRetentionDays(1);
    }

    private Varde.Builder node() {
        return Varde.builder(ds).nodeName("once-tx").migrateSchema(false).listenNotifications(false)
            .heartbeatInterval(Duration.ofMillis(100)).nodeLease(Duration.ofSeconds(30))
            .transactionBinding(() -> Optional.ofNullable(boundTx.get())).observer(observer);
    }

    private static Varde started(Varde varde) {
        varde.start();
        return varde;
    }

    private Varde startNode(String topic, TaskHandler<String> handler) {
        return started(node().internalTopic(InternalTopic.producerOnly("next", TestDb.STRING, null))
            .internalTopic(InternalTopic.of(topic, TestDb.STRING, options().build(), handler)).build());
    }

    private static TaskDraft<String> draft(String topic, String key) {
        return TaskDraft.ofInternal(topic, TestDb.STRING, key, "v");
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
                Savepoint sp = tx.savepoint();
                assertThat(task.once("charge", String.class, () -> "pay-" + runs.incrementAndGet())).isEqualTo("pay-1");
                tx.rollbackTo(sp);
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

    private TaskEvent.Outcome outcomeOf(TaskHandler<String> handler) throws InterruptedException {
        try (Varde varde = startNode("mail", handler)) {
            varde.push(draft("mail", "k"));
            return Objects.requireNonNull(outcomes.poll(10, TimeUnit.SECONDS), "the task has not ended");
        }
    }

    @Test
    void aTaskThatItsHandlerFinishedIsNotFinishedAgain() throws Exception {
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            try (ManualTx tx = beginTx()) {
                task.push(draft("next", "n"));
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
            task.push(draft("next", "n"));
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
                task.push(draft("next", "n" + own));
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
                task.push(draft("next", "hook"));
                if (hooks.incrementAndGet() == 1) {
                    throw new IllegalStateException("not now");
                }
            });
            assertThatThrownBy(() -> task.saveCursor("1")).hasStackTraceContaining("not now");
            assertThat(openPushes).hasValue(0);
            task.push(draft("next", "handler"));
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(query(NEXT + " AND identifier = 'hook'")).isEqualTo(1);
        assertThat(query(NEXT + " AND identifier = 'handler'")).isEqualTo(1);
    }

    @Test
    void aHookHearsHowTheHandlersTransactionEnded() throws Exception {
        List<String> heard = new CopyOnWriteArrayList<>();
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            for (String save : List.of("cursor", "task")) {
                task.onCommit(_ -> TopicScope.afterCompletion(committed -> heard.add(save + " " + committed)));
                for (boolean commits : new boolean[] {false, true}) {
                    try (ManualTx tx = beginTx()) {
                        if (save.equals("task")) {
                            task.complete();
                        } else {
                            task.saveCursor("1");
                        }
                        assertThat(heard).as("before it has ended").hasSize((save.equals("task") ? 2 : 0) + (commits ? 1 : 0));
                        if (commits) {
                            tx.commit();
                        } else {
                            tx.rollback();
                        }
                    }
                }
            }
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(heard).containsExactly("cursor false", "cursor true", "task false", "task true");
    }

    /** Each time the commit starts over, and when it gives up. */
    @Test
    void aHookHearsOfEachTryToSave() throws Exception {
        List<String> heard = new CopyOnWriteArrayList<>();
        AtomicInteger hooks = new AtomicInteger();
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            CommitHook hook = _ -> {
                int run = hooks.incrementAndGet();
                TopicScope.afterCompletion(committed -> heard.add(run + " " + committed));
                if (run == 1 || run == 5) {
                    throw new SQLException("could not serialize access", "40001");
                } else if (run == 3) {
                    throw new IllegalStateException("not now");
                }
            };
            task.onCommit(hook);
            task.saveCursor("1");
            assertThat(heard).containsExactly("1 false", "2 true");
            task.onCommit(hook);
            assertThatThrownBy(() -> task.saveCursor("2")).hasStackTraceContaining("not now");
            assertThat(heard).endsWith("2 true", "3 false");
            task.saveCursor("2");
            assertThat(heard).endsWith("3 false", "4 true");
            task.onCommit(hook);
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(heard).containsExactly("1 false", "2 true", "3 false", "4 true", "5 false", "6 true");
    }

    @Test
    void whatTheJvmThrowsAfterASaveReachesTheHandler() throws Exception {
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            task.onCommit(_ -> TopicScope.afterCompletion(_ -> {
                throw new OutOfMemoryError("simulated");
            }));
            try (ManualTx tx = beginTx()) {
                task.saveCursor("1");
                assertThatThrownBy(tx::commit).isInstanceOf(OutOfMemoryError.class);
            }
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
    }

    /** The hook fails, the handler catches that and commits what else it wrote: nothing of the task may be in there. */
    @Test
    void aHandlerCanCommitAfterItCouldNotFinishTheTask() throws Exception {
        List<String> heard = new CopyOnWriteArrayList<>();
        AtomicInteger hooks = new AtomicInteger();
        TestDb.update(ds, "CREATE TABLE written (k text)");
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            task.onCommit(_ -> {
                TopicScope.afterCompletion(committed -> heard.add("hook " + committed));
                task.push(draft("next", "hook"));
                if (hooks.incrementAndGet() == 1) {
                    throw new IllegalStateException("not now");
                }
            });
            try (ManualTx tx = beginTx()) {
                try (Statement st = tx.conn.createStatement()) {
                    st.execute("INSERT INTO written VALUES ('k')");
                }
                assertThatThrownBy(task::complete).hasMessage("not now");
                assertThat(heard).containsExactly("hook false");
                assertThat(openPushes).as("what the hook pushed is dropped").hasValue(0);
                tx.commit();
            }
            assertThat(query("SELECT count(*) FROM written")).isEqualTo(1);
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(heard).containsExactly("hook false", "hook true");
        assertThat(query(NEXT)).isEqualTo(1);
        assertThat(openPushes).hasValue(0);
    }

    @Test
    void whatFailedFirstIsToldWhenTheConnectionIsGoneToo() throws Exception {
        AtomicInteger hooks = new AtomicInteger();
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            task.onCommit(conn -> {
                if (hooks.incrementAndGet() == 1) {
                    try (Statement st = conn.createStatement()) {
                        assertThatThrownBy(() -> st.execute("SELECT pg_terminate_backend(pg_backend_pid())")).isInstanceOf(SQLException.class);
                    }
                    throw new IllegalStateException("the first failure");
                }
            });
            try (ManualTx tx = beginTx()) {
                assertThatThrownBy(task::complete).hasMessage("the first failure")
                    .satisfies(e -> assertThat(e.getSuppressed()).hasSize(1).hasOnlyElementsOfType(SQLException.class));
                tx.finished = true;
            }
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(hooks).hasValue(2);
    }

    /** The transaction committed, but not what finished the task, which is still this node's. */
    @Test
    void aTaskWhoseEndWasRolledBackToASavepointRunsAgain() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        List<String> heard = new CopyOnWriteArrayList<>();
        TopicOptions retried = options().retryPolicy(RetryPolicy.exponential(Duration.ofMillis(1), Duration.ofMillis(1))).build();
        try (Varde varde = started(node().internalTopic(InternalTopic.of("mail", TestDb.STRING, retried, task -> {
            if (runs.incrementAndGet() == 1) {
                task.onCommit(_ -> TopicScope.afterCompletion(committed -> heard.add("hook " + committed)));
                try (ManualTx tx = beginTx()) {
                    Savepoint before = tx.savepoint();
                    task.complete();
                    tx.rollbackTo(before);
                    tx.commit();
                }
            }
            return Decision.success();
        })).build())) {
            varde.push(draft("mail", "k"));
            assertThat(outcomes.poll(10, TimeUnit.SECONDS)).isInstanceOfSatisfying(TaskEvent.Retried.class,
                retry -> assertThat(retry.error()).hasMessageContaining("went back to a savepoint"));
            assertThat(outcomes.poll(10, TimeUnit.SECONDS)).isInstanceOf(TaskEvent.Completed.class);
            assertThat(runs).hasValue(2);
            assertThat(heard).containsExactly("hook false");
            assertThat(query("SELECT count(*) FROM varde.run_queue")).isZero();
        }
    }

    /** What the handler and its hook push is written when the task succeeds, once and in the order it was pushed. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void whatASavedCursorWroteIsWrittenLaterIfItIsUndone(boolean toASavepoint) throws Exception {
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            try (ManualTx tx = beginTx()) {
                Savepoint before = tx.savepoint();
                for (String chunk : List.of("1", "2")) {
                    task.push(draft("next", "handler " + chunk));
                    task.onCommit(_ -> task.push(draft("next", "hook " + chunk)));
                    task.saveCursor(chunk);
                }
                task.onCommit(_ -> task.push(draft("next", "hook alone")));
                task.saveCursor("3");
                if (toASavepoint) {
                    tx.rollbackTo(before);
                    tx.commit();
                } else {
                    tx.rollback();
                }
            }
            assertThat(announced).isEmpty();
            assertThat(openPushes).as("what the handler pushed waits").hasValue(2);
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(announced).containsExactly("handler 1", "handler 2", "hook 1", "hook 2", "hook alone");
        assertThat(query(NEXT)).isEqualTo(5);
        assertThat(openPushes).hasValue(0);
    }

    /** That save has not written it, so it must not take it for written either. */
    @Test
    void whatIsPutBackWhileAnotherThreadSavesIsNotLost() throws Exception {
        List<String> hooks = new CopyOnWriteArrayList<>();
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            CountDownLatch otherSaves = new CountDownLatch(1);
            CountDownLatch putBack = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread other = Thread.ofPlatform().daemon().unstarted(() -> {
                try {
                    task.onCommit(_ -> {
                        hooks.add("other");
                        otherSaves.countDown();
                        assertThat(await(putBack)).isTrue();
                    });
                    task.saveCursor("other");
                } catch (Throwable t) {
                    failure.set(t);
                }
            });
            try (ManualTx tx = beginTx()) {
                task.push(draft("next", "first"));
                task.onCommit(_ -> hooks.add("first"));
                task.saveCursor("first");
                other.start(); // and waits for the task's row
                tx.conn.rollback();
                assertThat(await(otherSaves)).isTrue();
                tx.finish(false);
            }
            putBack.countDown();
            assertThat(other.join(Duration.ofSeconds(10))).isTrue();
            assertThat(failure.get()).isNull();
            assertThat(announced).isEmpty();
            task.saveCursor("last");
            assertThat(announced).as("written once, and not again at the end").containsExactly("first");
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(hooks).containsExactly("first", "other", "first");
        assertThat(announced).containsExactly("first");
        assertThat(query(NEXT)).isEqualTo(1);
        assertThat(openPushes).hasValue(0);
    }

    /** It waits for the task's row, which the other transaction has, and gets what that one puts back. */
    @Test
    void theEndOfATaskHasWhatIsPutBackWhileItWaits() throws Exception {
        List<String> hooks = new CopyOnWriteArrayList<>();
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            Completer completer = new Completer(task);
            try (ManualTx tx = beginTx()) {
                task.push(draft("next", "first"));
                task.onCommit(_ -> hooks.add("first"));
                task.saveCursor("first");
                completer.thread.start();
                TestDb.await(() -> query("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
                    + " AND wait_event_type = 'Lock'") == 1);
                tx.finish(false);
                tx.conn.rollback();
            }
            completer.join();
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(hooks).containsExactly("first", "first");
        assertThat(announced).containsExactly("first");
        assertThat(query(NEXT)).isEqualTo(1);
        assertThat(openPushes).hasValue(0);
    }

    /** Then the end of the task has been written, and nothing comes after it. */
    @Test
    void whatIsPutBackTooLateIsNotLostInSilence() throws Exception {
        CountDownLatch completes = new CountDownLatch(1);
        CountDownLatch putBack = new CountDownLatch(1);
        try (CapturedLog log = new CapturedLog()) {
            TaskEvent.Outcome outcome = outcomeOf(task -> {
                Completer completer = new Completer(task);
                try (ManualTx tx = beginTx()) {
                    task.push(draft("next", "first"));
                    task.saveCursor("first");
                    task.onCommit(_ -> {
                        completes.countDown();
                        assertThat(await(putBack)).isTrue();
                    });
                    completer.thread.start();
                    tx.conn.rollback();
                    assertThat(await(completes)).isTrue();
                    tx.finish(false);
                }
                putBack.countDown();
                completer.join();
                return Decision.success();
            });
            assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
            assertThat(log.text()).contains("is done without 0 of its commit hooks and 1 of its follow-up pushes");
        }
        TestDb.await(() -> openPushes.get() == 0);
    }

    /** Another thread of the handler that finishes the task, in a transaction of its own. */
    private final class Completer {
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final Thread thread;

        Completer(Task<String> task) {
            thread = Thread.ofPlatform().daemon().unstarted(() -> {
                try (ManualTx tx = beginTx()) {
                    task.complete();
                    tx.commit();
                } catch (Throwable t) {
                    failure.set(t);
                }
            });
        }

        void join() throws InterruptedException {
            assertThat(thread.join(Duration.ofSeconds(10))).isTrue();
            assertThat(failure.get()).isNull();
        }
    }

    private static boolean await(CountDownLatch latch) {
        try {
            return latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    /** The same transaction can still finish the task, with what went back to waiting. */
    @Test
    void aTaskCanFinishInTheTransactionThatWentBackToASavepoint() throws Exception {
        try (CapturedLog log = new CapturedLog()) {
            TaskEvent.Outcome outcome = outcomeOf(task -> {
                try (ManualTx tx = beginTx()) {
                    task.push(draft("next", "kept"));
                    task.saveCursor("1");
                    Savepoint before = tx.savepoint();
                    task.push(draft("next", "again"));
                    task.complete();
                    tx.rollbackTo(before);
                    assertThat(openPushes).hasValue(2);
                    task.complete();
                    tx.commit();
                }
                return Decision.success();
            });
            assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
            assertThat(log.text()).as("nothing was lost").doesNotContain("is done without");
        }
        assertThat(announced).containsExactly("kept", "again");
        assertThat(query(NEXT)).isEqualTo(2);
        assertThat(openPushes).hasValue(0);
    }

    /** That is what wakes a worker for it. */
    @Test
    void aFollowUpIsAnnouncedOnceItIsCommitted() throws Exception {
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            task.push(draft("next", "own"));
            assertThat(announced).isEmpty();
            task.saveCursor("1");
            assertThat(announced).containsExactly("own");
            for (String how : List.of("cursor", "complete")) {
                announced.clear();
                task.push(draft("next", how));
                try (ManualTx tx = beginTx()) {
                    if (how.equals("cursor")) {
                        task.saveCursor("2");
                    } else {
                        task.complete();
                    }
                    assertThat(announced).isEmpty();
                    tx.commit();
                }
                assertThat(announced).containsExactly(how);
            }
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(announced).containsExactly("complete");
    }

    /** The topic does without waiting for the disk, but the handler's own writes are in the same transaction. */
    @Test
    void aSavedCursorLeavesItToTheHandlersTransactionWhetherItWaitsForTheDisk() throws Exception {
        ds = TestDb.waitingForTheDisk(ds);
        BlockingQueue<String> waits = new LinkedBlockingQueue<>();
        try (Varde varde = started(node().internalTopic(InternalTopic.of("mail", TestDb.STRING,
                options().synchronousCommit(false).build(), task -> {
                    task.onCommit(conn -> waits.add("own " + TestDb.show(conn, "synchronous_commit")));
                    task.saveCursor("1");
                    try (ManualTx tx = beginTx()) {
                        task.saveCursor("2");
                        waits.add("bound " + TestDb.show(tx.conn, "synchronous_commit"));
                        tx.commit();
                    }
                    return Decision.success();
                })).build())) {
            varde.push(draft("mail", "k"));
            assertThat(outcomes.poll(10, TimeUnit.SECONDS)).isInstanceOf(TaskEvent.Completed.class);
            assertThat(waits).containsExactly("own off", "bound on");
        }
    }

    @Test
    void aBatchEndsWithATaskThatItsHandlerFinished() throws Exception {
        try (Varde varde = startNode("mail", task -> {
            try (ManualTx tx = beginTx()) {
                task.complete();
                tx.commit();
            }
            return Decision.success();
        })) {
            varde.batches().pushAll("mails", List.of(draft("mail", "k")), draft("next", "all done"));
            TestDb.await(() -> query(NEXT) == 1);
            assertThat(outcomes.poll(10, TimeUnit.SECONDS)).isInstanceOfSatisfying(TaskEvent.Completed.class,
                completed -> assertThat(completed.commitDuration()).isBetween(Duration.ZERO, Duration.ofMinutes(1)));
        }
    }

    @Test
    void tasksOfABatchCommitWhenTheHandlerFinishedAnotherOne() throws Exception {
        try (Varde varde = node().internalTopic(InternalTopic.batch("mail", TestDb.STRING, options().batchSize(2).build(), tasks -> {
            assertThat(tasks).hasSize(2);
            try (ManualTx tx = beginTx()) {
                tasks.getFirst().complete();
                tx.commit();
            }
            return Map.of();
        })).build()) {
            TestDb.seed(ds, "mail", options().batchSize(2).build(), "a", "b");
            varde.start();
            for (int i = 0; i < 2; i++) {
                assertThat(outcomes.poll(10, TimeUnit.SECONDS)).isInstanceOf(TaskEvent.Completed.class);
            }
            assertThat(query("SELECT count(*) FROM varde.run_queue")).isZero();
        }
    }

    @Test
    void aTaskIsNotFinishedByATransactionThatRolledBack() throws Exception {
        IllegalStateException own = new IllegalStateException("the handler's own");
        for (Decision decision : List.of(Decision.success(), Decision.deadLetter(own))) {
            TaskEvent.Outcome outcome = outcomeOf(task -> {
                try (ManualTx tx = beginTx()) {
                    task.complete();
                    tx.rollback();
                }
                return decision;
            });
            assertThat(outcome).isInstanceOfSatisfying(TaskEvent.DeadLettered.class, dead -> assertThat(dead.error())
                .hasMessageContaining(decision instanceof Decision.Success ? "did not commit, or went back to a savepoint" : "own"));
        }
    }

    /** It is done, but somebody should know. */
    @Test
    void whatAHandlerDecidesAfterItFinishedTheTaskIsLogged() throws Exception {
        List<Decision> decisions = List.of(Decision.success(), Decision.retry(new IllegalStateException("a retry")),
            Decision.deadLetter(new IllegalStateException("a dead letter")), Decision.suspend("a pause"));
        for (Decision decision : decisions) {
            try (CapturedLog log = new CapturedLog()) {
                assertThat(outcomeOf(task -> {
                    try (ManualTx tx = beginTx()) {
                        task.complete();
                        tx.commit();
                    }
                    return decision;
                })).isInstanceOf(TaskEvent.Completed.class);
                assertThat(log.lines("so what came afterwards does not count")).hasSize(decision instanceof Decision.Success ? 0 : 1);
                assertThat(log.text().lines().filter(line -> line.startsWith("java.lang.IllegalStateException: a "))).as("the cause")
                    .hasSize(decision instanceof Decision.Retry || decision instanceof Decision.DeadLetter ? 1 : 0);
            }
        }
    }

    @Test
    void nothingCanFollowATaskThatIsFinished() throws Exception {
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            for (String zero : List.of("\0", "a\0")) {
                assertThatThrownBy(() -> task.saveCursor(zero)).isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> task.once(zero, String.class, () -> {
                    throw new AssertionError("nobody could tell that it has run");
                })).isInstanceOf(IllegalArgumentException.class);
            }
            try (ManualTx tx = beginTx()) {
                List<TopicScope.ScopedAction<RuntimeException>> late = List.of(
                    () -> task.once("finishes", String.class, () -> {
                        task.complete();
                        return "x";
                    }),
                    task::complete, () -> task.saveCursor("1"), () -> task.once("late", String.class, () -> "x"),
                    () -> task.onCommit(_ -> {}), () -> task.push(draft("next", "late")));
                assertThat(late).allSatisfy(call -> assertThatThrownBy(call::run).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("after task.complete()"));
                tx.commit();
            }
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(query(NEXT)).isZero();
    }

    /** The second one waits until the first has written, and may then not do it once more. */
    @Test
    void onlyOneThreadOfAHandlerFinishesTheTask() throws Exception {
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            AtomicReference<Throwable> refused = new AtomicReference<>();
            Thread second = Thread.ofPlatform().daemon().unstarted(() -> {
                try (ManualTx _ = beginTx()) {
                    task.complete();
                } catch (Throwable t) {
                    refused.set(t);
                }
            });
            task.onCommit(_ -> {
                second.start();
                try {
                    TestDb.await(() -> second.getState() == Thread.State.WAITING);
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            });
            try (ManualTx tx = beginTx()) {
                task.complete();
                assertThat(second.join(Duration.ofSeconds(10))).isTrue();
                assertThat(refused.get()).isInstanceOf(IllegalStateException.class).hasMessageContaining("after task.complete()");
                tx.commit();
            }
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
    }

    /** The hook waits for that thread, which would wait for the hook's transaction. */
    @Test
    void aThreadOfAHookCannotFinishTheTask() throws Exception {
        AtomicReference<Throwable> refused = new AtomicReference<>();
        TaskEvent.Outcome outcome = outcomeOf(task -> {
            task.onCommit(_ -> {
                TopicScope.Context context = TopicScope.capture();
                Thread other = Thread.ofPlatform().daemon().start(() -> context.call(() -> {
                    try {
                        task.complete();
                    } catch (Throwable t) {
                        refused.set(t);
                    }
                    return "";
                }));
                try {
                    assertThat(other.join(Duration.ofSeconds(10))).isTrue();
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            });
            task.saveCursor("1");
            return Decision.success();
        });
        assertThat(outcome).isInstanceOf(TaskEvent.Completed.class);
        assertThat(refused.get()).isInstanceOf(IllegalStateException.class).hasMessageContaining("inside a task.onCommit hook");
    }

    /** As the test kit does it, which also hears where the handler has got to. */
    @Test
    void aTaskRunsAgainWhenItsNodeDiesAsTheHandlerFinishesIt() throws Exception {
        List<String> places = new CopyOnWriteArrayList<>();
        AtomicInteger commits = new AtomicInteger();
        try (VardeEngine varde = (VardeEngine) startNode("mail", task -> {
            try (ManualTx tx = beginTx()) {
                task.complete();
                tx.commit();
            }
            return Decision.success();
        })) {
            varde.testHooks.setProbe(new TaskProbe() {
                @Override
                public void reached(List<Task<?>> tasks, @Nullable String place) {
                    if (place != null && place.contains("complete")) {
                        places.add(place);
                    }
                }

                @Override
                public Fate commit(Task<?> task, Decision decision) {
                    return commits.incrementAndGet() == 1 ? Fate.LOST : Fate.KEPT;
                }
            });
            varde.push(draft("mail", "k"));
            assertThat(outcomes.poll(10, TimeUnit.SECONDS)).isInstanceOf(TaskEvent.Retried.class);
            assertThat(outcomes.poll(10, TimeUnit.SECONDS)).isInstanceOf(TaskEvent.Completed.class);
            assertThat(places).containsExactly("before task.complete()", "before task.complete()", "after task.complete()");
        }
    }

    private final class ManualTx implements TransactionBinding.ActiveTransaction, AutoCloseable {
        final Connection conn;
        final List<Consumer<Boolean>> callbacks = new ArrayList<>();
        final Map<Savepoint, Integer> savepoints = new HashMap<>();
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

        Savepoint savepoint() throws SQLException {
            Savepoint savepoint = conn.setSavepoint();
            savepoints.put(savepoint, callbacks.size());
            return savepoint;
        }

        void rollbackTo(Savepoint savepoint) throws SQLException {
            conn.rollback(savepoint);
            List<Consumer<Boolean>> undone = callbacks.subList(savepoints.get(savepoint), callbacks.size());
            List<Consumer<Boolean>> lastFirst = List.copyOf(undone).reversed();
            undone.clear();
            lastFirst.forEach(c -> c.accept(false));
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
                (committed ? callbacks : callbacks.reversed()).forEach(c -> c.accept(committed));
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
