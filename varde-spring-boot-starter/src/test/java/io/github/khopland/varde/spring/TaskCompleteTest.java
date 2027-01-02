package io.github.khopland.varde.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.junit.Chaos;
import io.github.khopland.varde.junit.CrashReport;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeAssertions;
import io.github.khopland.varde.junit.VardeExtension;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

/** {@link Task#complete} finishes a task in the transaction that its handler has open. */
@ExtendWith(OutputCaptureExtension.class)
class TaskCompleteTest {

    private static final TopicRef<String> PAY = TopicRef.of("complete.pay", String.class);
    private static final TopicRef<String> KEYED = TopicRef.of("complete.keyed", String.class);
    private static final TopicRef<String> BULK = TopicRef.of("complete.bulk", String.class);
    private static final TopicRef<String> SHARED = TopicRef.of("complete.shared", String.class);
    private static final TopicRef<String> NEXT = TopicRef.of("complete.next", String.class);

    private static final class NoContext implements ClaimContext {}

    private final AtomicReference<TaskHandler<String>> body = new AtomicReference<>(_ -> Decision.success());
    private final List<String> next = new CopyOnWriteArrayList<>();
    private final List<TaskEvent> events = new CopyOnWriteArrayList<>();
    private JdbcTemplate jdbc;
    private TransactionTemplate tx;
    private SpringTransactionBinding binding;

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(this::configure);

    private void configure(Varde.Builder varde) {
        varde.transactionBinding(() -> binding.current())
            .observer(new VardeObserver() {
                @Override
                public void onEvent(TaskEvent event) {
                    events.add(event);
                }
            })
            .topic(PAY, options -> options.retryPolicy(RetryPolicy.exponential(Duration.ofMillis(1), Duration.ofMillis(1)).attempts(3)),
                task -> body.get().handle(task))
            .topic(KEYED, options -> options.ordering(Ordering.SINGULAR), task -> body.get().handle(task))
            .topic(SHARED, options -> options.retryPolicy(RetryPolicy.none()), task -> body.get().handle(task))
            .topic(NEXT, task -> {
                next.add(task.identifier());
                return Decision.success();
            })
            .batchTopic(BULK, options -> options.batchSize(10), tasks -> {
                Map<Long, Decision> decisions = new LinkedHashMap<>();
                for (Task<String> task : tasks) {
                    if (task.payload().equals("completes")) {
                        write(task);
                    }
                }
                if (tasks.size() > 1) {
                    throw new IllegalStateException("the batch fails after two of its tasks have finished");
                }
                return decisions;
            })
            .claimContext(ClaimContextRegistration.builder("shared", (_, _) -> new NoContext()).bind(NoContext.class).topics(SHARED).build());
    }

    @BeforeEach
    void createTable() {
        jdbc = new JdbcTemplate(ext.dataSource());
        binding = new SpringTransactionBinding(ext.dataSource());
        DataSourceTransactionManager manager = new DataSourceTransactionManager(ext.dataSource());
        SpringTransactionBinding.watch(manager);
        tx = new TransactionTemplate(manager);
        jdbc.execute("CREATE TABLE payment (key text NOT NULL, how text NOT NULL)");
    }

    /** What a handler does in its transaction: writes of its own, a hook, a follow-up, and the end of the task. */
    private void write(Task<String> task) {
        tx.executeWithoutResult(_ -> {
            stage(task);
            task.complete();
        });
    }

    private void stage(Task<String> task) {
        jdbc.update("INSERT INTO payment VALUES (?, 'handler')", task.identifier());
        task.onCommit(conn -> hook(conn, task.identifier()));
        task.push(NEXT, task.identifier(), "x");
    }

    private static void hook(Connection conn, String key) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("INSERT INTO payment VALUES ('" + key + "', 'hook')");
        }
    }

    private List<String> payments(String key) {
        return jdbc.queryForList("SELECT how FROM payment WHERE key = ? ORDER BY 1", String.class, key);
    }

    private void run(TopicRef<String> topic, String... keys) {
        for (String key : keys) {
            ext.varde().push(topic, key, "x");
        }
        ext.tester().drain(topic);
        ext.tester().drain(NEXT);
    }

    private void assertDoneOnce(String key) {
        VardeAssertions.assertThat(ext).task(PAY, key).succeeded();
        assertThat(payments(key)).containsExactly("handler", "hook");
        assertThat(next).containsOnlyOnce(key);
    }

    @Test
    void theTaskIsDoneWhenTheTransactionCommits() {
        List<Integer> left = new CopyOnWriteArrayList<>();
        body.set(task -> {
            write(task);
            left.add(jdbc.queryForObject("SELECT count(*) FROM varde.run_queue WHERE task_id = ?", Integer.class, task.id()));
            return Decision.success();
        });
        run(PAY, "a", "b");
        assertDoneOnce("a");
        assertDoneOnce("b");
        assertThat(left).as("rows left right after the handler's own commit").containsExactly(0, 0);
        assertThat(events).filteredOn(e -> e instanceof TaskEvent.Completed done && done.run().topic().equals(PAY.name())).hasSize(2);
        assertThat(events).noneMatch(TaskEvent.LostClaim.class::isInstance);
    }

    @Test
    void nothingStaysWhenTheTransactionFails() {
        body.set(task -> {
            tx.executeWithoutResult(_ -> {
                stage(task);
                task.complete();
                if (task.failures() == 0) {
                    throw new IllegalStateException("the commit fails");
                }
            });
            return Decision.success();
        });
        run(PAY, "a");
        assertDoneOnce("a");
        assertThat(ext.tester().task(PAY, "a").failures()).isEqualTo(1);
    }

    @Test
    void successAfterARollbackIsAFailedAttempt() {
        body.set(task -> {
            tx.executeWithoutResult(status -> {
                stage(task);
                task.complete();
                status.setRollbackOnly();
            });
            return Decision.success();
        });
        run(PAY, "a");
        VardeAssertions.assertThat(ext).task(PAY, "a").deadLettered().withError(VardeException.class, "did not commit");
        assertThat(payments("a")).isEmpty();
        assertThat(next).isEmpty();
    }

    @Test
    void theHandlerMayTryAgainAfterARollback() {
        body.set(task -> {
            task.onCommit(conn -> hook(conn, task.identifier()));
            task.push(NEXT, task.identifier(), "x");
            for (boolean fails : new boolean[] {true, false}) {
                tx.executeWithoutResult(status -> {
                    jdbc.update("INSERT INTO payment VALUES (?, 'handler')", task.identifier());
                    task.complete();
                    if (fails) {
                        status.setRollbackOnly();
                    }
                });
            }
            return Decision.success();
        });
        run(PAY, "a");
        assertDoneOnce("a");
        assertThat(ext.tester().task(PAY, "a").failures()).isZero();
    }

    @Test
    void afterARollbackTheHandlerMayStillDecideOtherwise() {
        body.set(task -> {
            tx.executeWithoutResult(status -> {
                stage(task);
                task.complete();
                status.setRollbackOnly();
            });
            return Decision.filtered("not today");
        });
        run(PAY, "a");
        assertThat(ext.tester().task(PAY, "a").state()).isEqualTo("filtered");
        assertThat(payments("a")).isEmpty();
        assertThat(next).isEmpty();
    }

    @Test
    void whatTheHandlerDoesAfterTheCommitDoesNotCount(CapturedOutput output) {
        body.set(task -> {
            write(task);
            throw new IllegalStateException("too late");
        });
        run(PAY, "a");
        assertDoneOnce("a");
        assertThat(output).contains("had finished it with task.complete()").contains("too late");
    }

    @Test
    void nothingCanBeStagedOrSavedAfterwards() {
        List<Throwable> refused = new CopyOnWriteArrayList<>();
        body.set(task -> {
            tx.executeWithoutResult(_ -> {
                stage(task);
                task.complete();
                refusals(task, refused);
            });
            refusals(task, refused);
            return Decision.success();
        });
        run(PAY, "a");
        assertDoneOnce("a");
        assertThat(refused).hasSize(12).allSatisfy(e -> assertThat(e).isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("after task.complete(), which has to come last"));
    }

    private void refusals(Task<String> task, List<Throwable> refused) {
        List<TopicScope.ScopedAction<RuntimeException>> late = List.of(
            () -> task.push(NEXT, "late", "x"),
            () -> ext.varde().push(NEXT, "late", "x"),
            () -> task.onCommit(_ -> {}),
            () -> task.saveCursor("1"),
            () -> task.once("late", String.class, () -> "x"),
            task::complete);
        late.forEach(action -> {
            try {
                action.run();
            } catch (IllegalStateException e) {
                refused.add(e);
            }
        });
    }

    @Test
    void itNeedsATransactionAndIsRefusedInAHook() {
        List<String> refused = new CopyOnWriteArrayList<>();
        body.set(task -> {
            assertThatThrownBy(task::complete).isInstanceOf(IllegalStateException.class).hasMessageContaining("there is none");
            task.onCommit(_ -> {
                try {
                    task.complete();
                } catch (IllegalStateException e) {
                    refused.add(e.getMessage());
                }
            });
            return Decision.success();
        });
        run(PAY, "a");
        VardeAssertions.assertThat(ext).task(PAY, "a").succeeded();
        assertThat(refused).singleElement().asString().contains("inside a task.onCommit hook");
    }

    @Test
    void anAttemptThatHasLostTheTaskWritesNothing() {
        List<Throwable> thrown = new CopyOnWriteArrayList<>();
        body.set(task -> {
            if (thrown.isEmpty()) {
                jdbc.update("UPDATE varde.run_queue SET claims = claims + 1 WHERE task_id = ?", task.id()); // as if claimed again
                try {
                    write(task);
                } catch (VardeException e) {
                    thrown.add(e);
                    jdbc.update("UPDATE varde.run_queue SET claims = claims - 1 WHERE task_id = ?", task.id());
                    assertThat(payments(task.identifier())).isEmpty();
                    throw e;
                }
            }
            write(task);
            return Decision.success();
        });
        run(PAY, "a");
        assertThat(thrown).singleElement().satisfies(e -> assertThat(e).hasMessageContaining("no longer owned"));
        assertDoneOnce("a");
    }

    /** The handler may catch what a hook throws, and commit all the same. */
    @Test
    void aHookThatFailsLeavesTheTaskAsItWas() {
        body.set(task -> {
            boolean[] fails = {true};
            task.push(NEXT, task.identifier(), "x");
            task.onCommit(conn -> {
                hook(conn, task.identifier());
                if (fails[0]) {
                    throw new IllegalStateException("not now");
                }
            });
            tx.executeWithoutResult(_ -> {
                jdbc.update("INSERT INTO payment VALUES (?, 'handler')", task.identifier());
                assertThatThrownBy(task::complete).hasMessage("not now");
                assertThatThrownBy(() -> task.saveCursor("1")).hasMessage("not now");
            });
            assertThat(payments(task.identifier())).containsExactly("handler");
            assertThat(jdbc.queryForObject("SELECT count(*) FROM varde.run_queue WHERE task_id = ? AND system_meta ->> 'cursor' IS NULL",
                Integer.class, task.id())).isEqualTo(1);
            fails[0] = false;
            return Decision.success();
        });
        run(PAY, "a");
        assertDoneOnce("a");
    }

    private TransactionTemplate nested() {
        TransactionTemplate nested = new TransactionTemplate(tx.getTransactionManager());
        nested.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
        return nested;
    }

    private long completed() {
        return events.stream().filter(e -> e instanceof TaskEvent.Completed done && done.run().topic().equals(PAY.name())).count();
    }

    /** Runs {@code work} in a transaction of another manager on another database, as a method that writes an audit log might. */
    private void inAnotherManagersTransaction(Consumer<TransactionStatus> work) {
        try (EmbeddedVardePostgres.TestDatabase other = EmbeddedVardePostgres.createDatabase()) {
            DataSourceTransactionManager audit = new DataSourceTransactionManager(other.dataSource());
            SpringTransactionBinding.watch(audit);
            new TransactionTemplate(audit).executeWithoutResult(work);
        }
    }

    /** The task is written on the connection of the outer transaction, so the end of the inner one says nothing. */
    @ParameterizedTest
    @ValueSource(strings = {"complete", "saveCursor"})
    void aSaveInsideTheTransactionOfAnotherManagerWaitsForItsOwnTransaction(String how) {
        body.set(task -> {
            boolean first = task.failures() == 0;
            tx.executeWithoutResult(_ -> {
                inAnotherManagersTransaction(_ -> {
                    stage(task);
                    if (how.equals("complete")) {
                        task.complete();
                    } else {
                        task.saveCursor("1");
                    }
                });
                if (first) {
                    throw new IllegalStateException("the outer transaction rolls back");
                }
            });
            return Decision.success();
        });
        run(PAY, "a");
        assertDoneOnce("a");
        assertThat(ext.tester().task(PAY, "a").failures()).isEqualTo(1);
        assertThat(events).noneMatch(TaskEvent.LostClaim.class::isInstance);
    }

    /** Whatever the handler does about the rollback, what it has staged is not lost. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void whatWasSavedThereIsStagedAgainWhenItsOwnTransactionRollsBack(boolean toASavepoint) {
        body.set(task -> {
            tx.executeWithoutResult(all -> (toASavepoint ? nested() : tx).executeWithoutResult(part -> {
                inAnotherManagersTransaction(_ -> {
                    stage(task);
                    task.saveCursor("1");
                });
                (toASavepoint ? part : all).setRollbackOnly();
            }));
            jdbc.update("INSERT INTO payment VALUES (?, 'handler')", task.identifier());
            return Decision.success();
        });
        run(PAY, "a");
        assertDoneOnce("a");
    }

    /** The other way round: the task is finished, whatever becomes of the inner transaction. */
    @Test
    void aTaskIsDoneAlthoughTheTransactionOfAnotherManagerInsideRollsBack() {
        body.set(task -> {
            tx.executeWithoutResult(_ -> inAnotherManagersTransaction(status -> {
                stage(task);
                task.complete();
                status.setRollbackOnly();
            }));
            return Decision.success();
        });
        run(PAY, "a");
        assertDoneOnce("a");
        assertThat(ext.tester().task(PAY, "a").failures()).isZero();
        assertThat(completed()).isEqualTo(1);
    }

    /**
     * One thread's transaction goes back to a savepoint while another thread waits for the task's row. What the first had
     * saved is then up to the second, whose hook fails.
     */
    @ParameterizedTest
    @ValueSource(strings = {"complete", "saveCursor"})
    void aHookThatAnotherThreadPutBackFailsAndLeavesTheTaskAsItWas(String how) {
        body.set(task -> {
            AtomicInteger runs = new AtomicInteger();
            task.push(NEXT, task.identifier(), "x");
            task.onCommit(conn -> {
                hook(conn, task.identifier());
                if (runs.incrementAndGet() == 2) {
                    throw new IllegalStateException("not now");
                }
            });
            CompletableFuture<?> other = tx.execute(_ -> nested().execute(status -> {
                task.saveCursor("1");
                CompletableFuture<?> saves = CompletableFuture.runAsync(() -> tx.executeWithoutResult(_ -> {
                    jdbc.update("INSERT INTO payment VALUES (?, 'handler')", task.identifier());
                    assertThatThrownBy(() -> {
                        if (how.equals("complete")) {
                            task.complete();
                        } else {
                            task.saveCursor("2");
                        }
                    }).hasMessage("not now");
                }));
                awaitLockWait(saves);
                status.setRollbackOnly();
                return saves;
            }));
            Objects.requireNonNull(other).join();
            assertThat(jdbc.queryForObject("SELECT count(*) FROM varde.run_queue WHERE task_id = ? AND system_meta ->> 'cursor' IS NULL",
                Integer.class, task.id())).isEqualTo(1);
            assertThat(payments(task.identifier())).containsExactly("handler");
            return Decision.success();
        });
        run(PAY, "a");
        assertDoneOnce("a");
    }

    /** On a connection of its own, since a transaction sees the same {@code pg_stat_activity} until it ends. */
    private void awaitLockWait(CompletableFuture<?> waits) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            while (true) {
                try (ResultSet rs = st.executeQuery("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
                        + " AND datname = current_database()")) {
                    if (rs.next() && rs.getInt(1) > 0) {
                        return;
                    }
                }
                assertThat(waits).as("waits for the row").isNotDone();
                assertThat(System.nanoTime()).isLessThan(deadline);
                Thread.onSpinWait();
            }
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }

    /** Going back to a savepoint brings the task's row back, in a transaction that commits. */
    @Test
    void aTaskWhoseCompletionWasUndoneByASavepointRunsAgain() {
        List<Integer> attempts = new CopyOnWriteArrayList<>();
        body.set(task -> {
            attempts.add(task.claimToken());
            tx.executeWithoutResult(_ -> nested().executeWithoutResult(status -> {
                stage(task);
                task.complete();
                if (attempts.size() == 1) {
                    assertThat(completed()).isZero();
                    status.setRollbackOnly();
                }
            }));
            return Decision.success();
        });
        run(PAY, "a");
        assertThat(attempts).containsExactly(1, 2);
        assertDoneOnce("a");
        assertThat(completed()).as("only the attempt whose completion was kept").isEqualTo(1);
        assertThat(events).noneMatch(TaskEvent.LostClaim.class::isInstance);
    }

    /** The cursor and the follow-up are gone with the savepoint, but the handler goes on and succeeds. */
    @Test
    void aFollowUpThatASavepointUndidIsPushedWhenTheTaskSucceeds() {
        body.set(task -> {
            tx.executeWithoutResult(_ -> nested().executeWithoutResult(status -> {
                stage(task);
                task.saveCursor("1");
                status.setRollbackOnly();
            }));
            jdbc.update("INSERT INTO payment VALUES (?, 'handler')", task.identifier());
            return Decision.success();
        });
        run(PAY, "a");
        assertDoneOnce("a");
    }

    /** Whether all of it or a part rolls back. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void followUpsThatWereUndoneAreStillPushedInOrder(boolean toASavepoint) {
        body.set(task -> {
            tx.executeWithoutResult(all -> (toASavepoint ? nested() : tx).executeWithoutResult(part -> {
                for (String chunk : List.of("1", "2", "3")) {
                    task.push(NEXT, chunk, "x");
                    task.saveCursor(chunk);
                }
                (toASavepoint ? part : all).setRollbackOnly();
            }));
            return Decision.success();
        });
        run(PAY, "a");
        assertThat(events.stream().filter(TaskEvent.Pushed.class::isInstance).map(TaskEvent.Pushed.class::cast)
            .filter(pushed -> pushed.topic().equals(NEXT.name())).map(TaskEvent.Pushed::identifier)).containsExactly("1", "2", "3");
    }

    /** What was saved before the savepoint is kept, and must not be written again. */
    @Test
    void whatWasSavedBeforeTheSavepointIsWrittenOnce() {
        body.set(task -> {
            tx.executeWithoutResult(_ -> {
                stage(task);
                task.saveCursor("1");
                nested().executeWithoutResult(status -> {
                    jdbc.update("INSERT INTO payment VALUES (?, 'undone')", task.identifier());
                    assertThat(task.once("step", String.class, () -> "undone")).isEqualTo("undone");
                    status.setRollbackOnly();
                });
                assertThat(task.once("step", String.class, () -> "again")).isEqualTo("again");
            });
            return Decision.success();
        });
        run(PAY, "a");
        assertDoneOnce("a");
    }

    @Test
    void theNextTaskOfTheKeyStarts() {
        List<String> order = new CopyOnWriteArrayList<>();
        body.set(task -> {
            write(task);
            order.add(task.payload());
            return Decision.success();
        });
        IntStream.range(0, 5).forEach(i -> ext.varde().push(KEYED, "key", "p" + i));
        ext.tester().drain(KEYED);
        assertThat(order).containsExactly("p0", "p1", "p2", "p3", "p4");
    }

    @Test
    void aBatchThatItsLastTaskCompletesGoesOn() {
        body.set(task -> {
            write(task);
            return Decision.success();
        });
        ext.varde().batches().pushAll("import", List.of(TaskDraft.of(PAY, "a", "x"), TaskDraft.of(PAY, "b", "x")),
            TaskDraft.of(NEXT, "all-done", "x"));
        ext.tester().drain(PAY);
        ext.tester().drain(NEXT);
        assertThat(next).containsOnlyOnce("a", "b", "all-done");
    }

    @Test
    void aFailingBatchHandlerKeepsWhatItsTasksHaveFinished() {
        for (String key : List.of("a", "b", "c")) {
            ext.varde().push(BULK, key, key.equals("c") ? "waits" : "completes");
        }
        ext.tester().drain(BULK);
        ext.tester().drain(NEXT);
        assertThat(next).containsExactlyInAnyOrder("a", "b");
        assertThat(List.of("a", "b", "c")).allSatisfy(key -> VardeAssertions.assertThat(ext).task(BULK, key).succeeded());
        assertThat(ext.tester().task(BULK, "a").failures()).isZero();
        assertThat(ext.tester().task(BULK, "c").failures()).isEqualTo(1);
    }

    @Test
    void aTopicWithAClaimContextRefusesIt() {
        body.set(task -> {
            write(task);
            return Decision.success();
        });
        run(SHARED, "a");
        VardeAssertions.assertThat(ext).task(SHARED, "a").deadLettered().withError(IllegalStateException.class, "ClaimContext");
        assertThat(payments("a")).isEmpty();
    }

    // ---- the test kit ----

    @Test
    void theTestKitCanLoseItsCommit() {
        body.set(task -> {
            write(task);
            return Decision.success();
        });
        ext.tester().assertIdempotent(PAY, "a", "x", () -> assertThat(payments("a")).containsExactly("handler", "hook"));
        ext.tester().drain(NEXT);
        assertDoneOnce("a");
        assertThat(ext.tester().task(PAY, "a").failures()).isZero();
    }

    @Test
    void itSurvivesEveryCrash() {
        body.set(task -> {
            write(task);
            return Decision.success();
        });
        CrashReport report = ext.tester().assertSurvivesEveryCrash(run -> TaskDraft.of(PAY, "order-" + run, "x"), run -> {
            ext.tester().drain(NEXT);
            assertDoneOnce("order-" + run);
        });
        assertThat(report.points()).extracting(CrashReport.Point::place)
            .contains("before task.complete()", "after task.complete()", "before a commit", "after a commit");
        assertThat(report.skipped()).isEmpty();
    }

    @Test
    void itSurvivesChaos() {
        body.set(task -> {
            write(task);
            return Decision.success();
        });
        String[] keys = IntStream.range(0, 30).mapToObj(i -> "k" + i).toArray(String[]::new);
        ext.tester().withChaos(Chaos.seeded(7), () -> {
            for (String key : keys) {
                ext.varde().push(PAY, key, "x");
            }
            ext.tester().drain(PAY);
        });
        ext.tester().drain(NEXT);
        assertThat(keys).allSatisfy(this::assertDoneOnce);
    }
}
