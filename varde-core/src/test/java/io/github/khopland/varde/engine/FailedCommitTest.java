package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdmin.AttemptError;
import io.github.khopland.varde.VardeAdmin.DeadLetterTask;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/** What a task does as it commits may fail. That is a failed attempt like any other, with its own error. */
class FailedCommitTest {

    private static HikariDataSource ds;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(8);
        TestDb.update(ds, "CREATE TABLE writes (task text NOT NULL)");
        TestDb.update(ds, "CREATE TABLE one_each (task text UNIQUE DEFERRABLE INITIALLY DEFERRED)");
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    private static TopicOptions options(int batchSize) {
        return TopicOptions.builder().concurrency(1).batchSize(batchSize).pollInterval(Duration.ofMillis(20)).succeededRetentionDays(1)
            .retryPolicy(RetryPolicy.standard().attempts(3).withBackoff(Duration.ofMillis(200), Duration.ofMillis(200))
                .deadLetterAt(IllegalArgumentException.class)).build();
    }

    private static Varde.Builder node(String topic, int batchSize, TaskHandler<String> handler) {
        return Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false)
            .internalTopic(InternalTopic.of(topic, TestDb.STRING, options(batchSize), handler));
    }

    private static List<Long> push(Varde varde, String topic, String... keys) {
        return varde.pushAll(List.of(keys).stream().map(key -> TaskDraft.ofInternal(topic, TestDb.STRING, key, "v")).toList())
            .stream().map(r -> r.taskId()).toList();
    }

    private static DeadLetterTask awaitDeadLetter(Varde varde, String topic) throws InterruptedException {
        TestDb.await(() -> !varde.admin().topic(topic).deadLetters(5).isEmpty());
        return varde.admin().topic(topic).deadLetters(5).getFirst();
    }

    private static void awaitDone(Varde varde, String topic) throws InterruptedException {
        TestDb.await(() -> {
            VardeAdmin.TopicStats stats = varde.admin().topic(topic).stats();
            return stats.ready() + stats.active() + stats.scheduled() == 0;
        });
    }

    private static void insert(Connection conn, String table, String task) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("INSERT INTO " + table + " VALUES ('" + task + "')");
        }
    }

    private static long writes(String like) throws SQLException {
        return TestDb.query(ds, "SELECT count(*) FROM writes WHERE task LIKE '" + like + "'");
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 10 })
    void aFailingHookUsesUpTheAttemptsAndWaitsBetweenThem(int batchSize) throws Exception {
        String topic = "hook-" + batchSize;
        AtomicInteger runs = new AtomicInteger();
        TestDb.seed(ds, topic, options(batchSize), "bad", "good");
        try (Varde varde = node(topic, batchSize, task -> {
            runs.addAndGet(task.identifier().equals("bad") ? 1 : 0);
            task.onCommit(conn -> {
                insert(conn, "writes", topic + task.identifier());
                if (task.identifier().equals("bad")) {
                    throw new IllegalStateException("hook " + task.failures());
                }
            });
            return Decision.success();
        }).build()) {
            varde.start();
            DeadLetterTask dead = awaitDeadLetter(varde, topic);

            assertThat(dead.identifier()).isEqualTo("bad");
            assertThat(runs).hasValue(3);
            List<AttemptError> errors = varde.admin().attemptErrors(dead.taskId());
            assertThat(errors).extracting(AttemptError::attempt).containsExactly(3, 2, 1);
            assertThat(errors).extracting(AttemptError::error).as("the hook's own errors").satisfiesExactly(
                e -> assertThat(e).contains("hook 2"), e -> assertThat(e).contains("hook 1"), e -> assertThat(e).contains("hook 0"));
            assertThat(errors.getFirst().trace()).startsWith("java.lang.IllegalStateException: hook 2\n\tat " + getClass().getName());
            for (int i = 0; i < 2; i++) {
                assertThat(Duration.between(errors.get(i + 1).failedAt(), errors.get(i).failedAt())).as("the wait before the next attempt")
                    .isGreaterThanOrEqualTo(Duration.ofMillis(150));
            }
            assertThat(writes(topic + "bad")).as("what a failed attempt wrote is undone").isZero();
            assertThat(writes(topic + "good")).as("the others of the batch commit").isEqualTo(1);
        }
    }

    @Test
    void codeInAHookHearsHowItsTransactionEnded() throws Exception {
        List<String> heard = new CopyOnWriteArrayList<>();
        assertThat(TopicScope.afterCompletion(_ -> {})).as("outside of a hook").isFalse();
        try (Varde varde = node("hook-ends", 1, task -> {
            if (task.cursor() == null) {
                task.onCommit(_ -> TopicScope.afterCompletion(committed -> heard.add("cursor " + committed)));
                task.saveCursor("half");
            }
            task.onCommit(conn -> {
                insert(conn, "writes", "ends");
                boolean registered = TopicScope.afterCompletion(committed -> {
                    heard.add("task " + committed + ", writes " + unchecked(() -> writes("ends")));
                    throw new IllegalStateException("only logged");
                });
                assertThat(registered).isTrue();
                if (task.failures() == 0) {
                    throw new IllegalStateException("the first attempt fails");
                }
            });
            return Decision.success();
        }).build()) {
            varde.start();
            push(varde, "hook-ends", "k");
            TestDb.await(() -> heard.size() == 3);
            awaitDone(varde, "hook-ends");
            assertThat(heard).containsExactly("cursor true", "task false, writes 0", "task true, writes 1");
        }
    }

    private static <R> R unchecked(Callable<R> code) {
        try {
            return code.call();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void aHookThatRegistersAnotherFailsInsteadOfLosingIt() throws Exception {
        try (Varde varde = node("hook-in-hook", 1, task -> {
            task.onCommit(_ -> task.onCommit(conn -> insert(conn, "writes", "in-hook")));
            return Decision.success();
        }).build()) {
            varde.start();
            push(varde, "hook-in-hook", "k");
            assertThat(awaitDeadLetter(varde, "hook-in-hook").lastError())
                .contains("task.onCommit can't be called inside a task.onCommit hook");
        }
    }

    @Test
    void theRetryPolicyDecidesAboutAHooksException() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        try (Varde varde = node("hook-policy", 1, task -> {
            runs.incrementAndGet();
            task.onCommit(_ -> {
                throw new IllegalArgumentException("never works");
            });
            return Decision.success();
        }).build()) {
            varde.start();
            push(varde, "hook-policy", "k");
            assertThat(awaitDeadLetter(varde, "hook-policy").lastError()).contains("never works");
            assertThat(runs).hasValue(1);
        }
    }

    @Test
    void aWriteThatPostgresOnlyRefusesAtTheEndIsTheTasksOwnFailure() throws Exception {
        try (Varde varde = node("deferred", 1, task -> {
            task.onCommit(conn -> {
                insert(conn, "one_each", "same");
                insert(conn, "one_each", "same");
            });
            return Decision.success();
        }).build()) {
            varde.start();
            push(varde, "deferred", "k");
            assertThat(awaitDeadLetter(varde, "deferred").lastError()).contains("duplicate key");
        }
    }

    @Test
    void aFollowUpThatCanNotBePushedIsTheTasksOwnFailure() throws Exception {
        TestDb.update(ds, "ALTER TABLE varde.run_queue ADD CONSTRAINT no_refused CHECK (identifier <> 'refused')");
        try (Varde varde = node("follow-up", 1, task -> {
            task.pushAll(List.of(TaskDraft.ofInternal("next", TestDb.STRING, "refused", "v")));
            return Decision.success();
        }).build()) {
            varde.start();
            push(varde, "follow-up", "k");
            assertThat(awaitDeadLetter(varde, "follow-up").lastError()).contains("no_refused");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void aClaimContextsHookFailsOnlyTheTasksItFailsFor(boolean whenAsked) throws Exception {
        String topic = "context-" + whenAsked;
        TestDb.seed(ds, topic, options(10), "bad", "good");
        final class Context implements ClaimContext {
            @Override
            public CommitHook onCommit(List<? extends Task<?>> succeeded) {
                if (whenAsked) {
                    check(succeeded);
                }
                return _ -> check(succeeded);
            }

            private void check(List<? extends Task<?>> succeeded) {
                if (succeeded.stream().anyMatch(task -> task.identifier().equals("bad"))) {
                    throw new IllegalArgumentException("not this one");
                }
            }
        }
        try (Varde varde = node(topic, 10, _ -> Decision.success()).claimContext(
                ClaimContextRegistration.builder("context", (_, _) -> new Context()).bind(Context.class).topicNames(topic).build()).build()) {
            varde.start();
            DeadLetterTask dead = awaitDeadLetter(varde, topic);
            assertThat(dead.identifier()).isEqualTo("bad");
            assertThat(dead.lastError()).contains("not this one");
            awaitDone(varde, topic);
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.task_outcome WHERE outcome = 1 AND identifier = 'good' AND topic_id = "
                + "(SELECT id FROM varde.topic WHERE name = '" + topic + "')")).isEqualTo(1);
        }
    }

    @Test
    void aTaskThatThisNodeNoLongerHoldsIsNotFailed() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        AtomicInteger hooks = new AtomicInteger();
        try (Varde varde = node("taken", 1, task -> {
            if (runs.incrementAndGet() == 1) {
                // As another node does that takes this one for dead
                TestDb.update(ds, "UPDATE varde.run_queue SET claims = claims + 1 WHERE task_id = " + task.id());
            }
            task.onCommit(_ -> hooks.incrementAndGet());
            return Decision.success();
        }).heartbeatInterval(Duration.ofMillis(100)).nodeLease(Duration.ofSeconds(5)).build()) {
            varde.start();
            long id = push(varde, "taken", "k").getFirst();
            awaitDone(varde, "taken");
            assertThat(runs).as("the node noticed, and ran the task again").hasValue(2);
            assertThat(hooks).as("the hook does not run for a claim that is lost").hasValue(1);
            assertThat(varde.admin().attemptErrors(id)).isEmpty();
        }
    }
}
