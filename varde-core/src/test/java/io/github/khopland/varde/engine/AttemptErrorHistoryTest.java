package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.AttemptError;
import io.github.khopland.varde.VardeAdmin.AttemptKind;
import io.github.khopland.varde.extension.InternalTopic;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Per-attempt error history in {@code the task's row}. */
class AttemptErrorHistoryTest {

    private static HikariDataSource ds;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(8);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    private static Varde engine(String node, String topic, TopicOptions options, TaskHandler<String> handler) {
        return Varde.builder(ds)
            .nodeName(node)
            .migrateSchema(false)
            .listenNotifications(false)
            .internalTopic(InternalTopic.of(topic, String.class, options, handler))
            .build();
    }

    private static TopicOptions fastRetries(int attempts) {
        return TopicOptions.builder()
            .pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.standard().attempts(attempts).withBackoff(Duration.ofMillis(1), Duration.ofMillis(1)))
            .build();
    }

    @Test
    void everyFailedAttemptIsRecordedNewestFirstAndSurvivesTheDeadLetter() throws Exception {
        String topic = "ae-history";
        TaskHandler<String> failing = t -> Decision.retry(new IllegalStateException("boom-" + t.failures()));
        try (Varde varde = engine("ae-history-node", topic, fastRetries(3), failing)) {
            varde.start();
            long id = varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, "k", "x")).taskId();
            TestDb.await(() -> !varde.admin().topic(topic).deadLetters(5).isEmpty());

            List<AttemptError> history = varde.admin().attemptErrors(id);
            assertThat(history).extracting(AttemptError::attempt).containsExactly(3, 2, 1);
            assertThat(history).extracting(AttemptError::kind).containsOnly(AttemptKind.RETRY);
            assertThat(history.getFirst().error()).contains("boom-2");
            assertThat(history.getLast().error()).contains("boom-0");
            assertThat(history).extracting(AttemptError::node).containsOnly("ae-history-node");
            assertThat(history.getFirst().trace()).startsWith("java.lang.IllegalStateException: boom-2\n\tat " + getClass().getName());
            assertThat(history.subList(1, 3)).as("only the latest attempt's is kept").allSatisfy(e -> assertThat(e.trace()).isNull());
            assertThat(history.get(0).failedAt()).isAfterOrEqualTo(history.get(1).failedAt());
        }
    }

    @Test
    void successWritesNoHistoryAndDirectDeadLetterIsLabelled() throws Exception {
        String topic = "ae-kinds";
        TaskHandler<String> handler = t -> t.identifier().equals("ok")
            ? Decision.success()
            : Decision.deadLetter(new IllegalArgumentException("poison"));
        try (Varde varde = engine("ae-kinds-node", topic, fastRetries(5), handler)) {
            varde.start();
            long ok = varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, "ok", "x")).taskId();
            long bad = varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, "bad", "x")).taskId();
            TestDb.await(() -> !varde.admin().topic(topic).deadLetters(5).isEmpty() && varde.admin().find(ok).isEmpty());

            assertThat(varde.admin().attemptErrors(ok)).isEmpty();
            assertThat(varde.admin().attemptErrors(bad))
                .singleElement()
                .satisfies(e -> {
                    assertThat(e.kind()).isEqualTo(AttemptKind.DEAD_LETTER);
                    assertThat(e.error()).contains("poison");
                });
        }
    }

    @Test
    void aTaskThatFailsOnceKeepsNoStackTraceAndOneThatGoesOnFailingDoes() throws Exception {
        String topic = "ae-trace";
        AtomicInteger runs = new AtomicInteger();
        TaskHandler<String> handler = _ -> Decision.retryAfter(Duration.ofHours(1), new IllegalStateException("run " + runs.incrementAndGet()));
        try (Varde varde = engine("ae-trace-node", topic, fastRetries(5), handler)) {
            varde.start();
            long id = varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, "k", "x")).taskId();
            TestDb.await(() -> varde.admin().attemptErrors(id).size() == 1);
            assertThat(varde.admin().attemptErrors(id).getFirst().trace()).isNull();

            varde.admin().topic(topic).tasks(id).runNow();
            TestDb.await(() -> varde.admin().attemptErrors(id).size() == 2);
            assertThat(varde.admin().attemptErrors(id).getFirst().trace()).contains("IllegalStateException: run 2", getClass().getName());
        }
    }

    @Test
    void historyIsCappedAtTheLatestTwentyAttempts() throws Exception {
        String topic = "ae-cap";
        AtomicInteger runs = new AtomicInteger();
        TaskHandler<String> handler = t -> runs.incrementAndGet() <= 25
            ? Decision.retryUncounted(Duration.ZERO, new IllegalStateException("flaky-" + runs.get()))
            : Decision.success();
        TopicOptions options = fastRetries(5).toBuilder().succeededRetentionDays(7).build();
        try (Varde varde = engine("ae-cap-node", topic, options, handler)) {
            varde.start();
            long id = varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, "k", "x")).taskId();
            TestDb.await(() -> isFinished(id));

            List<AttemptError> history = varde.admin().attemptErrors(id);
            assertThat(history).hasSize(20);
            assertThat(history.getFirst().attempt()).isEqualTo(25);
            assertThat(history.getLast().attempt()).isEqualTo(6);
            assertThat(history).extracting(AttemptError::kind).containsOnly(AttemptKind.UNCOUNTED_RETRY);
        }
    }

    @Test
    void theHistoryGoesWithTheTask() throws Exception {
        String topic = "ae-prune";
        TaskHandler<String> handler = t -> t.identifier().equals("dead") ? Decision.deadLetter(new IllegalStateException("dead"))
            : t.failures() == 0 ? Decision.retry(new IllegalStateException("once")) : Decision.success();
        TopicOptions options = fastRetries(5).toBuilder().succeededRetentionDays(7).build();
        try (Varde varde = engine("ae-prune-node", topic, options, handler)) {
            varde.start();
            long fine = varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, "fine", "x")).taskId();
            long dead = varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, "dead", "x")).taskId();
            TestDb.await(() -> isFinished(fine) && isFinished(dead));
            assertThat(varde.admin().attemptErrors(fine)).hasSize(1);

            TestDb.update(ds, "UPDATE varde.task_outcome SET completed_at = now() - interval '30 days'");
            TestDb.await(() -> {
                ((VardeEngine) varde).purgeOnce(); // unless the node's own housekeeping is at it already
                return varde.admin().attemptErrors(fine).isEmpty();
            });
            assertThat(varde.admin().attemptErrors(dead)).hasSize(1);
        }
    }

    private static boolean isFinished(long task) {
        try {
            return TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE task_id = " + task) == 0;
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }
}
