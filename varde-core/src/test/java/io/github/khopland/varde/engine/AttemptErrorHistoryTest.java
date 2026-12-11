package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.AttemptError;
import io.github.khopland.varde.VardeAdmin.AttemptKind;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Per-attempt error history in {@code varde.task_attempt_error}. */
class AttemptErrorHistoryTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl("jdbc:postgresql://localhost:" + pg.getPort() + "/postgres");
        cfg.setUsername("postgres");
        cfg.setPassword("");
        cfg.setMaximumPoolSize(8);
        ds = new HikariDataSource(cfg);
        SchemaMigrator.migrate(ds);
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (ds != null) {
            ds.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    private static <T> Varde engine(String node, TopicRef<T> topic, TopicOptions options, TaskHandler<T> handler) {
        return Varde.builder(ds)
            .nodeName(node)
            .migrateSchema(false)
            .managePartitions(false)
            .listenNotifications(false)
            .topic(topic, options, handler)
            .build();
    }

    private static TopicOptions fastRetries(int attempts) {
        return TopicOptions.builder()
            .pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.standard().attempts(attempts).withBackoff(Duration.ofMillis(1), Duration.ofMillis(1)))
            .build();
    }

    @Test
    void everyFailedAttemptIsRecordedNewestFirstAndSurvivesTheDeadLetter() {
        TopicRef<String> topic = TopicRef.of("ae-history", String.class);
        TaskHandler<String> failing = t -> Decision.retry(new IllegalStateException("boom-" + t.failures()));
        try (Varde varde = engine("ae-history-node", topic, fastRetries(3), failing)) {
            varde.start();
            long id = varde.push(TaskDraft.of(topic, "k", "x")).taskId();
            await(() -> !varde.admin().deadLetters(topic, 5).isEmpty());

            List<AttemptError> history = varde.admin().attemptErrors(id);
            assertThat(history).extracting(AttemptError::attempt).containsExactly(3, 2, 1);
            assertThat(history).extracting(AttemptError::kind).containsOnly(AttemptKind.RETRY);
            assertThat(history.getFirst().error()).contains("boom-2");
            assertThat(history.getLast().error()).contains("boom-0");
            assertThat(history).extracting(AttemptError::node).containsOnly("ae-history-node");
            assertThat(history.get(0).failedAt()).isAfterOrEqualTo(history.get(1).failedAt());
        }
    }

    @Test
    void successWritesNoHistoryAndDirectDeadLetterIsLabelled() {
        TopicRef<String> topic = TopicRef.of("ae-kinds", String.class);
        TaskHandler<String> handler = t -> t.identifier().equals("ok")
            ? Decision.success()
            : Decision.deadLetter(new IllegalArgumentException("poison"));
        try (Varde varde = engine("ae-kinds-node", topic, fastRetries(5), handler)) {
            varde.start();
            long ok = varde.push(TaskDraft.of(topic, "ok", "x")).taskId();
            long bad = varde.push(TaskDraft.of(topic, "bad", "x")).taskId();
            await(() -> !varde.admin().deadLetters(topic, 5).isEmpty() && varde.admin().find(ok)
                .map(s -> s.state().equals("succeeded")).orElse(false));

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
    void historyIsCappedAtTheLatestTwentyAttempts() {
        TopicRef<String> topic = TopicRef.of("ae-cap", String.class);
        AtomicInteger runs = new AtomicInteger();
        TaskHandler<String> handler = t -> runs.incrementAndGet() <= 25
            ? Decision.retryUncounted(Duration.ZERO, new IllegalStateException("flaky-" + runs.get()))
            : Decision.success();
        try (Varde varde = engine("ae-cap-node", topic, fastRetries(5), handler)) {
            varde.start();
            long id = varde.push(TaskDraft.of(topic, "k", "x")).taskId();
            await(() -> runs.get() > 25 && varde.admin().find(id).map(s -> s.state().equals("succeeded")).orElse(false));

            List<AttemptError> history = varde.admin().attemptErrors(id);
            assertThat(history).hasSize(TaskCompleter.ATTEMPT_ERROR_CAP);
            assertThat(history.getFirst().attempt()).isEqualTo(25);
            assertThat(history.getLast().attempt()).isEqualTo(6);
            assertThat(history).extracting(AttemptError::kind).containsOnly(AttemptKind.UNCOUNTED_RETRY);
        }
    }

    @Test
    void pruneKeepsDeadLetteredHistoryAndDropsOldHistoryOfFinishedTasks() throws Exception {
        TopicRef<String> topic = TopicRef.of("ae-prune", String.class);
        AtomicInteger runs = new AtomicInteger();
        TaskHandler<String> handler = t -> {
            if (t.identifier().equals("dead")) {
                return Decision.deadLetter(new IllegalStateException("dead"));
            }
            return runs.incrementAndGet() == 1 ? Decision.retry(new IllegalStateException("once")) : Decision.success();
        };
        try (Varde varde = engine("ae-prune-node", topic, fastRetries(5), handler)) {
            varde.start();
            long finished = varde.push(TaskDraft.of(topic, "fine", "x")).taskId();
            long dead = varde.push(TaskDraft.of(topic, "dead", "x")).taskId();
            await(() -> !varde.admin().deadLetters(topic, 5).isEmpty()
                && varde.admin().find(finished).map(s -> s.state().equals("succeeded")).orElse(false));
            assertThat(varde.admin().attemptErrors(finished)).hasSize(1);

            // A recent failure is kept even after the task finished
            assertThat(((VardeEngine) varde).pruneAttemptErrorsOnce()).isZero();

            // Older than the topic's 7-day retention: the finished task's history goes, the dead letter's stays
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                st.execute("UPDATE varde.task_attempt_error SET failed_at = now() - interval '30 days'");
            }
            assertThat(((VardeEngine) varde).pruneAttemptErrorsOnce()).isEqualTo(1);
            assertThat(varde.admin().attemptErrors(finished)).isEmpty();
            assertThat(varde.admin().attemptErrors(dead)).hasSize(1);

            // Deleting the topic deletes its history
            varde.admin().discardDeadLetters(dead);
        }
        try (Varde admin = Varde.builder(ds).migrateSchema(false).managePartitions(false)
            .listenNotifications(false).processingEnabled(false).build()) {
            admin.start();
            assertThat(admin.admin().deleteTopic(topic.name())).isPresent();
            assertThat(countRows(topic.name())).isZero();
        }
    }

    private static long countRows(String topicName) throws Exception {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT count(*) FROM varde.task_attempt_error e
                 WHERE NOT EXISTS (SELECT 1 FROM varde.topic t WHERE t.id = e.topic_id)
                    OR e.topic_id IN (SELECT id FROM varde.topic WHERE name = ?)
                 """)) {
            ps.setString(1, topicName);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Condition not met within 15s");
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }
}
