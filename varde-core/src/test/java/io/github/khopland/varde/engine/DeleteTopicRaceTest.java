package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicInUseException;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import java.sql.Connection;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/** Deleting a topic that a transaction has just begun to use, which is not committed yet. */
class DeleteTopicRaceTest {

    private static final TopicRef<String> TARGET = TopicRef.of("target", String.class);

    private HikariDataSource ds;
    private VardeEngine varde;

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(5);
        varde = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).build();
        TestDb.seed(ds, "target", TopicOptions.defaults(), "seed");
        TestDb.update(ds, "DELETE FROM varde.run_queue");
    }

    @AfterEach
    void closePool() {
        varde.close();
        ds.close();
    }

    private void use(Connection conn, String use) throws Exception {
        TaskDraft<String> onComplete = TaskDraft.of(TARGET, "done", "v");
        switch (use) {
            case "onDeadLetter" ->
                varde.topicStore.ensure(conn, "source", TopicOptions.builder().onDeadLetter(TARGET).build());
            case "onComplete" -> varde.on(conn).batches().create("b").onComplete(onComplete).open();
            case "onComplete of a keyed batch" -> varde.on(conn).batches().create("b").key("k").onComplete(onComplete).openOrGet();
            default -> throw new AssertionError(use);
        }
    }

    /** Dead letters, or the batch, would push no task and say nothing. */
    @ParameterizedTest
    @ValueSource(strings = { "onDeadLetter", "onComplete", "onComplete of a keyed batch" })
    void aTopicThatIsAboutToBeUsedIsNotDeleted(String use) throws Exception {
        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            use(conn, use);
            CompletableFuture<?> deletion = CompletableFuture.runAsync(() -> varde.admin().topic(TARGET).delete());
            TestDb.await(() -> deletion.isDone() || isWaiting());
            assertThat(deletion).as("waits for the transaction").isNotDone();
            conn.commit();
            assertThatThrownBy(() -> deletion.get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(TopicInUseException.class);
        }
        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.topic WHERE name = 'target'")).isEqualTo(1);
    }

    private boolean isWaiting() {
        try {
            return TestDb.query(ds, "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database()") > 0;
        } catch (java.sql.SQLException e) {
            throw new AssertionError(e);
        }
    }

    /** Only whoever deletes the topic waits: not a node that starts with it, nor an operator who pauses it. */
    @Test
    void aTransactionThatUsesATopicHoldsUpNobodyElse() throws Exception {
        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            use(conn, "onComplete");
            assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
                varde.admin().topic(TARGET).pause();
                varde.tx.tx(other -> varde.topicStore.ensure(other, "target", TopicOptions.builder().settingsVersion(2).build()));
                varde.tx.tx(other -> varde.topicStore.referTo(other, "target"));
            });
            conn.commit();
        }
        assertThat(TestDb.query(ds, "SELECT settings_version FROM varde.topic WHERE name = 'target'")).isEqualTo(2);
    }
}
