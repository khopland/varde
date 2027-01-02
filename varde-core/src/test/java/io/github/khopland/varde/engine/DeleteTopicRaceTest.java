package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicInUseException;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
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
            case "a member of a batch" ->
                varde.on(conn).push(onComplete.toBuilder().batch(varde.batches().create("b").open()).build());
            case "onComplete of a keyed batch" -> varde.on(conn).batches().create("b").key("k").onComplete(onComplete).openOrGet();
            default -> throw new AssertionError(use);
        }
    }

    /** Dead letters, or the batch, would push no task and say nothing. */
    @ParameterizedTest
    @ValueSource(strings = { "onDeadLetter", "onComplete", "onComplete of a keyed batch", "a member of a batch" })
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

    /**
     * A push counts its tasks in the batch first. Were the topic deleted before they are in the queue, the batch would wait
     * for tasks that don't exist if the connection broke just then.
     */
    @Test
    void aTopicIsNotDeletedBetweenTheCountAndTheTasksOfABatch() throws Exception {
        long batch = varde.batches().create("b").open();
        TaskDraft<String> member = TaskDraft.of(TARGET, "k", "v").toBuilder().batch(batch).build();
        CompletableFuture<?> push;
        CompletableFuture<?> deletion;
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
             Connection other = ds.getConnection(); Statement st = other.createStatement()) {
            other.setAutoCommit(false);
            st.execute("SELECT 1 FROM varde.task_batch FOR UPDATE");
            push = CompletableFuture.runAsync(() -> varde.push(member), threads);
            TestDb.awaitLockWait(ds);
            deletion = CompletableFuture.runAsync(() -> varde.admin().topic(TARGET).delete(), threads);
            TestDb.await(() -> deletion.isDone() || waiting() == 2);
            assertThat(deletion).as("waits for the push").isNotDone();
            other.commit();
        }
        push.get(10, TimeUnit.SECONDS);
        assertThatThrownBy(() -> deletion.get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(TopicInUseException.class);
        assertThat(TestDb.query(ds, "SELECT total_count * 10 + pending_count FROM varde.task_batch")).isEqualTo(11);
        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE batch_id = " + batch)).isEqualTo(1);
    }

    /** The node that pushes still knows the id of the deleted topic. */
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void aPushToABatchAfterTheDeletionCreatesTheTopicAgain(boolean inTransaction) throws Exception {
        long batch = varde.batches().create("b").open();
        TaskDraft<String> member = TaskDraft.of(TARGET, "k", "v").toBuilder().batch(batch).build();
        varde.push(TaskDraft.of(TARGET, "k", "v"));
        TestDb.update(ds, "DELETE FROM varde.run_queue");
        TestDb.update(ds, "DELETE FROM varde.topic"); // nobody told this node
        if (inTransaction) {
            try (Connection conn = ds.getConnection()) {
                conn.setAutoCommit(false);
                varde.on(conn).push(member);
                conn.commit();
            }
        } else {
            varde.push(member);
        }
        assertThat(TestDb.query(ds, "SELECT total_count * 10 + pending_count FROM varde.task_batch")).isEqualTo(11);
        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id")).isEqualTo(1);
    }

    @Test
    void aPushToABatchDuringTheDeletionCreatesTheTopicAgain() throws Exception {
        long batch = varde.batches().create("b").open();
        TaskDraft<String> member = TaskDraft.of(TARGET, "k", "v").toBuilder().batch(batch).build();
        CompletableFuture<?> push;
        try (Connection other = ds.getConnection(); Statement st = other.createStatement()) {
            other.setAutoCommit(false);
            st.execute("DELETE FROM varde.topic");
            push = CompletableFuture.runAsync(() -> varde.push(member));
            TestDb.awaitLockWait(ds);
            other.commit();
        }
        push.get(10, TimeUnit.SECONDS);
        assertThat(TestDb.query(ds, "SELECT total_count * 10 + pending_count FROM varde.task_batch")).isEqualTo(11);
        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id")).isEqualTo(1);
    }

    private boolean isWaiting() {
        return waiting() > 0;
    }

    private long waiting() {
        try {
            return TestDb.query(ds, "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database()");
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
