package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.BatchContext;
import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link BatchContext#afterCommit(List)} across fast-path, general-path, fallback, and exception isolation. */
class BatchContextAfterCommitTest {

    @VardeName("ac-fast")
    interface FastTopic extends BatchTopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.batchSize(10).pollInterval(Duration.ofMillis(20)).retryPolicy(RetryPolicy.none());
        }
    }

    @VardeName("ac-general")
    interface GeneralTopic extends BatchTopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.batchSize(10).pollInterval(Duration.ofMillis(20)).retryPolicy(RetryPolicy.none());
        }
    }

    @VardeName("ac-fallback")
    interface FallbackTopic extends BatchTopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.batchSize(10).pollInterval(Duration.ofMillis(20)).retryPolicy(RetryPolicy.none());
        }
    }

    @VardeName("ac-iso")
    interface IsolationTopic extends BatchTopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.batchSize(10).pollInterval(Duration.ofMillis(20)).retryPolicy(RetryPolicy.none());
        }
    }

    @VardeName("ac-interrupted")
    interface InterruptedTopic extends BatchTopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.pollInterval(Duration.ofMillis(20)).retryPolicy(RetryPolicy.none());
        }
    }

    @VardeName("ac-lost")
    interface LostTopic extends BatchTopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.batchSize(10).pollInterval(Duration.ofMillis(20)).retryPolicy(RetryPolicy.none());
        }
    }

    static final class RecordingContext implements BatchContext {
        private final String prefix;
        private final List<String> events;
        private final Runnable afterHook;
        private final boolean failAfterCommit;

        RecordingContext(String prefix, List<String> events, Runnable afterHook, boolean failAfterCommit) {
            this.prefix = prefix;
            this.events = events;
            this.afterHook = afterHook;
            this.failAfterCommit = failAfterCommit;
        }

        @Override
        public void afterCommit(List<? extends Task<?>> succeeded) {
            events.add(prefix + "afterCommit:" + identifiers(succeeded));
            afterHook.run();
            if (failAfterCommit) {
                throw new IllegalStateException("post-commit boom");
            }
        }

        @Override
        public void close() {
            events.add(prefix + "close");
        }
    }

    static final class SecondContext implements BatchContext {
        private final List<String> events;

        SecondContext(List<String> events) {
            this.events = events;
        }

        @Override
        public void afterCommit(List<? extends Task<?>> succeeded) {
            events.add("ctx2-afterCommit:" + identifiers(succeeded));
        }

        @Override
        public void close() {
            events.add("ctx2-close");
        }
    }

    private final List<String> events = new CopyOnWriteArrayList<>();
    private final AtomicBoolean observedCommittedRow = new AtomicBoolean(false);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .batchContext(BatchContextRegistration.builder("fast-ctx", (_, _) ->
                new RecordingContext("", events, () -> {}, false))
            .bind(RecordingContext.class)
            .topicNames("ac-fast", "ac-fallback", "ac-lost")
            .build())
        .batchContext(BatchContextRegistration.builder("general-ctx", (_, _) ->
                new RecordingContext("", events, () -> observedCommittedRow.set(countAuditRows() == 2), false))
            .bind(RecordingContext.class)
            .topicNames("ac-general")
            .build())
        .batchContext(BatchContextRegistration.builder("iso-ctx-1", (_, _) ->
                new RecordingContext("ctx1-", events, () -> {}, true))
            .bind(RecordingContext.class)
            .topicNames("ac-iso")
            .build())
        .batchContext(BatchContextRegistration.builder("iso-ctx-2", (_, _) ->
                new SecondContext(events))
            .bind(SecondContext.class)
            .topicNames("ac-iso")
            .build())
        .batchContext(BatchContextRegistration.<SecondContext>builder("interrupted-ctx", (_, _) -> {
                Thread.currentThread().interrupt(); // as code does that catches the interrupt of the deadline
                throw new IllegalStateException("interrupted while opening");
            })
            .bind(SecondContext.class)
            .topicNames("ac-interrupted")
            .build())
        .handler((InterruptedTopic) _ -> Map.of())
        .handler((LostTopic) tasks -> {
            takeClaim("lost"); // as another node does that takes this one for dead
            return Map.of();
        })
        .handler((FastTopic) tasks -> {
            Map<Long, Decision> out = new LinkedHashMap<>();
            for (Task<String> t : tasks) {
                out.put(t.id(), Decision.success());
            }
            return out;
        })
        .handler((GeneralTopic) tasks -> {
            Map<Long, Decision> out = new LinkedHashMap<>();
            for (Task<String> t : tasks) {
                if (t.identifier().startsWith("ok-")) {
                    t.onCommit(conn -> insertAuditRow(conn, t.identifier()));
                    out.put(t.id(), Decision.success());
                } else {
                    out.put(t.id(), Decision.deadLetter(new IllegalStateException("nope")));
                }
            }
            return out;
        })
        .handler((FallbackTopic) tasks -> {
            Map<Long, Decision> out = new LinkedHashMap<>();
            for (Task<String> t : tasks) {
                t.onCommit(conn -> {
                    if (t.identifier().equals("boom")) {
                        throw new RuntimeException("simulated onCommit failure");
                    }
                    insertAuditRow(conn, t.identifier());
                });
                out.put(t.id(), Decision.success());
            }
            return out;
        })
        .handler((IsolationTopic) tasks -> {
            Map<Long, Decision> out = new LinkedHashMap<>();
            for (Task<String> t : tasks) {
                out.put(t.id(), Decision.success());
            }
            return out;
        })
    );

    @BeforeEach
    void createAuditTable() throws Exception {
        events.clear();
        observedCommittedRow.set(false);
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS ac_audit (id text PRIMARY KEY)");
            st.execute("TRUNCATE ac_audit");
        }
    }

    @Test
    void runsAfterCommitBeforeCloseOnFastPath() {
        ext.varde().push(TaskDraft.of(FastTopic.class, "a", "1"));
        ext.varde().push(TaskDraft.of(FastTopic.class, "b", "2"));

        ext.tester().drain(FastTopic.class);

        assertThat(events).containsExactly("afterCommit:[a, b]", "close");
    }

    @Test
    void runsAfterCommitWithOnlySucceededTasksAndSeesCommittedWrites() {
        ext.varde().push(TaskDraft.of(GeneralTopic.class, "ok-1", "1"));
        ext.varde().push(TaskDraft.of(GeneralTopic.class, "bad-1", "2"));
        ext.varde().push(TaskDraft.of(GeneralTopic.class, "ok-2", "3"));

        ext.tester().drain(GeneralTopic.class);

        assertThat(events).containsExactly("afterCommit:[ok-1, ok-2]", "close");
        assertThat(observedCommittedRow).isTrue();
    }

    @Test
    void skipsAfterCommitWhenNoTaskInBatchSucceeded() {
        ext.varde().push(TaskDraft.of(GeneralTopic.class, "bad-only", "1"));

        ext.tester().drain(GeneralTopic.class);

        assertThat(events).containsExactly("close");
    }

    @Test
    void fallbackPerTaskCommitOnlyNotifiesActuallyCommittedTasks() {
        ext.varde().push(TaskDraft.of(FallbackTopic.class, "good-1", "1"));
        ext.varde().push(TaskDraft.of(FallbackTopic.class, "boom", "2"));
        ext.varde().push(TaskDraft.of(FallbackTopic.class, "good-2", "3"));

        ext.tester().step(FallbackTopic.class);

        assertThat(events).containsExactly(
            "afterCommit:[good-1]",
            "afterCommit:[good-2]",
            "close"
        );
        assertThat(countAuditRows()).isEqualTo(2);
        assertThat(ext.varde().admin().topic(FallbackTopic.class).recentOutcomes(10))
            .extracting(VardeAdmin.CompletedTask::identifier)
            .containsExactlyInAnyOrder("good-1", "good-2");
    }

    @Test
    void runtimeExceptionInAfterCommitDoesNotAbortOtherContextsOrRollBackCommit() {
        ext.varde().push(TaskDraft.of(IsolationTopic.class, "iso-1", "1"));

        ext.tester().drain(IsolationTopic.class);

        // close() runs in reverse registration order after all afterCommit() hooks finish
        assertThat(events).containsExactly(
            "ctx1-afterCommit:[iso-1]",
            "ctx2-afterCommit:[iso-1]",
            "ctx2-close",
            "ctx1-close"
        );
        assertThat(ext.varde().admin().topic(IsolationTopic.class).recentOutcomes(10))
            .extracting(VardeAdmin.CompletedTask::outcome)
            .containsExactly(VardeAdmin.Outcome.SUCCEEDED);
    }

    @Test
    void aTaskWhoseClaimWasLostIsNotReportedAsCommitted() {
        ext.varde().push(TaskDraft.of(LostTopic.class, "kept", "1"));
        ext.varde().push(TaskDraft.of(LostTopic.class, "lost", "2"));

        ext.tester().step(LostTopic.class);

        assertThat(events).containsExactly("afterCommit:[kept]", "close");
    }

    @Test
    void anInterruptWhileAContextOpensDoesNotReachTheCommit() {
        ext.varde().push(TaskDraft.of(InterruptedTopic.class, "late", "1"));

        ext.tester().step(InterruptedTopic.class);

        assertThat(ext.varde().admin().topic(InterruptedTopic.class).deadLetters(10))
            .singleElement()
            .satisfies(d -> assertThat(d.lastError()).contains("interrupted while opening"));
    }

    private static List<String> identifiers(List<? extends Task<?>> tasks) {
        List<String> ids = new ArrayList<>(tasks.size());
        for (Task<?> t : tasks) {
            ids.add(t.identifier());
        }
        return ids;
    }

    private static void insertAuditRow(Connection conn, String id) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO ac_audit (id) VALUES (?)")) {
            ps.setString(1, id);
            ps.executeUpdate();
        }
    }

    private void takeClaim(String identifier) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "UPDATE varde.run_queue SET claims = claims + 1 WHERE identifier = ?")) {
            ps.setString(1, identifier);
            assertThat(ps.executeUpdate()).isEqualTo(1);
        }
    }

    private int countAuditRows() {
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM ac_audit")) {
            rs.next();
            return rs.getInt(1);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
