package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetentionPurgeCallback;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.VardeEngine;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetentionPurgeCallbackTest {

    static final TopicRef<String> ORDERS = TopicRef.of("purge-orders", String.class);
    static final TopicRef<String> OTHER = TopicRef.of("purge-other", String.class);

    static final class OrdersHandler implements TopicHandler<String> {
        @Override
        public TopicRef<String> topic() {
            return ORDERS;
        }

        @Override
        public void configure(TopicOptions.Builder options) {
            options
                .retryPolicy(RetryPolicy.standard().attempts(1))
                .retention(Retention.defaults()
                    .withSucceeded(Duration.ofDays(1))
                    .withDeadLetters(Duration.ofDays(1)));
        }

        @Override
        public Decision handle(Task<String> task) {
            return "dead".equals(task.payload())
                ? Decision.deadLetter(new IllegalStateException("poison"))
                : Decision.success();
        }
    }

    static final class OtherHandler implements TopicHandler<String> {
        @Override
        public TopicRef<String> topic() {
            return OTHER;
        }
        @Override
        public void configure(TopicOptions.Builder options) {
            options.retention(Retention.defaults().withSucceeded(Duration.ofDays(1)));
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    private final List<RetentionPurgeCallback.PurgeBatch> globalBatches = new CopyOnWriteArrayList<>();
    private final List<RetentionPurgeCallback.PurgeBatch> ordersBatches = new CopyOnWriteArrayList<>();
    private final AtomicBoolean failCallback = new AtomicBoolean();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .handler(new OrdersHandler())
            .handler(new OtherHandler())
            .retentionPurgeCallback((conn, batch) -> {
                assertThat(conn.getAutoCommit()).isFalse();
                try (PreparedStatement ps = conn.prepareStatement(
                        "DELETE FROM side_task_audit WHERE task_id = ANY(?)")) {
                    ps.setArray(1, conn.createArrayOf("bigint", batch.taskIds().toArray(Long[]::new)));
                    ps.executeUpdate();
                }
                if (failCallback.get()) {
                    throw new SQLException("simulated side-table failure");
                }
                globalBatches.add(batch);
            })
            .retentionPurgeCallback(ORDERS, (conn, batch) -> ordersBatches.add(batch)));

    @BeforeEach
    void setupSideTable() throws Exception {
        globalBatches.clear();
        ordersBatches.clear();
        failCallback.set(false);
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS side_task_audit (task_id bigint PRIMARY KEY, note text NOT NULL)");
            st.execute("TRUNCATE TABLE side_task_audit");
        }
    }

    @Test
    void purgesOutcomesAndSideTableAtomicallyAndScopesPerTopicCallbacks() throws Exception {
        long oldOrderId = ext.varde().push(TaskDraft.of(ORDERS, "o-old", "ok")).taskId();
        long oldOtherId = ext.varde().push(TaskDraft.of(OTHER, "x-old", "ok")).taskId();
        ext.tester().drain(ORDERS);
        ext.tester().drain(OTHER);
        insertAudit(oldOrderId, "old-order");
        insertAudit(oldOtherId, "old-other");

        // Advance 2 days and run a fresh task that must NOT be purged yet
        ext.advanceClock(Duration.ofDays(2));
        long freshOrderId = ext.varde().push(TaskDraft.of(ORDERS, "o-fresh", "ok")).taskId();
        ext.tester().drain(ORDERS);
        insertAudit(freshOrderId, "fresh-order");

        VardeEngine engine = (VardeEngine) ext.varde();
        int purged = engine.purgeOnce();
        assertThat(purged).isEqualTo(2);

        // Global callback received both topics; topic-scoped callback received only purge-orders
        assertThat(globalBatches).hasSize(2);
        assertThat(globalBatches)
            .extracting(RetentionPurgeCallback.PurgeBatch::topic)
            .containsExactlyInAnyOrder("purge-orders", "purge-other");
        assertThat(globalBatches).allSatisfy(batch -> {
            assertThat(batch.target()).isEqualTo(RetentionPurgeCallback.Target.OUTCOME);
            assertThat(batch.outcome()).isEqualTo(VardeAdmin.Outcome.SUCCEEDED);
            assertThat(batch.cutoff()).isNotNull();
        });
        assertThat(ordersBatches)
            .hasSize(1)
            .first()
            .satisfies(batch -> {
                assertThat(batch.topic()).isEqualTo("purge-orders");
                assertThat(batch.taskIds()).containsExactly(oldOrderId);
            });

        // Side table cleaned up for old tasks only; fresh task remains
        assertThat(auditIds()).containsExactly(freshOrderId);

        // Second purge with nothing expired must not invoke callbacks
        globalBatches.clear();
        ordersBatches.clear();
        assertThat(engine.purgeOnce()).isZero();
        assertThat(globalBatches).isEmpty();
        assertThat(ordersBatches).isEmpty();
    }

    @Test
    void purgesExpiredDeadLettersAndInvokesCallbacks() throws Exception {
        long deadId = ext.varde().push(TaskDraft.of(ORDERS, "o-dead", "dead")).taskId();
        ext.tester().drain(ORDERS);
        insertAudit(deadId, "dead-order");

        ext.advanceClock(Duration.ofDays(2));
        VardeEngine engine = (VardeEngine) ext.varde();
        assertThat(engine.purgeOnce()).isEqualTo(1);

        assertThat(globalBatches)
            .hasSize(1)
            .first()
            .satisfies(batch -> {
                assertThat(batch.topic()).isEqualTo("purge-orders");
                assertThat(batch.target()).isEqualTo(RetentionPurgeCallback.Target.DEAD_LETTER);
                assertThat(batch.outcome()).isNull();
                assertThat(batch.taskIds()).containsExactly(deadId);
            });
        assertThat(ordersBatches).hasSize(1);
        assertThat(auditIds()).isEmpty();
        assertThat(ext.varde().admin().topic(ORDERS).deadLetters(10)).isEmpty();
    }

    @Test
    void callbackExceptionRollsBackBothVardeDeleteAndSideTableChanges() throws Exception {
        long taskId = ext.varde().push(TaskDraft.of(ORDERS, "o-rollback", "ok")).taskId();
        ext.tester().drain(ORDERS);
        insertAudit(taskId, "must-survive-rollback");

        ext.advanceClock(Duration.ofDays(2));
        VardeEngine engine = (VardeEngine) ext.varde();

        failCallback.set(true);
        assertThatThrownBy(engine::purgeOnce)
            .hasRootCauseMessage("simulated side-table failure");

        // Both Varde's task_outcome delete AND the callback's side-table delete were rolled back
        assertThat(outcomeExists(taskId)).isTrue();
        assertThat(auditIds()).containsExactly(taskId);
        assertThat(globalBatches).isEmpty();

        // Retry after transient failure clears succeeds and deletes both atomically
        failCallback.set(false);
        assertThat(engine.purgeOnce()).isEqualTo(1);
        assertThat(outcomeExists(taskId)).isFalse();
        assertThat(auditIds()).isEmpty();
    }

    @Test
    void validatesPurgeBatchInvariants() {
        Instant now = Instant.now();
        assertThatThrownBy(() -> new RetentionPurgeCallback.PurgeBatch(
            "t", RetentionPurgeCallback.Target.OUTCOME, null, List.of(1L), now))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RetentionPurgeCallback.PurgeBatch(
            "t", RetentionPurgeCallback.Target.DEAD_LETTER, VardeAdmin.Outcome.SUCCEEDED, List.of(1L), now))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RetentionPurgeCallback.PurgeBatch(
            "t", RetentionPurgeCallback.Target.OUTCOME, VardeAdmin.Outcome.SUCCEEDED, List.of(), now))
            .isInstanceOf(IllegalArgumentException.class);
    }

    private void insertAudit(long taskId, String note) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("INSERT INTO side_task_audit (task_id, note) VALUES (?, ?)")) {
            ps.setLong(1, taskId);
            ps.setString(2, note);
            ps.executeUpdate();
        }
    }

    private List<Long> auditIds() throws SQLException {
        List<Long> ids = new ArrayList<>();
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT task_id FROM side_task_audit ORDER BY task_id");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                ids.add(rs.getLong(1));
            }
        }
        return ids;
    }

    private boolean outcomeExists(long taskId) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM varde.task_outcome WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }
}
