package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Optional;
import java.util.function.BooleanSupplier;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link TopicAdmin#delete()}: removes a retired topic with its dead letters, outcomes and task bodies,
 * and refuses while the topic is registered locally, has queued tasks, or is targeted by a recurring schedule.
 */
class AdminDeleteTopicTest {

    private static final String LIVE_NAME = "delete-live";
    private static final String RETIRED_NAME = "delete-retired";

    @VardeName(LIVE_NAME)
    interface LiveTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    @VardeName(RETIRED_NAME)
    interface RetiredTopic extends TopicHandler<String> {}

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .handler((LiveTopic) _ -> Decision.success())
    );

    @Test
    void deletesIdleRetiredTopicWithDeadLettersOutcomesAndBodies() throws Exception {
        // A former consumer of RETIRED leaves one outcome and one dead letter behind, then is redeployed without it
        try (Varde retiring = Varde.builder(ext.dataSource())
            .migrateSchema(false)
            .nodeName("retiring")
            .handler(new RetiredTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                        .retention(Retention.allOutcomes(Duration.ofDays(7)))
                        .retryPolicy(RetryPolicy.none());
                }

                @Override
                public Decision handle(Task<String> task) {
                    return "bad".equals(task.payload())
                        ? Decision.deadLetter(new IllegalStateException("bad"))
                        : Decision.success();
                }
            })
            .build()) {
            retiring.start();
            retiring.push(TaskDraft.of(RetiredTopic.class, "ok-1", "ok"));
            retiring.push(TaskDraft.of(RetiredTopic.class, "bad-1", "bad"));
            awaitTrue(() -> retiring.admin().topic(RetiredTopic.class).recentOutcomes(5).size() == 1
                && retiring.admin().topic(RetiredTopic.class).deadLetters(5).size() == 1);
        }

        VardeAdmin admin = ext.varde().admin();
        short oldId = topicId(RETIRED_NAME);
        assertThat(admin.cluster().topics()).extracting(VardeAdmin.TopicInfo::name).contains(RETIRED_NAME);

        Optional<VardeAdmin.DeletedTopic> deleted = admin.topic(RetiredTopic.class).delete();

        assertThat(deleted).contains(new VardeAdmin.DeletedTopic(RETIRED_NAME, 1, 1));
        assertThat(admin.cluster().topics()).extracting(VardeAdmin.TopicInfo::name)
            .contains(LIVE_NAME).doesNotContain(RETIRED_NAME);
        assertThat(admin.cluster().queueSnapshots()).extracting(VardeAdmin.TopicQueueSnapshot::topic)
            .doesNotContain(RETIRED_NAME);
        assertThat(countWhere("varde.task_outcome", oldId)).isZero();
        assertThat(admin.searchByIdentifier("ok-1", 5)).isEmpty();
        assertThat(admin.topic(RetiredTopic.class).delete()).isEmpty();
    }

    @Test
    void refusesTopicWithQueuedTasksUntilTheyAreCancelled() {
        VardeAdmin admin = ext.varde().admin();
        PushResult ready = ext.varde().push(TaskDraft.of(RetiredTopic.class, "q-1", "x"));
        PushResult scheduled = ext.varde().push(
            TaskDraft.builder(RetiredTopic.class, "q-2").payload("y").delay(Duration.ofHours(1)).build());

        assertThatThrownBy(() -> admin.topic(RETIRED_NAME).delete())
            .isInstanceOf(VardeAdmin.TopicInUseException.class)
            .hasMessageContaining("ready, scheduled or active");
        assertThat(admin.topic(RetiredTopic.class).stats().ready()).isEqualTo(1);
        assertThat(admin.topic(RetiredTopic.class).stats().scheduled()).isEqualTo(1);

        assertThat(admin.tasks(ready.taskId(), scheduled.taskId()).cancel()).isEqualTo(2);
        assertThat(admin.topic(RETIRED_NAME).delete())
            .contains(new VardeAdmin.DeletedTopic(RETIRED_NAME, 0, 2));
    }

    @Test
    void refusesTopicRegisteredOnThisNode() {
        assertThatThrownBy(() -> ext.varde().admin().topic(LiveTopic.class).delete())
            .isInstanceOf(VardeAdmin.TopicInUseException.class)
            .hasMessageContaining("registered on this node");
        assertThat(ext.varde().admin().cluster().topics()).extracting(VardeAdmin.TopicInfo::name).contains(LIVE_NAME);
    }

    @Test
    void refusesTopicThatAnotherRunningNodeHandles() {
        try (Varde other = Varde.builder(ext.dataSource()).migrateSchema(false).nodeName("other")
            .handler((RetiredTopic) _ -> Decision.success()).build()) {
            other.start();
            assertThatThrownBy(() -> ext.varde().admin().topic(RETIRED_NAME).delete())
                .isInstanceOf(VardeAdmin.TopicInUseException.class)
                .hasMessageContaining("handled by the running node other");
        }
        assertThat(ext.varde().admin().topic(RETIRED_NAME).delete()).isPresent();
    }

    @Test
    void refusesTopicTargetedByRecurringSchedule() throws SQLException {
        PushResult done = ext.varde().push(TaskDraft.of(RetiredTopic.class, "s-1", "x"));
        ext.varde().admin().tasks(done.taskId()).cancel();
        // Minimal stand-in for varde-recurring's table: only the columns that deleting a topic reads
        execute("CREATE TABLE varde.schedule (name text PRIMARY KEY, topic_name text NOT NULL)");
        execute("INSERT INTO varde.schedule (name, topic_name) VALUES ('nightly', '" + RETIRED_NAME + "')");

        assertThatThrownBy(() -> ext.varde().admin().topic(RetiredTopic.class).delete())
            .isInstanceOf(VardeAdmin.TopicInUseException.class)
            .hasMessageContaining("nightly");

        execute("DELETE FROM varde.schedule");
        assertThat(ext.varde().admin().topic(RetiredTopic.class).delete()).isPresent();
    }

    @Test
    void sameNameCanBeReusedAfterDelete() throws InterruptedException {
        VardeAdmin admin = ext.varde().admin();
        PushResult first = ext.varde().push(TaskDraft.of(RetiredTopic.class, "r-1", "x"));
        admin.tasks(first.taskId()).cancel();
        short oldId = topicId(RETIRED_NAME);
        assertThat(admin.topic(RetiredTopic.class).delete()).isPresent();

        // This node cached the old id from its push; the next push must create a fresh topic row
        ext.varde().push(TaskDraft.of(RetiredTopic.class, "r-2", "y"));
        assertThat(topicId(RETIRED_NAME)).isNotEqualTo(oldId);
        assertThat(admin.topic(RetiredTopic.class).stats().ready()).isEqualTo(1);
        assertThat(admin.cluster().queueSnapshots()).anySatisfy(s -> {
            assertThat(s.topic()).isEqualTo(RETIRED_NAME);
            assertThat(s.ready()).isEqualTo(1);
        });

        // A node registering the name again (as a consumer) adopts the new row and drains it
        try (Varde reborn = Varde.builder(ext.dataSource())
            .migrateSchema(false)
            .nodeName("reborn")
            .handler(new RetiredTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                        .retention(Retention.allOutcomes(Duration.ofDays(7)));
                }

                @Override
                public Decision handle(Task<String> task) {
                    return Decision.success();
                }
            })
            .build()) {
            reborn.start();
            awaitTrue(() -> admin.topic(RetiredTopic.class).stats().ready() == 0
                && admin.topic(RetiredTopic.class).recentOutcomes(5).size() == 1);
        }
    }

    private short topicId(String name) {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT id FROM varde.topic WHERE name = ?")) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getShort(1);
            }
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }

    private long countWhere(String table, short topicId) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM " + table + " WHERE topic_id = ?")) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private void execute(String sql) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && !condition.getAsBoolean()) {
            Thread.sleep(20);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }
}
