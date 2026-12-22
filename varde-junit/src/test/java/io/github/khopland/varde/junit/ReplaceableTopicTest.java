package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Only topics declared {@code replaceable} index their waiting tasks by key: {@code REPLACE} needs the declaration,
 * and {@code cancelPending} works either way.
 */
class ReplaceableTopicTest {

    @VardeName("rt-replaceable")
    interface ReplaceableTopic extends TopicSpec<String> {}

    @VardeName("rt-plain")
    interface PlainTopic extends TopicSpec<String> {}

    @VardeName("rt-upgraded")
    interface UpgradedTopic extends TopicSpec<String> {}

    @VardeName("rt-handled")
    interface ReplaceableHandlerTopic extends TopicHandler<String> {}

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .producerTopic(ReplaceableTopic.class, o -> o.replaceable(true))
        .producerTopic(PlainTopic.class, _ -> {})
        .producerTopic(UpgradedTopic.class, _ -> {})
        .handler(new ReplaceableHandlerTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.replaceable(true).retryPolicy(RetryPolicy.none());
            }

            @Override
            public Decision handle(Task<String> task) {
                return switch (task.payload()) {
                    case "boom" -> Decision.deadLetter(new IllegalStateException("boom-err:" + task.identifier()));
                    case "park" -> Decision.suspend("parked:" + task.identifier());
                    default -> Decision.success();
                };
            }
        }));

    @Test
    void replaceCancelsEveryWaitingTaskOfTheKeyAndNoOther() throws Exception {
        Varde varde = ext.varde();
        long ready = varde.push(TaskDraft.of(ReplaceableTopic.class, "sku-1", "a")).taskId();
        long scheduled = varde.push(TaskDraft.builder(ReplaceableTopic.class, "sku-1").payload("b")
            .delay(Duration.ofHours(1)).build()).taskId();
        long other = varde.push(TaskDraft.of(ReplaceableTopic.class, "sku-2", "c")).taskId();

        PushResult replaced = varde.replace(ReplaceableTopic.class, "sku-1", "d");

        assertThat(replaced).isNotNull();
        assertThat(state(ready)).isEqualTo("cancelled");
        assertThat(state(scheduled)).isEqualTo("cancelled");
        assertThat(state(other)).isEqualTo("ready");
        assertThat(state(replaced.taskId())).isEqualTo("ready");
        assertThat(flagged(other)).isTrue();
        assertThat(flagged(replaced.taskId())).isTrue();
    }

    @Test
    void replaceOnATopicNotDeclaredReplaceableFailsBeforeWritingAnything() throws Exception {
        long plain = ext.varde().push(TaskDraft.of(PlainTopic.class, "sku-1", "a")).taskId();

        assertThatThrownBy(() -> ext.varde().replace(PlainTopic.class, "sku-1", "b"))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("replaceable(true)");
        assertThat(state(plain)).isEqualTo("ready");
        assertThat(flagged(plain)).isFalse();
    }

    @Test
    void cancelPendingFindsTheKeyOnBothKindsOfTopic() {
        Varde varde = ext.varde();
        long replaceable = varde.push(TaskDraft.of(ReplaceableTopic.class, "k", "a")).taskId();
        long plain = varde.push(TaskDraft.of(PlainTopic.class, "k", "a")).taskId();

        assertThat(varde.cancelPending(ReplaceableTopic.class, "k")).isEqualTo(1);
        assertThat(varde.cancelPending(PlainTopic.class, "k")).isEqualTo(1);
        assertThat(state(replaceable)).isEqualTo("cancelled");
        assertThat(state(plain)).isEqualTo("cancelled");
    }

    @Test
    void replaceCancelsSuspendedAndDeadLettersPreservingLastError() {
        Varde varde = ext.varde();
        long deadId = varde.push(TaskDraft.builder(ReplaceableHandlerTopic.class, "sku-1").payload("boom")
            .dedupKey("dead", Duration.ofDays(1)).build()).taskId();
        long suspendedId = varde.push(TaskDraft.of(ReplaceableHandlerTopic.class, "sku-1", "park")).taskId();
        long otherDeadId = varde.push(TaskDraft.of(ReplaceableHandlerTopic.class, "sku-2", "boom")).taskId();
        long otherSuspendedId = varde.push(TaskDraft.of(ReplaceableHandlerTopic.class, "sku-2", "park")).taskId();
        ext.tester().drain(ReplaceableHandlerTopic.class);

        assertThat(state(deadId)).isEqualTo("dead_letter");
        assertThat(state(suspendedId)).isEqualTo("suspended");

        long readyId = varde.push(TaskDraft.of(ReplaceableHandlerTopic.class, "sku-1", "old-ready")).taskId();
        long scheduledId = varde.push(TaskDraft.builder(ReplaceableHandlerTopic.class, "sku-1")
            .payload("old-sched").delay(Duration.ofHours(1)).build()).taskId();

        PushResult replaced = varde.replace(ReplaceableHandlerTopic.class, "sku-1", "fresh");

        assertThat(state(readyId)).isEqualTo("cancelled");
        assertThat(state(scheduledId)).isEqualTo("cancelled");
        assertThat(state(suspendedId)).isEqualTo("cancelled");
        VardeAdmin.TaskSummary deadOutcome = varde.admin().find(deadId).orElseThrow();
        assertThat(deadOutcome.state()).isEqualTo("cancelled");
        assertThat(deadOutcome.lastError()).contains("boom-err:sku-1");
        assertThat(deadOutcome.completedAt()).isBefore(Instant.now().plusSeconds(60)); // not when the dedup window ends

        assertThat(state(otherDeadId)).isEqualTo("dead_letter");
        assertThat(state(otherSuspendedId)).isEqualTo("suspended");
        assertThat(state(replaced.taskId())).isEqualTo("ready");

        ext.tester().drain(ReplaceableHandlerTopic.class);
        assertThat(state(replaced.taskId())).isEqualTo("succeeded");
    }

    @Test
    void replaceWaitingCancelsOnlyReadyAndScheduledLeavingSuspendedAndDeadLettersIntact() {
        Varde varde = ext.varde();
        long deadId = varde.push(TaskDraft.of(ReplaceableHandlerTopic.class, "sku-1", "boom")).taskId();
        long suspendedId = varde.push(TaskDraft.of(ReplaceableHandlerTopic.class, "sku-1", "park")).taskId();
        ext.tester().drain(ReplaceableHandlerTopic.class);

        long readyId = varde.push(TaskDraft.of(ReplaceableHandlerTopic.class, "sku-1", "old-ready")).taskId();
        long scheduledId = varde.push(TaskDraft.builder(ReplaceableHandlerTopic.class, "sku-1")
            .payload("old-sched").delay(Duration.ofHours(1)).build()).taskId();

        PushResult fresh = varde.topic(ReplaceableHandlerTopic.class)
            .draft("sku-1", "fresh").insertion(Insertion.REPLACE_WAITING).push();

        assertThat(state(readyId)).isEqualTo("cancelled");
        assertThat(state(scheduledId)).isEqualTo("cancelled");
        assertThat(state(suspendedId)).isEqualTo("suspended");
        assertThat(state(deadId)).isEqualTo("dead_letter");
        assertThat(state(fresh.taskId())).isEqualTo("ready");
    }

    @Test
    void replaceWaitingOnATopicNotDeclaredReplaceableFailsBeforeWritingAnything() throws Exception {
        long plain = ext.varde().push(TaskDraft.of(PlainTopic.class, "sku-1", "a")).taskId();

        assertThatThrownBy(() -> ext.varde().push(TaskDraft.builder(PlainTopic.class, "sku-1")
            .payload("b").insertion(Insertion.REPLACE_WAITING).build()))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("replaceable(true)");
        assertThat(state(plain)).isEqualTo("ready");
        assertThat(flagged(plain)).isFalse();
    }

    @Test
    void becomingReplaceableFlagsTheTasksAlreadyWaiting() throws Exception {
        long before = ext.varde().push(TaskDraft.of(UpgradedTopic.class, "sku-1", "a")).taskId();
        assertThat(flagged(before)).isFalse();

        try (Varde upgraded = Varde.builder(ext.dataSource()).nodeName("rt-upgrade").migrateSchema(false)
            .listenNotifications(false).processingEnabled(false)
            .producerTopic(UpgradedTopic.class, o -> o.replaceable(true).settingsVersion(1))
            .build()) {
            upgraded.start();
            assertThat(flagged(before)).isTrue();

            PushResult replaced = upgraded.replace(UpgradedTopic.class, "sku-1", "b");

            assertThat(replaced).isNotNull();
            assertThat(state(before)).isEqualTo("cancelled");
        }
    }

    private String state(long taskId) {
        return ext.varde().admin().find(taskId).orElseThrow().state();
    }

    private boolean flagged(long taskId) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT replaceable FROM varde.run_queue WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("task %d is in run_queue", taskId).isTrue();
                return rs.getBoolean(1);
            }
        }
    }
}
