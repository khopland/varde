package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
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

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .producerTopic(ReplaceableTopic.class, o -> o.replaceable(true))
        .producerTopic(PlainTopic.class, _ -> {})
        .producerTopic(UpgradedTopic.class, _ -> {}));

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
