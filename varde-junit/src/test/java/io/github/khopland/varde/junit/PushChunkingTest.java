package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@code pushAll} splits large batches into 1,000-draft statements inside one transaction. */
class PushChunkingTest {

    @VardeName("chunk-bulk")
    interface BulkTopic extends TopicSpec<String> {}

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .maxPayloadBytes(64)
        .producerTopic(BulkTopic.class, _ -> {}));

    @Test
    void largePlainBatchIsEnqueuedInDraftOrder() throws Exception {
        List<TaskDraft<String>> drafts = new ArrayList<>();
        for (int i = 0; i < 2_501; i++) {
            drafts.add(TaskDraft.of(BulkTopic.class, "id-" + i, "p" + i));
        }

        List<PushResult> results = ext.varde().pushAll(drafts);

        assertThat(results).hasSize(2_501).allMatch(r -> r.status() == PushResult.Status.ENQUEUED);
        for (int i = 1; i < results.size(); i++) {
            assertThat(results.get(i).taskId()).isGreaterThan(results.get(i - 1).taskId());
        }
        assertThat(queuedIdentifiers()).hasSize(2_501).first().isEqualTo("id-0");
        for (int i : new int[] { 999, 1_000, 2_000, 2_500 }) {
            assertThat(identifierOf(results.get(i).taskId())).isEqualTo("id-" + i);
        }
    }

    @Test
    void dedupAndCoalesceSeeTasksFromEarlierChunks() {
        List<TaskDraft<String>> drafts = new ArrayList<>();
        drafts.add(TaskDraft.builder(BulkTopic.class, "dup").payload("first").dedupKey("k").build());
        drafts.add(TaskDraft.builder(BulkTopic.class, "merge").payload("v1").coalesce().build());
        for (int i = 0; i < 1_500; i++) {
            drafts.add(TaskDraft.of(BulkTopic.class, "fill-" + i, "f"));
        }
        drafts.add(TaskDraft.builder(BulkTopic.class, "dup").payload("second").dedupKey("k").build());
        drafts.add(TaskDraft.builder(BulkTopic.class, "merge").payload("v2").coalesce().build());

        List<PushResult> results = ext.varde().pushAll(drafts);

        assertThat(results).hasSize(1_504);
        assertThat(results.get(1_502)).isEqualTo(new PushResult(results.get(0).taskId(), PushResult.Status.DEDUPLICATED));
        assertThat(results.get(1_503)).isEqualTo(new PushResult(results.get(1).taskId(), PushResult.Status.COALESCED));
    }

    @Test
    void invalidDraftInALaterChunkSendsNothing() throws Exception {
        List<TaskDraft<String>> drafts = new ArrayList<>();
        for (int i = 0; i < 2_400; i++) {
            drafts.add(TaskDraft.of(BulkTopic.class, "id-" + i, "ok"));
        }
        drafts.add(TaskDraft.of(BulkTopic.class, "too-big", "x".repeat(200)));

        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            assertThatThrownBy(() -> ext.varde().on(conn).pushAll(drafts))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxPayloadBytes");
            // Even a caller that swallows the failure and commits must not persist earlier chunks
            conn.commit();
        }
        assertThat(queuedIdentifiers()).isEmpty();
    }

    private List<String> queuedIdentifiers() throws Exception {
        List<String> out = new ArrayList<>();
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT q.identifier FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id
                 WHERE t.name = ? ORDER BY q.task_id
                 """)) {
            ps.setString(1, SpecResolver.topicName(BulkTopic.class));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(rs.getString(1));
                }
            }
        }
        return out;
    }

    private String identifierOf(long taskId) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT identifier FROM varde.run_queue WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getString(1);
            }
        }
    }
}
