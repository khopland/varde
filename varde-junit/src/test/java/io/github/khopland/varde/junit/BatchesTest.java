package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.Batches;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Fan-in batches: one onComplete task once every member has finished, however each one ended. */
class BatchesTest {

    @VardeName("batch-member")
    interface MemberTopic extends TopicHandler<String> {}

    @VardeName("batch-other")
    interface OtherTopic extends TopicHandler<String> {}

    @VardeName("batch-done")
    interface DoneTopic extends TopicHandler<String> {}

    @VardeName("batch-ephemeral")
    interface EphemeralTopic extends TopicSpec<String> {}

    private final List<Task<String>> completions = new CopyOnWriteArrayList<>();
    private final List<String> memberRuns = new CopyOnWriteArrayList<>();
    private final AtomicBoolean failOthers = new AtomicBoolean(true);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .handler((MemberTopic) task -> {
            memberRuns.add(task.identifier());
            String payload = task.payload() != null ? task.payload() : "ok";
            return switch (payload) {
                case "dead" -> Decision.deadLetter(new IllegalStateException("boom"));
                case "filter" -> Decision.filtered("not needed");
                case "cancel" -> Decision.cancelled();
                case "fan-out" -> {
                    // Follow-ups into the task's own batch, after the batch was sealed
                    Long batchId = task.batchId();
                    assertThat(batchId).isNotNull();
                    task.push(TaskDraft.builder(MemberTopic.class, task.identifier() + "-child-1")
                        .payload("ok").batch(batchId).build());
                    task.push(TaskDraft.builder(OtherTopic.class, task.identifier() + "-child-2")
                        .payload("ok").batch(batchId).build());
                    yield Decision.success();
                }
                default -> Decision.success();
            };
        })
        .handler((OtherTopic) task -> {
            memberRuns.add(task.identifier());
            return failOthers.get() ? Decision.deadLetter(new IllegalStateException("other")) : Decision.success();
        })
        .handler((DoneTopic) task -> {
            completions.add(task);
            return Decision.success();
        }));

    private Batches batches() {
        return ext.varde().batches();
    }

    private long openBatch(String name) {
        return batches().create(name).onComplete(DoneTopic.class, name + "-done", "payload-" + name).open();
    }

    private static TaskDraft<String> member(long batchId, String identifier, String payload) {
        return TaskDraft.builder(MemberTopic.class, identifier).payload(payload).batch(batchId).build();
    }

    private BatchInfo info(long batchId) {
        return batches().get(batchId).orElseThrow();
    }

    @Test
    void chunkedPushesAndSealCompleteOnceWithTheSummary() throws SQLException {
        Varde varde = ext.varde();
        long batchId = openBatch("import");

        // Three chunks in three transactions, one of them the caller's own
        varde.pushAll(List.of(member(batchId, "a", "ok"), member(batchId, "b", "ok")));
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            Varde.Pusher pusher = varde.on(conn);
            pusher.pushAll(List.of(member(batchId, "c", "ok"), member(batchId, "d", "ok")));
            conn.commit();
            pusher.afterCommit();
        }
        varde.push(member(batchId, "e", "ok"));
        assertThat(info(batchId).total()).isEqualTo(5);
        assertThat(info(batchId).pending()).isEqualTo(5);

        // Members finishing before the seal do not complete the batch
        ext.tester().drain(MemberTopic.class);
        assertThat(info(batchId).state()).isEqualTo(BatchInfo.State.OPEN);
        assertThat(info(batchId).pending()).isZero();
        ext.tester().drain(DoneTopic.class);
        assertThat(completions).isEmpty();

        assertThat(batches().seal(batchId)).isTrue();
        assertThat(batches().seal(batchId)).isFalse();
        assertThat(info(batchId).state()).isEqualTo(BatchInfo.State.COMPLETED);

        ext.tester().drain(DoneTopic.class);
        assertThat(completions).hasSize(1);
        Task<String> done = completions.getFirst();
        assertThat(done.identifier()).isEqualTo("import-done");
        assertThat(done.payload()).isEqualTo("payload-import");
        assertThat(done.batchId()).isNull();
        assertThat(done.batchSummary()).isEqualTo(new BatchSummary(batchId, "import", 5, 5, 0, 0, 0, 0));
        assertThat(done.batchSummary().allSucceeded()).isTrue();
    }

    @Test
    void theLastMemberToFinishAfterTheSealCompletesTheBatch() {
        long batchId = openBatch("late");
        ext.varde().pushAll(List.of(member(batchId, "a", "ok"), member(batchId, "b", "ok")));
        assertThat(batches().seal(batchId)).isTrue();
        assertThat(info(batchId).state()).isEqualTo(BatchInfo.State.SEALED);

        ext.tester().drain(MemberTopic.class);
        assertThat(info(batchId).state()).isEqualTo(BatchInfo.State.COMPLETED);
        assertThat(info(batchId).completedAt()).isNotNull();
        ext.tester().drain(DoneTopic.class);
        assertThat(completions).hasSize(1);
    }

    @Test
    void anEmptyBatchCompletesWhenSealed() {
        long batchId = openBatch("empty");
        assertThat(batches().seal(batchId)).isTrue();
        assertThat(info(batchId).state()).isEqualTo(BatchInfo.State.COMPLETED);

        Batches.Pushed oneShot = batches().pushAll("empty-too", List.<TaskDraft<String>>of(),
            TaskDraft.of(DoneTopic.class, "empty-too-done", "x"));
        assertThat(oneShot.results()).isEmpty();
        assertThat(info(oneShot.batchId()).state()).isEqualTo(BatchInfo.State.COMPLETED);

        ext.tester().drain(DoneTopic.class);
        assertThat(completions).extracting(Task::identifier)
            .containsExactlyInAnyOrder("empty-done", "empty-too-done");
        assertThat(completions).allSatisfy(t -> assertThat(t.batchSummary().total()).isZero());
    }

    @Test
    void countsEveryOutcomeExactlyOnce() {
        Varde varde = ext.varde();
        long batchId = openBatch("mixed");
        List<PushResult> pushed = varde.pushAll(List.of(
            member(batchId, "ok-1", "ok"),
            member(batchId, "ok-2", "ok"),
            member(batchId, "dead", "dead"),
            member(batchId, "filter", "filter"),
            member(batchId, "cancel", "cancel"),
            member(batchId, "admin-cancelled", "ok")));
        long adminCancelled = pushed.get(5).taskId();
        varde.push(TaskDraft.builder(MemberTopic.class, "expires").payload("ok").batch(batchId)
            .delay(Duration.ofMinutes(5)).ttl(Duration.ofMinutes(1)).build());
        assertThat(batches().seal(batchId)).isTrue();

        assertThat(varde.admin().cancel(adminCancelled)).isEqualTo(1);
        assertThat(info(batchId).cancelled()).isEqualTo(1);
        assertThat(info(batchId).pending()).isEqualTo(6);

        // Draining moves the clock past the delay; the TTL runs out first, so housekeeping expires that member
        ext.tester().drain(MemberTopic.class);
        assertThat(info(batchId).state()).isEqualTo(BatchInfo.State.COMPLETED);

        ext.tester().drain(DoneTopic.class);
        assertThat(completions).hasSize(1);
        assertThat(completions.getFirst().batchSummary())
            .isEqualTo(new BatchSummary(batchId, "mixed", 7, 2, 1, 2, 1, 1));
        assertThat(memberRuns).doesNotContain("admin-cancelled", "expires");
    }

    @Test
    void followUpsOfMembersJoinTheSealedBatchAndDelayItsCompletion() {
        failOthers.set(false);
        long batchId = openBatch("fan-out");
        ext.varde().push(member(batchId, "parent", "fan-out"));
        assertThat(batches().seal(batchId)).isTrue();

        ext.tester().drainOnly(MemberTopic.class);
        BatchInfo afterParent = info(batchId);
        assertThat(afterParent.state()).isEqualTo(BatchInfo.State.SEALED);
        assertThat(afterParent.total()).isEqualTo(3);
        assertThat(afterParent.succeeded()).isEqualTo(2);
        assertThat(afterParent.pending()).isEqualTo(1);

        ext.tester().drain(OtherTopic.class);
        assertThat(info(batchId).state()).isEqualTo(BatchInfo.State.COMPLETED);
        ext.tester().drain(DoneTopic.class);
        assertThat(completions.getFirst().batchSummary())
            .isEqualTo(new BatchSummary(batchId, "fan-out", 3, 3, 0, 0, 0, 0));
    }

    @Test
    void aRevivedDeadLetterRejoinsItsRunningBatch() {
        Varde varde = ext.varde();
        long batchId = openBatch("revive");
        long other = varde.push(TaskDraft.builder(OtherTopic.class, "flaky").payload("x").batch(batchId).build())
            .taskId();
        varde.push(member(batchId, "slow", "ok"));
        assertThat(batches().seal(batchId)).isTrue();

        ext.tester().drainOnly(OtherTopic.class);
        assertThat(info(batchId).deadLettered()).isEqualTo(1);
        assertThat(info(batchId).pending()).isEqualTo(1);

        assertThat(varde.admin().reviveDeadLetters(other)).isEqualTo(1);
        assertThat(info(batchId).deadLettered()).isZero();
        assertThat(info(batchId).pending()).isEqualTo(2);

        failOthers.set(false);
        ext.tester().drain(OtherTopic.class);
        ext.tester().drain(MemberTopic.class);
        assertThat(info(batchId).state()).isEqualTo(BatchInfo.State.COMPLETED);
        ext.tester().drain(DoneTopic.class);
        assertThat(completions.getFirst().batchSummary())
            .isEqualTo(new BatchSummary(batchId, "revive", 2, 2, 0, 0, 0, 0));
    }

    @Test
    void aDeadLetterOfAFinishedBatchIsRevivedOnItsOwn() {
        Varde varde = ext.varde();
        long batchId = openBatch("done-revive");
        long other = varde.push(TaskDraft.builder(OtherTopic.class, "flaky").payload("x").batch(batchId).build())
            .taskId();
        batches().seal(batchId);
        ext.tester().drain(OtherTopic.class);
        assertThat(info(batchId).state()).isEqualTo(BatchInfo.State.COMPLETED);

        assertThat(varde.admin().reviveDeadLetters(other)).isEqualTo(1);
        failOthers.set(false);
        ext.tester().drain(OtherTopic.class);
        BatchInfo after = info(batchId);
        assertThat(after.deadLettered()).isEqualTo(1);
        assertThat(after.succeeded()).isZero();
        assertThat(after.pending()).isZero();
    }

    @Test
    void cancellingABatchCancelsItsWaitingMembersAndNeverCompletes() {
        long batchId = openBatch("cancel");
        ext.varde().pushAll(List.of(member(batchId, "a", "ok"), member(batchId, "b", "ok")));

        assertThat(batches().cancel(batchId)).isTrue();
        assertThat(batches().cancel(batchId)).isFalse();
        BatchInfo cancelled = info(batchId);
        assertThat(cancelled.state()).isEqualTo(BatchInfo.State.CANCELLED);
        assertThat(cancelled.cancelled()).isEqualTo(2);
        assertThat(cancelled.pending()).isZero();
        assertThat(batches().seal(batchId)).isFalse();

        ext.tester().drain(MemberTopic.class);
        ext.tester().drain(DoneTopic.class);
        assertThat(memberRuns).isEmpty();
        assertThat(completions).isEmpty();
        assertThatThrownBy(() -> ext.varde().push(member(batchId, "late", "ok")))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("cancelled");
    }

    @Test
    void pushesOutsideAnOpenBatchFailWithoutWritingAnything() {
        long batchId = openBatch("closed");
        batches().seal(batchId);
        assertThatThrownBy(() -> ext.varde().push(member(batchId, "late", "ok")))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Batch " + batchId);
        assertThatThrownBy(() -> ext.varde().push(member(987_654L, "nowhere", "ok")))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("does not exist");
        assertThatThrownBy(() -> batches().seal(987_654L)).isInstanceOf(IllegalArgumentException.class);
        assertThat(info(batchId).total()).isZero();
        assertThat(batches().get(987_654L)).isEmpty();

        assertThatThrownBy(() -> TaskDraft.builder(MemberTopic.class, "x").batch(1).dedupKey("k").build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TaskDraft.builder(MemberTopic.class, "x").batch(1).coalesce().build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> batches().create("x")
            .onComplete(TaskDraft.builder(DoneTopic.class, "x").delay(Duration.ofSeconds(1)).build()))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void batchesOnACallerConnectionCommitAndRollBackWithIt() throws SQLException {
        Varde varde = ext.varde();
        long rolledBack;
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            rolledBack = varde.on(conn).batches().create("tx").open();
            conn.rollback();
        }
        assertThat(batches().get(rolledBack)).isEmpty();

        long committed;
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            Varde.Pusher pusher = varde.on(conn);
            committed = pusher.batches().create("tx").onComplete(DoneTopic.class, "tx-done", "p").open();
            pusher.push(member(committed, "a", "ok"));
            assertThat(pusher.batches().seal(committed)).isTrue();
            conn.commit();
            pusher.afterCommit();
        }
        ext.tester().drain(MemberTopic.class);
        ext.tester().drain(DoneTopic.class);
        assertThat(completions).extracting(Task::identifier).containsExactly("tx-done");
    }

    @Test
    void oneShotPushAllSpansTopicsAndKeepsResultOrder() {
        failOthers.set(false);
        Batches.Pushed pushed = batches().pushAll("one-shot", List.of(
                TaskDraft.of(MemberTopic.class, "m1", "ok"),
                TaskDraft.of(OtherTopic.class, "o1", "ok"),
                TaskDraft.of(MemberTopic.class, "m2", "ok")),
            TaskDraft.of(DoneTopic.class, "one-shot-done", "p"));
        assertThat(pushed.results()).hasSize(3).allSatisfy(r ->
            assertThat(r.status()).isEqualTo(PushResult.Status.ENQUEUED));
        assertThat(info(pushed.batchId()).state()).isEqualTo(BatchInfo.State.SEALED);
        assertThat(info(pushed.batchId()).total()).isEqualTo(3);

        ext.tester().drain(MemberTopic.class);
        ext.tester().drain(OtherTopic.class);
        ext.tester().drain(DoneTopic.class);
        assertThat(completions).hasSize(1);
        assertThat(identifiersOf(pushed.results())).containsExactly("m1", "o1", "m2");
    }

    @Test
    void plainTasksNeverTouchBatchState() throws SQLException {
        ext.varde().pushAll(List.of(TaskDraft.of(MemberTopic.class, "p1", "ok"), TaskDraft.of(MemberTopic.class, "p2", "dead")));
        ext.tester().drain(MemberTopic.class);
        assertThat(count("SELECT count(*) FROM varde.task_batch")).isZero();
        assertThat(count("SELECT count(*) FROM varde.dead_letter WHERE batch_id IS NOT NULL")).isZero();
        assertThat(count("SELECT count(*) FROM varde.task_outcome WHERE batch_id IS NOT NULL")).isZero();
    }

    @Test
    void adminListsAndInspectsBatches() {
        long first = openBatch("first");
        long second = openBatch("second");
        batches().seal(first);
        assertThat(ext.varde().admin().batches(false, null, 10)).extracting(BatchInfo::batchId)
            .containsExactly(second, first);
        assertThat(ext.varde().admin().batches(true, null, 10)).extracting(BatchInfo::batchId)
            .containsExactly(second);
        assertThat(ext.varde().admin().batches(false, second, 10)).extracting(BatchInfo::batchId)
            .containsExactly(first);
        BatchInfo info = ext.varde().admin().batch(second).orElseThrow();
        assertThat(info.name()).isEqualTo("second");
        assertThat(info.onCompleteTopic()).isEqualTo("batch-done");
        assertThat(info.onCompleteIdentifier()).isEqualTo("second-done");
        assertThat(ext.varde().admin().cancelBatch(second)).isTrue();
    }

    @Test
    void onCompleteRejectsFairnessKeyAndPushAllValidatesBeforeCreatingBatch() throws SQLException {
        assertThatThrownBy(() -> batches().create("bad-fk")
            .onComplete(TaskDraft.builder(DoneTopic.class, "d").fairnessKey("tenant-1").build()))
            .isInstanceOf(IllegalArgumentException.class);

        long before = count("SELECT count(*) FROM varde.task_batch");
        assertThatThrownBy(() -> batches().pushAll("bad-member",
            List.of(
                TaskDraft.of(MemberTopic.class, "ok", "ok"),
                TaskDraft.builder(MemberTopic.class, "dup").payload("ok").dedupKey("k").build()
            ),
            TaskDraft.of(DoneTopic.class, "done", "p")))
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(count("SELECT count(*) FROM varde.task_batch")).isEqualTo(before);
    }

    @Test
    void onCompleteDeliveredAfterTargetTopicDeletedAndRecreated() throws SQLException {
        // Cache EphemeralTopic's id, then delete it so the cached id is stale before creating the batch
        ext.varde().push(TaskDraft.of(EphemeralTopic.class, "prime", "p"));
        assertThat(ext.varde().cancelPending(EphemeralTopic.class, "prime")).isEqualTo(1);
        assertThat(ext.varde().admin().deleteTopic(EphemeralTopic.class)).isPresent();

        long batchId = batches().create("recreated-target")
            .onComplete(TaskDraft.of(EphemeralTopic.class, "recreated-done", "p"))
            .open();
        ext.varde().push(member(batchId, "m1", "ok"));
        assertThat(batches().seal(batchId)).isTrue();
        ext.tester().drain(MemberTopic.class);

        assertThat(batches().get(batchId).orElseThrow().state()).isEqualTo(BatchInfo.State.COMPLETED);
        assertThat(count("SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id"
            + " WHERE t.name = 'batch-ephemeral' AND q.identifier = 'recreated-done'")).isEqualTo(1);
    }

    private List<String> identifiersOf(List<PushResult> results) {
        List<String> out = new ArrayList<>();
        for (PushResult r : results) {
            out.add(ext.varde().admin().find(r.taskId()).orElseThrow().identifier());
        }
        return out;
    }

    private long count(String sql) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
