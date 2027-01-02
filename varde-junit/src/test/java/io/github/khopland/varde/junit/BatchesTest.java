package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.Batches;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Fan-in batches: one onComplete task once every member has finished, however each one ended. */
class BatchesTest {

    static final TopicRef<String> MEMBER_TOPIC = TopicRef.of("batch-member", String.class);

    static final TopicRef<String> OTHER_TOPIC = TopicRef.of("batch-other", String.class);

    static final TopicRef<Void> KEY_ONLY_TOPIC = TopicRef.of("batch-key-only", Void.class);

    static final TopicRef<String> DONE_TOPIC = TopicRef.of("batch-done", String.class);

    static final TopicRef<String> EPHEMERAL_TOPIC = TopicRef.of("batch-ephemeral", String.class);

    private final List<Task<String>> completions = new CopyOnWriteArrayList<>();
    private final List<String> memberRuns = new CopyOnWriteArrayList<>();
    private final AtomicBoolean failOthers = new AtomicBoolean(true);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .topic(MEMBER_TOPIC, task -> {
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
                    task.push(TaskDraft.builder(MEMBER_TOPIC, task.identifier() + "-child-1")
                        .payload("ok").batch(batchId).build());
                    task.push(TaskDraft.builder(OTHER_TOPIC, task.identifier() + "-child-2")
                        .payload("ok").batch(batchId).build());
                    yield Decision.success();
                }
                default -> Decision.success();
            };
        })
        .topic(OTHER_TOPIC, task -> {
            memberRuns.add(task.identifier());
            return failOthers.get() ? Decision.deadLetter(new IllegalStateException("other")) : Decision.success();
        })
        .topic(KEY_ONLY_TOPIC, _ -> Decision.success())
        .topic(DONE_TOPIC, task -> {
            completions.add(task);
            return Decision.success();
        }));

    private Batches batches() {
        return ext.varde().batches();
    }

    private long openBatch(String name) {
        return batches().create(name).onComplete(DONE_TOPIC, name + "-done", "payload-" + name).open();
    }

    private static TaskDraft<String> member(long batchId, String identifier, String payload) {
        return TaskDraft.builder(MEMBER_TOPIC, identifier).payload(payload).batch(batchId).build();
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
        VardeAssertions.assertThat(ext).batch(batchId).hasTotal(5).hasPending(5);

        // Members finishing before the seal do not complete the batch
        ext.tester().drain(MEMBER_TOPIC);
        VardeAssertions.assertThat(ext).batch(batchId).isOpen().hasPending(0);
        ext.tester().drain(DONE_TOPIC);
        assertThat(completions).isEmpty();

        assertThat(batches().seal(batchId)).isTrue();
        assertThat(batches().seal(batchId)).isFalse();
        VardeAssertions.assertThat(ext).batch(batchId).isCompleted();

        ext.tester().drain(DONE_TOPIC);
        assertThat(completions).hasSize(1);
        Task<String> done = completions.getFirst();
        assertThat(done.identifier()).isEqualTo("import-done");
        assertThat(done.payload()).isEqualTo("payload-import");
        assertThat(done.batchId()).isNull();
        VardeAssertions.assertThat(done.batchSummary()).hasName("import").hasTotal(5).allSucceeded();
    }

    /** A failover to a standby that lacks the last commits sets the sequence back too. */
    @Test
    void theIdOfABatchThatAFailoverLostIsNotUsedAgain() throws SQLException {
        long lost = openBatch("lost");
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("DELETE FROM varde.task_batch");
            st.execute("SELECT setval('varde.task_batch_batch_id_seq', 1, false)");
        }
        for (int i = 0; i < 20; i++) {
            assertThat(openBatch("next-" + i)).isNotEqualTo(lost).isGreaterThan(lost);
        }
        assertThatThrownBy(() -> batches().seal(lost)).hasMessageContaining("does not exist");
        assertThat(lost).as("a number that JavaScript can hold").isLessThan(1L << 53);
    }

    @Test
    void theLastMemberToFinishAfterTheSealCompletesTheBatch() {
        long batchId = openBatch("late");
        ext.varde().pushAll(List.of(member(batchId, "a", "ok"), member(batchId, "b", "ok")));
        assertThat(batches().seal(batchId)).isTrue();
        VardeAssertions.assertThat(ext).batch(batchId).isSealed();

        ext.tester().drain(MEMBER_TOPIC);
        VardeAssertions.assertThat(ext).batch(batchId).isCompleted();
        assertThat(info(batchId).completedAt()).isNotNull();
        ext.tester().drain(DONE_TOPIC);
        assertThat(completions).hasSize(1);
    }

    @Test
    void anEmptyBatchCompletesWhenSealed() {
        long batchId = openBatch("empty");
        assertThat(batches().seal(batchId)).isTrue();
        VardeAssertions.assertThat(ext).batch(batchId).isCompleted();

        Batches.Pushed oneShot = batches().pushAll("empty-too", List.<TaskDraft<String>>of(),
            TaskDraft.of(DONE_TOPIC, "empty-too-done", "x"));
        assertThat(oneShot.results()).isEmpty();
        VardeAssertions.assertThat(ext).batch(oneShot.batchId()).isCompleted();

        ext.tester().drain(DONE_TOPIC);
        assertThat(completions).extracting(Task::identifier)
            .containsExactlyInAnyOrder("empty-done", "empty-too-done");
        assertThat(completions).allSatisfy(t -> VardeAssertions.assertThat(t.batchSummary()).hasTotal(0));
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
        varde.push(TaskDraft.builder(MEMBER_TOPIC, "expires").payload("ok").batch(batchId)
            .delay(Duration.ofMinutes(5)).ttl(Duration.ofMinutes(1)).build());
        assertThat(batches().seal(batchId)).isTrue();

        assertThat(varde.admin().tasks(adminCancelled).cancel()).isEqualTo(1);
        VardeAssertions.assertThat(ext).batch(batchId).hasCancelled(1).hasPending(6);

        // Draining moves the clock past the delay; the TTL runs out first, so housekeeping expires that member
        ext.tester().drain(MEMBER_TOPIC);
        VardeAssertions.assertThat(ext).batch(batchId).isCompleted();

        ext.tester().drain(DONE_TOPIC);
        assertThat(completions).hasSize(1);
        VardeAssertions.assertThat(completions.getFirst().batchSummary())
            .hasName("mixed").hasTotal(7).hasCounts(2, 1, 2, 1, 1);
        assertThat(memberRuns).doesNotContain("admin-cancelled", "expires");
    }

    @Test
    void followUpsOfMembersJoinTheSealedBatchAndDelayItsCompletion() {
        failOthers.set(false);
        long batchId = openBatch("fan-out");
        ext.varde().push(member(batchId, "parent", "fan-out"));
        assertThat(batches().seal(batchId)).isTrue();

        ext.tester().drainOnly(MEMBER_TOPIC);
        VardeAssertions.assertThat(ext).batch(batchId)
            .isSealed()
            .hasTotal(3)
            .hasSucceeded(2)
            .hasPending(1);

        ext.tester().drain(OTHER_TOPIC);
        VardeAssertions.assertThat(ext).batch(batchId).isCompleted();
        ext.tester().drain(DONE_TOPIC);
        VardeAssertions.assertThat(completions.getFirst().batchSummary())
            .hasName("fan-out").hasTotal(3).allSucceeded();
    }

    @Test
    void aRevivedDeadLetterRejoinsItsRunningBatch() {
        Varde varde = ext.varde();
        long batchId = openBatch("revive");
        long other = varde.push(TaskDraft.builder(OTHER_TOPIC, "flaky").payload("x").batch(batchId).build())
            .taskId();
        varde.push(member(batchId, "slow", "ok"));
        assertThat(batches().seal(batchId)).isTrue();

        ext.tester().drainOnly(OTHER_TOPIC);
        VardeAssertions.assertThat(ext).batch(batchId).hasDeadLettered(1).hasPending(1);

        assertThat(varde.admin().tasks(other).revive()).isEqualTo(1);
        VardeAssertions.assertThat(ext).batch(batchId).hasDeadLettered(0).hasPending(2);

        failOthers.set(false);
        ext.tester().drain(OTHER_TOPIC);
        ext.tester().drain(MEMBER_TOPIC);
        VardeAssertions.assertThat(ext).batch(batchId).isCompleted();
        ext.tester().drain(DONE_TOPIC);
        VardeAssertions.assertThat(completions.getFirst().batchSummary())
            .hasName("revive").hasTotal(2).allSucceeded();
    }

    @Test
    void aDeadLetterOfAFinishedBatchIsRevivedOnItsOwn() {
        Varde varde = ext.varde();
        long batchId = openBatch("done-revive");
        long other = varde.push(TaskDraft.builder(OTHER_TOPIC, "flaky").payload("x").batch(batchId).build())
            .taskId();
        batches().seal(batchId);
        ext.tester().drain(OTHER_TOPIC);
        VardeAssertions.assertThat(ext).batch(batchId).isCompleted();

        assertThat(varde.admin().tasks(other).revive()).isEqualTo(1);
        failOthers.set(false);
        ext.tester().drain(OTHER_TOPIC);
        VardeAssertions.assertThat(ext).batch(batchId).hasDeadLettered(1).hasSucceeded(0).hasPending(0);
    }

    @Test
    void cancellingABatchCancelsItsWaitingMembersAndNeverCompletes() {
        long batchId = openBatch("cancel");
        ext.varde().pushAll(List.of(member(batchId, "a", "ok"), member(batchId, "b", "ok")));

        assertThat(batches().cancel(batchId)).isTrue();
        assertThat(batches().cancel(batchId)).isFalse();
        VardeAssertions.assertThat(ext).batch(batchId).isCancelled().hasCancelled(2).hasPending(0);
        assertThat(batches().seal(batchId)).isFalse();

        ext.tester().drain(MEMBER_TOPIC);
        ext.tester().drain(DONE_TOPIC);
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

        assertThatThrownBy(() -> TaskDraft.builder(MEMBER_TOPIC, "x").batch(1).dedupKey("k").build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TaskDraft.builder(MEMBER_TOPIC, "x").batch(1).coalesce().build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> batches().create("x")
            .onComplete(TaskDraft.builder(DONE_TOPIC, "x").delay(Duration.ofSeconds(1)).build()))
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
            committed = pusher.batches().create("tx").onComplete(DONE_TOPIC, "tx-done", "p").open();
            pusher.push(member(committed, "a", "ok"));
            assertThat(pusher.batches().seal(committed)).isTrue();
            conn.commit();
            pusher.afterCommit();
        }
        ext.tester().drain(MEMBER_TOPIC);
        ext.tester().drain(DONE_TOPIC);
        assertThat(completions).extracting(Task::identifier).containsExactly("tx-done");
    }

    @Test
    void oneShotPushAllSpansTopicsAndKeepsResultOrder() {
        failOthers.set(false);
        Batches.Pushed pushed = batches().pushAll("one-shot", List.of(
                TaskDraft.of(MEMBER_TOPIC, "m1", "ok"),
                TaskDraft.of(OTHER_TOPIC, "o1", "ok"),
                TaskDraft.of(KEY_ONLY_TOPIC, "k1"),
                TaskDraft.of(MEMBER_TOPIC, "m2", "ok")),
            TaskDraft.of(DONE_TOPIC, "one-shot-done", "p"));
        assertThat(pushed.results()).hasSize(4).allSatisfy(r ->
            assertThat(r.status()).isEqualTo(PushResult.Status.ENQUEUED));
        VardeAssertions.assertThat(ext).batch(pushed.batchId()).isSealed().hasTotal(4);

        ext.tester().drain(MEMBER_TOPIC);
        ext.tester().drain(OTHER_TOPIC);
        ext.tester().drain(KEY_ONLY_TOPIC);
        ext.tester().drain(DONE_TOPIC);
        assertThat(completions).hasSize(1);
        assertThat(identifiersOf(pushed.results())).containsExactly("m1", "o1", "k1", "m2");
    }

    /** The compiler lets a batch have drafts with different payload types, also for one topic. */
    @Test
    void checksThePayloadTypeOfEachMember() {
        TaskDraft<Void> keyOnly = TaskDraft.of(TopicRef.of(MEMBER_TOPIC.name(), Void.class), "key-only");
        TaskDraft<String> text = TaskDraft.of(MEMBER_TOPIC, "text", "ok");
        TaskDraft<String> done = TaskDraft.of(DONE_TOPIC, "mixed-done", "p");
        for (List<TaskDraft<?>> drafts : List.of(List.<TaskDraft<?>>of(text, keyOnly), List.<TaskDraft<?>>of(keyOnly, text))) {
            assertThat(batches().pushAll("mixed", drafts, done).results()).hasSize(2);
        }

        TaskDraft<Integer> number = TaskDraft.of(TopicRef.of(MEMBER_TOPIC.name(), Integer.class), "number", 7);
        assertThatThrownBy(() -> batches().pushAll("wrong", List.of(text, number), done))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Payload type mismatch");
        assertThat(ext.varde().admin().batches().list(false, null, 10)).extracting(BatchInfo::name).containsOnly("mixed");
    }

    @Test
    void plainTasksNeverTouchBatchState() throws SQLException {
        ext.varde().pushAll(List.of(TaskDraft.of(MEMBER_TOPIC, "p1", "ok"), TaskDraft.of(MEMBER_TOPIC, "p2", "dead")));
        ext.tester().drain(MEMBER_TOPIC);
        assertThat(count("SELECT count(*) FROM varde.task_batch")).isZero();
        assertThat(count("SELECT count(*) FROM varde.task_outcome WHERE batch_id IS NOT NULL")).isZero();
    }

    @Test
    void adminListsAndInspectsBatches() {
        long first = openBatch("first");
        long second = openBatch("second");
        batches().seal(first);
        assertThat(ext.varde().admin().batches().list(false, null, 10)).extracting(BatchInfo::batchId)
            .containsExactly(second, first);
        assertThat(ext.varde().admin().batches().list(true, null, 10)).extracting(BatchInfo::batchId)
            .containsExactly(second);
        assertThat(ext.varde().admin().batches().list(false, second, 10)).extracting(BatchInfo::batchId)
            .containsExactly(first);
        BatchInfo info = ext.varde().admin().batches().get(second).orElseThrow();
        assertThat(info.name()).isEqualTo("second");
        assertThat(info.onCompleteTopic()).isEqualTo("batch-done");
        assertThat(info.onCompleteIdentifier()).isEqualTo("second-done");
        assertThat(ext.varde().admin().batches().cancel(second)).isTrue();
    }

    @Test
    void onCompleteRejectsFairnessKeyAndPushAllValidatesBeforeCreatingBatch() throws SQLException {
        assertThatThrownBy(() -> batches().create("bad-fk")
            .onComplete(TaskDraft.builder(DONE_TOPIC, "d").fairnessKey("tenant-1").build()))
            .isInstanceOf(IllegalArgumentException.class);

        long before = count("SELECT count(*) FROM varde.task_batch");
        assertThatThrownBy(() -> batches().pushAll("bad-member",
            List.of(
                TaskDraft.of(MEMBER_TOPIC, "ok", "ok"),
                TaskDraft.builder(MEMBER_TOPIC, "dup").payload("ok").dedupKey("k").build()
            ),
            TaskDraft.of(DONE_TOPIC, "done", "p")))
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(count("SELECT count(*) FROM varde.task_batch")).isEqualTo(before);
    }

    @Test
    void onCompleteDeliveredAfterTargetTopicDeletedAndRecreated() throws SQLException {
        // Cache EphemeralTopic's id, then delete it so the cached id is stale before creating the batch
        ext.varde().push(TaskDraft.of(EPHEMERAL_TOPIC, "prime", "p"));
        assertThat(ext.varde().cancelPending(EPHEMERAL_TOPIC, "prime")).isEqualTo(1);
        assertThat(ext.varde().admin().topic(EPHEMERAL_TOPIC).delete()).isPresent();

        long batchId = batches().create("recreated-target")
            .onComplete(TaskDraft.of(EPHEMERAL_TOPIC, "recreated-done", "p"))
            .open();
        ext.varde().push(member(batchId, "m1", "ok"));
        assertThat(batches().seal(batchId)).isTrue();
        ext.tester().drain(MEMBER_TOPIC);

        VardeAssertions.assertThat(ext).batch(batchId).isCompleted();
        VardeAssertions.assertThat(ext).task(EPHEMERAL_TOPIC, "recreated-done").isReady();
    }

    @Test
    void keyedBatchOpenLookupRejectsDuplicatesAndAllowsReuseAfterCompletion() {
        long first = batches().create("import-run-1")
            .key("import:customer-42")
            .onComplete(DONE_TOPIC, "import-42-done", "p1")
            .open();

        BatchInfo openInfo = batches().findByKey("import:customer-42").orElseThrow();
        assertThat(openInfo.batchId()).isEqualTo(first);
        assertThat(openInfo.key()).isEqualTo("import:customer-42");
        assertThat(openInfo.state()).isEqualTo(BatchInfo.State.OPEN);
        VardeAssertions.assertThat(ext).batchByKey("import:customer-42").isOpen().hasKey("import:customer-42");

        // Duplicate active key rejected while OPEN
        assertThatThrownBy(() -> batches().create("dup").key("import:customer-42").open())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("import:customer-42");

        ext.varde().push(member(first, "m1", "ok"));
        assertThat(batches().seal(first)).isTrue();
        assertThat(batches().findByKey("import:customer-42")).isPresent()
            .get().extracting(BatchInfo::state).isEqualTo(BatchInfo.State.SEALED);

        // Duplicate active key still rejected while SEALED
        assertThatThrownBy(() -> batches().create("dup-sealed").key("import:customer-42").open())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("import:customer-42");

        // Complete the batch: findByKey becomes empty, get(id) retains key, and the key can be reused
        ext.tester().drain(MEMBER_TOPIC);
        VardeAssertions.assertThat(ext).batch(first).isCompleted().hasKey("import:customer-42");
        assertThat(batches().findByKey("import:customer-42")).isEmpty();

        long second = batches().create("import-run-2")
            .key("import:customer-42")
            .onComplete(DONE_TOPIC, "import-42-done-2", "p2")
            .open();
        assertThat(second).isNotEqualTo(first);
        assertThat(batches().findByKey("import:customer-42")).isPresent()
            .get().extracting(BatchInfo::batchId).isEqualTo(second);
        assertThat(batches().get(first).orElseThrow().key()).isEqualTo("import:customer-42");
    }

    @Test
    void openOrGetIsIdempotentWhileActiveAndCreatesFreshAfterCancelOrComplete() {
        // Requires key(...) to be set
        assertThatThrownBy(() -> batches().create("no-key").openOrGet())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("key");

        long first = batches().create("first-name")
            .key("job:alpha")
            .onComplete(DONE_TOPIC, "done-first", "p1")
            .openOrGet();
        long sameOpen = batches().create("second-name")
            .key("job:alpha")
            .onComplete(DONE_TOPIC, "done-second", "p2")
            .openOrGet();
        assertThat(sameOpen).isEqualTo(first);
        BatchInfo info = batches().get(first).orElseThrow();
        assertThat(info.name()).isEqualTo("first-name");
        assertThat(info.onCompleteIdentifier()).isEqualTo("done-first");

        ext.varde().push(member(first, "a", "ok"));
        assertThat(batches().seal(first)).isTrue();
        long sameSealed = batches().create("third-name").key("job:alpha").openOrGet();
        assertThat(sameSealed).isEqualTo(first);

        // Cancel by key releases the key for reuse
        assertThat(batches().cancelByKey("job:alpha")).isTrue();
        assertThat(batches().cancelByKey("job:alpha")).isFalse();
        assertThat(batches().findByKey("job:alpha")).isEmpty();
        VardeAssertions.assertThat(ext).batch(first).isCancelled().hasCancelled(1).hasPending(0);

        long afterCancel = batches().create("restarted").key("job:alpha").openOrGet();
        assertThat(afterCancel).isNotEqualTo(first);
        assertThat(batches().findByKey("job:alpha")).isPresent()
            .get().extracting(BatchInfo::batchId).isEqualTo(afterCancel);
    }

    @Test
    void cancelByKeyWorksOnOpenWithoutOnCompleteAndOnSealedBatches() {
        // Open batch without onComplete
        long openBatch = batches().create("open-no-callback").key("k-open").open();
        ext.varde().pushAll(List.of(member(openBatch, "o1", "ok"), member(openBatch, "o2", "ok")));
        assertThat(batches().cancelByKey("k-open")).isTrue();
        assertThat(batches().cancelByKey("k-open")).isFalse();
        VardeAssertions.assertThat(ext).batch(openBatch).isCancelled().hasCancelled(2).hasPending(0);

        // Sealed batch with onComplete never fires onComplete
        long sealedBatch = batches().create("sealed-with-callback")
            .key("k-sealed")
            .onComplete(DONE_TOPIC, "never-runs", "p")
            .open();
        ext.varde().pushAll(List.of(member(sealedBatch, "s1", "ok"), member(sealedBatch, "s2", "ok")));
        assertThat(batches().seal(sealedBatch)).isTrue();
        assertThat(batches().cancelByKey("k-sealed")).isTrue();
        VardeAssertions.assertThat(ext).batch(sealedBatch).isCancelled().hasCancelled(2).hasPending(0);

        ext.tester().drain(MEMBER_TOPIC);
        ext.tester().drain(DONE_TOPIC);
        assertThat(memberRuns).isEmpty();
        assertThat(completions).isEmpty();
        assertThat(batches().cancelByKey("does-not-exist")).isFalse();
    }

    @Test
    void keyedBatchesWorkOnExplicitConnectionAndRejectInvalidKeys() throws SQLException {
        Varde varde = ext.varde();

        // Rollback releases key
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            long id = varde.on(conn).batches().create("tx-keyed").key("conn-key").openOrGet();
            assertThat(varde.on(conn).batches().findByKey("conn-key")).isPresent()
                .get().extracting(BatchInfo::batchId).isEqualTo(id);
            conn.rollback();
        }
        assertThat(batches().findByKey("conn-key")).isEmpty();

        // Commit, duplicate open does not abort the caller's tx, cancelByKey on same connection
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            Varde.Pusher pusher = varde.on(conn);
            long id = pusher.batches().create("tx-keyed").key("conn-key").open();
            assertThat(pusher.batches().create("tx-keyed-2").key("conn-key").openOrGet()).isEqualTo(id);
            assertThatThrownBy(() -> pusher.batches().create("tx-dup").key("conn-key").open())
                .isInstanceOf(IllegalStateException.class);
            // Connection transaction is still healthy after duplicate open() rejection
            pusher.push(member(id, "m1", "ok"));
            assertThat(pusher.batches().cancelByKey("conn-key")).isTrue();
            conn.commit();
            pusher.afterCommit();
        }
        assertThat(batches().findByKey("conn-key")).isEmpty();

        // Blank and NUL key validation
        assertThatThrownBy(() -> batches().create("x").key("   ")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> batches().create("x").key("a\0b")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> batches().findByKey("")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> batches().cancelByKey(" \t ")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> varde.admin().batches().findByKey("a\0b")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> varde.admin().batches().cancelByKey("")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void adminFindByKeyAndCancelByKeyRecordAuditHistory() {
        long batchId = batches().create("audited-batch").key("audit-key").open();
        ext.varde().push(member(batchId, "m1", "ok"));

        assertThat(ext.varde().admin().batches().findByKey("audit-key")).isPresent()
            .get().extracting(BatchInfo::batchId).isEqualTo(batchId);
        assertThat(ext.varde().admin().by("ops-kari").batches().cancelByKey("audit-key")).isTrue();
        assertThat(ext.varde().admin().by("ops-kari").batches().cancelByKey("audit-key")).isFalse();
        assertThat(ext.varde().admin().batches().findByKey("audit-key")).isEmpty();

        assertThat(ext.varde().admin().history().latest(null, 10))
            .anySatisfy(action -> {
                assertThat(action.kind()).isEqualTo(AdminAction.Kind.CANCEL_BATCH);
                assertThat(action.batchId()).isEqualTo(batchId);
                assertThat(action.who()).isEqualTo("ops-kari");
                assertThat(action.detail()).isEqualTo("audited-batch");
                assertThat(action.tasks()).isEqualTo(1);
            });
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
