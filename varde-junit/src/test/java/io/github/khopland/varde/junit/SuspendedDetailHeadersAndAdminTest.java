package io.github.khopland.varde.junit;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdmin.ManualTask;
import io.github.khopland.varde.VardeAdmin.Outcome;
import io.github.khopland.varde.VardeAdmin.QueueState;
import io.github.khopland.varde.VardeAdmin.RateLimitConflictException;
import io.github.khopland.varde.VardeAdmin.Selector;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import io.github.khopland.varde.VardeAdmin.TaskSummary;
import io.github.khopland.varde.VardeObserver;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end tests for suspended tasks, {@link Decision#success(String)} detail, header filtering,
 * admin query/resolve/raw-push/pause-metadata/rate-limit-revision APIs, and start-paused topics.
 */
class SuspendedDetailHeadersAndAdminTest {

    private static final TopicRef<String> WORK = TopicRef.of("work", String.class);
    private static final TopicRef<String> FAIL = TopicRef.of("fail-hdr", String.class);
    private static final TopicRef<String> PAUSED_START = TopicRef.of("paused-start", String.class);

    private final AtomicBoolean parkInHandler = new AtomicBoolean(false);
    private final List<String> handled = new CopyOnWriteArrayList<>();
    private final List<String> observedSuspended = new CopyOnWriteArrayList<>();
    private final List<String> observedDetails = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .observer(new VardeObserver() {
            @Override
            public void onEvent(TaskEvent event) {
                if (event instanceof TaskEvent.Suspended s) {
                    observedSuspended.add(s.run().identifier() + ":" + s.reason());
                } else if (event instanceof TaskEvent.Completed c && c.detail() != null) {
                    observedDetails.add(c.run().identifier() + ":" + c.detail());
                }
            }
        })
        .topic(WORK, opts(), task -> {
            if (parkInHandler.get()) {
                return Decision.suspend("handler-parked:" + task.identifier());
            }
            handled.add(task.identifier() + "=" + task.payload());
            if (task.identifier().startsWith("detail-")) {
                return Decision.success("processed:" + task.payload());
            }
            return Decision.success();
        })
        .topic(FAIL, opts(), task -> Decision.deadLetter(new IllegalStateException("boom " + task.identifier())))
        .topic(PAUSED_START, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.none())
            .startPaused(true)
            .build(), task -> {
                handled.add("paused-start:" + task.identifier());
                return Decision.success();
            })
    );

    private static TopicOptions opts() {
        return TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.none())
            .build();
    }

    private VardeAdmin admin() {
        return ext.varde().admin();
    }

    @Test
    void suspendedTasksLifecycleThroughPushHandlerAndAdmin() {
        // 1) Push initially suspended
        PushResult parkedOnPush = ext.varde().push(TaskDraft.builder(WORK, "push-parked")
            .payload("p1")
            .header("tenant", "north")
            .suspended("awaiting approval")
            .build());

        // 2) Handler returns Decision.suspend
        parkInHandler.set(true);
        PushResult handlerParked = ext.varde().push(TaskDraft.builder(WORK, "handler-parked")
            .payload("p2")
            .header("tenant", "south")
            .build());
        ext.awaitIdle(WORK, Duration.ofSeconds(5));
        parkInHandler.set(false);

        // 3) Admin suspends a ready task on a paused topic
        admin().pause(WORK, "maintenance", "alice");
        PushResult adminParked = ext.varde().push(TaskDraft.builder(WORK, "admin-parked")
            .payload("p3")
            .header("tenant", "north")
            .build());
        PushResult cancelParked = ext.varde().push(TaskDraft.builder(WORK, "cancel-parked")
            .payload("p4")
            .header("tenant", "north")
            .build());
        assertThat(admin().suspend("manual hold", adminParked.taskId(), cancelParked.taskId())).isEqualTo(2);
        admin().resume(WORK);

        // Inspect stats, snapshots, suspendedTasks, find, query, observer
        VardeAdmin.TopicStats stats = admin().stats(WORK);
        assertThat(stats.suspended()).isEqualTo(4);
        assertThat(stats.ready()).isZero();

        VardeAdmin.TopicQueueSnapshot snap = admin().queueSnapshots().stream()
            .filter(s -> s.topic().equals(WORK.name()))
            .findFirst().orElseThrow();
        assertThat(snap.suspended()).isEqualTo(4);

        List<VardeAdmin.QueuedTask> suspendedList = admin().suspendedTasks(WORK, 0L, 10);
        assertThat(suspendedList).extracting(VardeAdmin.QueuedTask::identifier)
            .containsExactly("push-parked", "handler-parked", "admin-parked", "cancel-parked");
        assertThat(suspendedList.get(0).suspendReason()).isEqualTo("awaiting approval");
        assertThat(suspendedList.get(1).suspendReason()).isEqualTo("handler-parked:handler-parked");
        assertThat(suspendedList.get(2).suspendReason()).isEqualTo("manual hold");

        TaskSummary found = admin().find(parkedOnPush.taskId()).orElseThrow();
        assertThat(found.state()).isEqualTo("suspended");
        assertThat(found.lastError()).isEqualTo("awaiting approval");
        assertThat(found.headers()).containsEntry("tenant", "north");

        assertThat(observedSuspended).containsExactly("handler-parked:handler-parked:handler-parked");

        // Query suspended tasks by errorContains (allowed when state=SUSPENDED)
        List<TaskSummary> byReason = admin().query(
            SelectorScope.QUEUE,
            Selector.builder(WORK).state(QueueState.SUSPENDED).errorContains("approval").limit(10).build(),
            false
        );
        assertThat(byReason).extracting(TaskSummary::identifier).containsExactly("push-parked");

        // Cancel one suspended task directly
        assertThat(admin().cancel(cancelParked.taskId())).isEqualTo(1);
        assertThat(admin().find(cancelParked.taskId()).orElseThrow().state()).isEqualTo("cancelled");

        // Resume by selector (header + errorContains)
        int resumedBySel = admin().resumeSuspended(
            Selector.builder(WORK).header("tenant", "north").errorContains("approval").limit(10).build());
        assertThat(resumedBySel).isEqualTo(1);

        // Resume remaining by explicit ids
        assertThat(admin().resumeSuspended(handlerParked.taskId(), adminParked.taskId())).isEqualTo(2);

        ext.awaitIdle(WORK, Duration.ofSeconds(5));
        assertThat(admin().stats(WORK).suspended()).isZero();
        assertThat(handled).containsExactlyInAnyOrder(
            "push-parked=p1",
            "handler-parked=p2",
            "admin-parked=p3"
        );
    }

    @Test
    void decisionSuccessDetailRecordedSeparatelyFromHotPath() {
        PushResult withDetail = ext.varde().push(TaskDraft.of(WORK, "detail-1", "rows-42"));
        PushResult withoutDetail = ext.varde().push(TaskDraft.of(WORK, "plain-1", "ok"));
        ext.awaitIdle(WORK, Duration.ofSeconds(5));

        TaskSummary detailed = admin().find(withDetail.taskId()).orElseThrow();
        assertThat(detailed.state()).isEqualTo("succeeded");
        assertThat(detailed.lastError()).isEqualTo("processed:rows-42");

        TaskSummary plain = admin().find(withoutDetail.taskId()).orElseThrow();
        assertThat(plain.state()).isEqualTo("succeeded");
        assertThat(plain.lastError()).isNull();

        assertThat(observedDetails).containsExactly("detail-1:processed:rows-42");
    }

    @Test
    void headerFilteringPaginationResolveRawPushPauseMetadataAndRateLimitRevisions() {
        // Pause with metadata
        assertThat(admin().pause(WORK, "deploy window", "ops-bot")).isTrue();
        VardeAdmin.TopicInfo pausedInfo = admin().topics().stream()
            .filter(t -> t.name().equals(WORK.name()))
            .findFirst().orElseThrow();
        assertThat(pausedInfo.paused()).isTrue();
        assertThat(pausedInfo.pausedAt()).isNotNull();
        assertThat(pausedInfo.pausedReason()).isEqualTo("deploy window");
        assertThat(pausedInfo.pausedBy()).isEqualTo("ops-bot");

        // Push tasks with distinct headers while paused
        Instant beforePush = Instant.now().minusSeconds(1);
        PushResult t1 = ext.varde().push(TaskDraft.builder(WORK, "h1")
            .payload("v1").headers(Map.of("tenant", "north", "region", "eu")).build());
        PushResult t2 = ext.varde().push(TaskDraft.builder(WORK, "h2")
            .payload("v2").headers(Map.of("tenant", "south", "region", "eu")).build());
        PushResult t3 = ext.varde().push(TaskDraft.builder(WORK, "h3")
            .payload("v3").headers(Map.of("tenant", "north", "region", "us")).build());
        Instant afterPush = Instant.now().plusSeconds(1);

        // Header filter on QUEUE count, preview, query (asc & desc), and keyset beforeTaskId/afterTaskId
        Selector northSel = Selector.builder(WORK).header("tenant", "north").limit(10).build();
        assertThat(admin().count(SelectorScope.QUEUE, northSel)).isEqualTo(2);
        assertThat(admin().query(SelectorScope.QUEUE, northSel, false))
            .extracting(TaskSummary::identifier).containsExactly("h1", "h3");
        assertThat(admin().query(SelectorScope.QUEUE, northSel, true))
            .extracting(TaskSummary::identifier).containsExactly("h3", "h1");

        Selector northEu = Selector.builder(WORK)
            .headers(Map.of("tenant", "north", "region", "eu")).limit(10).build();
        assertThat(admin().query(SelectorScope.QUEUE, northEu, false))
            .extracting(TaskSummary::identifier).containsExactly("h1");

        Selector beforeT3 = Selector.builder(WORK).beforeTaskId(t3.taskId()).limit(10).build();
        assertThat(admin().query(SelectorScope.QUEUE, beforeT3, true))
            .extracting(TaskSummary::identifier).containsExactly("h2", "h1");

        // Resolve task id by timestamp
        assertThat(admin().resolveTaskId(beforePush, false)).contains(t1.taskId());
        assertThat(admin().resolveTaskId(afterPush, true)).contains(t3.taskId());

        // Resume clears pause metadata and drains WORK -> test header filtering on OUTCOME + replay
        assertThat(admin().resume(WORK)).isTrue();
        VardeAdmin.TopicInfo resumedInfo = admin().topics().stream()
            .filter(t -> t.name().equals(WORK.name()))
            .findFirst().orElseThrow();
        assertThat(resumedInfo.paused()).isFalse();
        assertThat(resumedInfo.pausedAt()).isNull();
        assertThat(resumedInfo.pausedReason()).isNull();
        assertThat(resumedInfo.pausedBy()).isNull();

        ext.awaitIdle(WORK, Duration.ofSeconds(5));
        Selector northOutcome = Selector.builder(WORK)
            .header("tenant", "north").outcome(Outcome.SUCCEEDED).limit(10).build();
        assertThat(admin().count(SelectorScope.OUTCOME, northOutcome)).isEqualTo(2);
        assertThat(admin().query(SelectorScope.OUTCOME, northOutcome, true))
            .extracting(TaskSummary::identifier).containsExactly("h3", "h1");

        // Header filtering on DEAD_LETTER
        ext.varde().push(TaskDraft.builder(FAIL, "dl-1").payload("a").header("tenant", "north").build());
        ext.varde().push(TaskDraft.builder(FAIL, "dl-2").payload("b").header("tenant", "south").build());
        ext.awaitIdle(FAIL, Duration.ofSeconds(5));
        Selector northDl = Selector.builder(FAIL).header("tenant", "north").limit(10).build();
        assertThat(admin().count(SelectorScope.DEAD_LETTER, northDl)).isEqualTo(1);
        assertThat(admin().discardDeadLetters(northDl)).isEqualTo(1);
        assertThat(admin().stats(FAIL).deadLetter()).isEqualTo(1);

        // Manual raw push (text codec stores UTF-8 string bytes directly)
        List<Long> rawIds = admin().pushRaw(WORK.name(), List.of(
            new ManualTask(
                "raw-1",
                "text",
                "from-console".getBytes(StandardCharsets.UTF_8),
                Map.of("origin", "manual"),
                Insertion.APPEND,
                null,
                true,
                "review before run"
            )
        ));
        assertThat(rawIds).hasSize(1);
        TaskSummary rawSummary = admin().find(rawIds.getFirst()).orElseThrow();
        assertThat(rawSummary.state()).isEqualTo("suspended");
        assertThat(rawSummary.headers()).containsEntry("origin", "manual");
        assertThat(admin().resumeSuspended(rawIds.getFirst())).isEqualTo(1);
        ext.awaitIdle(WORK, Duration.ofSeconds(5));
        assertThat(handled).contains("raw-1=from-console");

        // Rate limit optimistic locking & updatedBy
        VardeAdmin.RateLimitOverride created = admin().setRateLimit(WORK, 10, Duration.ofSeconds(1), 20, "alice", 0L);
        assertThat(created.revision()).isEqualTo(1L);
        assertThat(created.updatedBy()).isEqualTo("alice");

        assertThatThrownBy(() -> admin().setRateLimit(WORK, 5, Duration.ofSeconds(1), 5, "bob", 0L))
            .isInstanceOf(RateLimitConflictException.class);

        VardeAdmin.RateLimitOverride updated = admin().setRateLimit(WORK, 5, Duration.ofSeconds(1), 5, "bob", 1L);
        assertThat(updated.revision()).isEqualTo(2L);
        assertThat(updated.updatedBy()).isEqualTo("bob");

        assertThatThrownBy(() -> admin().clearRateLimit(WORK, 1L))
            .isInstanceOf(RateLimitConflictException.class);
        assertThat(admin().clearRateLimit(WORK, 2L)).isTrue();
    }

    @Test
    void startPausedAppliesToNewTopicsOnlyAndPreservesResumedStateAcrossRestart() {
        // Per-topic startPaused(true) registered on ext started paused
        VardeAdmin.TopicInfo perTopic = admin().topics().stream()
            .filter(t -> t.name().equals(PAUSED_START.name()))
            .findFirst().orElseThrow();
        assertThat(perTopic.paused()).isTrue();
        ext.varde().push(TaskDraft.of(PAUSED_START, "held-1", "x"));
        assertThat(admin().stats(PAUSED_START).ready()).isEqualTo(1);

        // Global startNewTopicsPaused(true) on a second Varde sharing the same DB
        TopicRef<String> fresh = TopicRef.of("global-paused", String.class);
        try (Varde v1 = Varde.builder(ext.dataSource())
                .migrateSchema(false)
                .startNewTopicsPaused(true)
                .topic(fresh, opts(), t -> Decision.success())
                .build()) {
            v1.start();
            VardeAdmin.TopicInfo info = v1.admin().topics().stream()
                .filter(t -> t.name().equals(fresh.name()))
                .findFirst().orElseThrow();
            assertThat(info.paused()).isTrue();
            assertThat(v1.admin().resume(fresh)).isTrue();
        }

        // Restarting with startNewTopicsPaused(true) must NOT re-pause the already-resumed topic
        try (Varde v2 = Varde.builder(ext.dataSource())
                .migrateSchema(false)
                .startNewTopicsPaused(true)
                .topic(fresh, opts(), t -> Decision.success())
                .build()) {
            v2.start();
            VardeAdmin.TopicInfo info = v2.admin().topics().stream()
                .filter(t -> t.name().equals(fresh.name()))
                .findFirst().orElseThrow();
            assertThat(info.paused()).isFalse();
        }
    }
}
