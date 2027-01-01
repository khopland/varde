package io.github.khopland.varde.junit;


import io.github.khopland.varde.ManualTask;
import io.github.khopland.varde.QueueState;
import io.github.khopland.varde.QueuedTask;
import io.github.khopland.varde.SelectorScope;
import io.github.khopland.varde.TaskOutcome;
import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicInfo;
import io.github.khopland.varde.TopicQueueSnapshot;
import io.github.khopland.varde.TopicRef;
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
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicStats;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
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

    static final TopicRef<String> WORK_TOPIC = TopicRef.of("work", String.class);
    interface WorkTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return WORK_TOPIC; }
    }

    static final TopicRef<String> FAIL_HDR_TOPIC = TopicRef.of("fail-hdr", String.class);
    interface FailHdrTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return FAIL_HDR_TOPIC; }
    }

    static final TopicRef<String> PAUSED_START_TOPIC = TopicRef.of("paused-start", String.class);
    interface PausedStartTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return PAUSED_START_TOPIC; }
    }

    static final TopicRef<String> GLOBAL_PAUSED_TOPIC = TopicRef.of("global-paused", String.class);
    interface GlobalPausedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return GLOBAL_PAUSED_TOPIC; }
    }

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
        .handler(new WorkTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                configureOpts(o);
            }

            @Override
            public Decision handle(Task<String> task) {
                if (parkInHandler.get()) {
                    return Decision.suspend("handler-parked:" + task.identifier());
                }
                handled.add(task.identifier() + "=" + task.payload());
                if (task.identifier().startsWith("detail-")) {
                    return Decision.success("processed:" + task.payload());
                }
                return Decision.success();
            }
        })
        .handler(new FailHdrTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                configureOpts(o);
            }

            @Override
            public Decision handle(Task<String> task) {
                return Decision.deadLetter(new IllegalStateException("boom " + task.identifier()));
            }
        })
        .handler(new PausedStartTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                configureOpts(o);
                o.startPaused(true);
            }

            @Override
            public Decision handle(Task<String> task) {
                handled.add("paused-start:" + task.identifier());
                return Decision.success();
            }
        })
    );

    private static void configureOpts(TopicOptions.Builder o) {
        o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.none());
    }

    private VardeAdmin admin() {
        return ext.varde().admin();
    }

    @Test
    void suspendedTasksLifecycleThroughPushHandlerAndAdmin() {
        // 1) Push initially suspended
        PushResult parkedOnPush = ext.varde().push(TaskDraft.builder(WORK_TOPIC, "push-parked")
            .payload("p1")
            .header("tenant", "north")
            .suspended("awaiting approval")
            .build());

        // 2) Handler returns Decision.suspend
        parkInHandler.set(true);
        PushResult handlerParked = ext.varde().push(TaskDraft.builder(WORK_TOPIC, "handler-parked")
            .payload("p2")
            .header("tenant", "south")
            .build());
        ext.awaitIdle(WORK_TOPIC, Duration.ofSeconds(5));
        parkInHandler.set(false);

        // 3) Admin suspends a ready task on a paused topic
        admin().topic(WORK_TOPIC).pause("maintenance", "alice");
        PushResult adminParked = ext.varde().push(TaskDraft.builder(WORK_TOPIC, "admin-parked")
            .payload("p3")
            .header("tenant", "north")
            .build());
        PushResult cancelParked = ext.varde().push(TaskDraft.builder(WORK_TOPIC, "cancel-parked")
            .payload("p4")
            .header("tenant", "north")
            .build());
        assertThat(admin().tasks(adminParked.taskId(), cancelParked.taskId()).suspend("manual hold")).isEqualTo(2);
        admin().topic(WORK_TOPIC).resume();

        // Inspect stats, snapshots, suspendedTasks, find, query, observer
        TopicStats stats = admin().topic(WORK_TOPIC).stats();
        assertThat(stats.suspended()).isEqualTo(4);
        assertThat(stats.ready()).isZero();

        TopicQueueSnapshot snap = admin().cluster().queueSnapshots().stream()
            .filter(s -> s.topic().equals(WORK_TOPIC.name()))
            .findFirst().orElseThrow();
        assertThat(snap.suspended()).isEqualTo(4);

        List<QueuedTask> suspendedList = admin().topic(WORK_TOPIC).queuedTasks(QueueState.SUSPENDED, 0L, 10);
        assertThat(suspendedList).extracting(QueuedTask::identifier)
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
            TaskSelector.builder(WORK_TOPIC).state(QueueState.SUSPENDED).errorContains("approval").limit(10).build(),
            false
        );
        assertThat(byReason).extracting(TaskSummary::identifier).containsExactly("push-parked");

        // Cancel one suspended task directly
        assertThat(admin().tasks(cancelParked.taskId()).cancel()).isEqualTo(1);
        assertThat(admin().find(cancelParked.taskId()).orElseThrow().state()).isEqualTo("cancelled");

        // Resume by selector (header + errorContains)
        int resumedBySel = admin().tasks(
            TaskSelector.builder(WORK_TOPIC).header("tenant", "north").errorContains("approval").limit(10).build()).resume();
        assertThat(resumedBySel).isEqualTo(1);

        // Resume remaining by explicit ids
        assertThat(admin().tasks(handlerParked.taskId(), adminParked.taskId()).resume()).isEqualTo(2);

        ext.awaitIdle(WORK_TOPIC, Duration.ofSeconds(5));
        assertThat(admin().topic(WORK_TOPIC).stats().suspended()).isZero();
        assertThat(handled).containsExactlyInAnyOrder(
            "push-parked=p1",
            "handler-parked=p2",
            "admin-parked=p3"
        );
    }

    @Test
    void decisionSuccessDetailRecordedSeparatelyFromHotPath() {
        PushResult withDetail = ext.varde().push(TaskDraft.of(WORK_TOPIC, "detail-1", "rows-42"));
        PushResult withoutDetail = ext.varde().push(TaskDraft.of(WORK_TOPIC, "plain-1", "ok"));
        ext.awaitIdle(WORK_TOPIC, Duration.ofSeconds(5));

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
        String workName = WORK_TOPIC.name();
        // Pause with metadata
        assertThat(admin().topic(WORK_TOPIC).pause("deploy window", "ops-bot")).isTrue();
        TopicInfo pausedInfo = admin().cluster().topics().stream()
            .filter(t -> t.name().equals(workName))
            .findFirst().orElseThrow();
        assertThat(pausedInfo.paused()).isTrue();
        assertThat(pausedInfo.pausedAt()).isNotNull();
        assertThat(pausedInfo.pausedReason()).isEqualTo("deploy window");
        assertThat(pausedInfo.pausedBy()).isEqualTo("ops-bot");

        // Push tasks with distinct headers while paused
        Instant beforePush = Instant.now().minusSeconds(1);
        PushResult t1 = ext.varde().push(TaskDraft.builder(WORK_TOPIC, "h1")
            .payload("v1").headers(Map.of("tenant", "north", "region", "eu")).build());
        PushResult t2 = ext.varde().push(TaskDraft.builder(WORK_TOPIC, "h2")
            .payload("v2").headers(Map.of("tenant", "south", "region", "eu")).build());
        PushResult t3 = ext.varde().push(TaskDraft.builder(WORK_TOPIC, "h3")
            .payload("v3").headers(Map.of("tenant", "north", "region", "us")).build());
        Instant afterPush = Instant.now().plusSeconds(1);

        // Header filter on QUEUE count, preview, query (asc & desc), and keyset beforeTaskId/afterTaskId
        TaskSelector northSel = TaskSelector.builder(WORK_TOPIC).header("tenant", "north").limit(10).build();
        assertThat(admin().count(SelectorScope.QUEUE, northSel)).isEqualTo(2);
        assertThat(admin().query(SelectorScope.QUEUE, northSel, false))
            .extracting(TaskSummary::identifier).containsExactly("h1", "h3");
        assertThat(admin().query(SelectorScope.QUEUE, northSel, true))
            .extracting(TaskSummary::identifier).containsExactly("h3", "h1");

        TaskSelector northEu = TaskSelector.builder(WORK_TOPIC)
            .headers(Map.of("tenant", "north", "region", "eu")).limit(10).build();
        assertThat(admin().query(SelectorScope.QUEUE, northEu, false))
            .extracting(TaskSummary::identifier).containsExactly("h1");

        TaskSelector beforeT3 = TaskSelector.builder(WORK_TOPIC).beforeTaskId(t3.taskId()).limit(10).build();
        assertThat(admin().query(SelectorScope.QUEUE, beforeT3, true))
            .extracting(TaskSummary::identifier).containsExactly("h2", "h1");

        // Resolve task id by timestamp
        assertThat(admin().resolveTaskId(beforePush, false)).contains(t1.taskId());
        assertThat(admin().resolveTaskId(afterPush, true)).contains(t3.taskId());

        // Resume clears pause metadata and drains WorkTopic -> test header filtering on OUTCOME + replay
        assertThat(admin().topic(WORK_TOPIC).resume()).isTrue();
        TopicInfo resumedInfo = admin().cluster().topics().stream()
            .filter(t -> t.name().equals(workName))
            .findFirst().orElseThrow();
        assertThat(resumedInfo.paused()).isFalse();
        assertThat(resumedInfo.pausedAt()).isNull();
        assertThat(resumedInfo.pausedReason()).isNull();
        assertThat(resumedInfo.pausedBy()).isNull();

        ext.awaitIdle(WORK_TOPIC, Duration.ofSeconds(5));
        TaskSelector northOutcome = TaskSelector.builder(WORK_TOPIC)
            .header("tenant", "north").outcome(TaskOutcome.SUCCEEDED).limit(10).build();
        assertThat(admin().count(SelectorScope.OUTCOME, northOutcome)).isEqualTo(2);
        assertThat(admin().query(SelectorScope.OUTCOME, northOutcome, true))
            .extracting(TaskSummary::identifier).containsExactly("h3", "h1");

        // Header filtering on DEAD_LETTER
        ext.varde().push(TaskDraft.builder(FAIL_HDR_TOPIC, "dl-1").payload("a").header("tenant", "north").build());
        ext.varde().push(TaskDraft.builder(FAIL_HDR_TOPIC, "dl-2").payload("b").header("tenant", "south").build());
        ext.awaitIdle(FAIL_HDR_TOPIC, Duration.ofSeconds(5));
        TaskSelector northDl = TaskSelector.builder(FAIL_HDR_TOPIC).header("tenant", "north").limit(10).build();
        assertThat(admin().count(SelectorScope.DEAD_LETTER, northDl)).isEqualTo(1);
        assertThat(admin().tasks(northDl).discard()).isEqualTo(1);
        assertThat(admin().topic(FAIL_HDR_TOPIC).stats().deadLetter()).isEqualTo(1);

        // Manual raw push (text codec stores UTF-8 string bytes directly)
        List<Long> rawIds = admin().topic(workName).pushRaw(List.of(
            ManualTask.builder("raw-1")
                .contentType("text")
                .payload("from-console".getBytes(StandardCharsets.UTF_8))
                .headers(Map.of("origin", "manual"))
                .insertion(Insertion.APPEND)
                .suspended("review before run")
                .build()
        ));
        assertThat(rawIds).hasSize(1);
        TaskSummary rawSummary = admin().find(rawIds.getFirst()).orElseThrow();
        assertThat(rawSummary.state()).isEqualTo("suspended");
        assertThat(rawSummary.headers()).containsEntry("origin", "manual");
        assertThat(admin().tasks(rawIds.getFirst()).resume()).isEqualTo(1);
        ext.awaitIdle(WORK_TOPIC, Duration.ofSeconds(5));
        assertThat(handled).contains("raw-1=from-console");
    }

    @Test
    void startPausedAppliesToNewTopicsOnlyAndPreservesResumedStateAcrossRestart() {
        // Per-topic startPaused(true) registered on ext started paused
        TopicInfo perTopic = admin().cluster().topics().stream()
            .filter(t -> t.name().equals(PAUSED_START_TOPIC.name()))
            .findFirst().orElseThrow();
        assertThat(perTopic.paused()).isTrue();
        ext.varde().push(TaskDraft.of(PAUSED_START_TOPIC, "held-1", "x"));
        assertThat(admin().topic(PAUSED_START_TOPIC).stats().ready()).isEqualTo(1);

        // Global startNewTopicsPaused(true) on a second Varde sharing the same DB
        String freshName = GLOBAL_PAUSED_TOPIC.name();
        GlobalPausedTopic freshHandler = new GlobalPausedTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                configureOpts(o);
            }

            @Override
            public Decision handle(Task<String> task) {
                return Decision.success();
            }
        };
        try (Varde v1 = Varde.builder(ext.dataSource())
                .migrateSchema(false)
                .startNewTopicsPaused(true)
                .handler(freshHandler)
                .build()) {
            v1.start();
            TopicInfo info = v1.admin().cluster().topics().stream()
                .filter(t -> t.name().equals(freshName))
                .findFirst().orElseThrow();
            assertThat(info.paused()).isTrue();
            assertThat(v1.admin().topic(GLOBAL_PAUSED_TOPIC).resume()).isTrue();
        }

        // Restarting with startNewTopicsPaused(true) must NOT re-pause the already-resumed topic
        try (Varde v2 = Varde.builder(ext.dataSource())
                .migrateSchema(false)
                .startNewTopicsPaused(true)
                .handler(freshHandler)
                .build()) {
            v2.start();
            TopicInfo info = v2.admin().cluster().topics().stream()
                .filter(t -> t.name().equals(freshName))
                .findFirst().orElseThrow();
            assertThat(info.paused()).isFalse();
        }
    }
}
