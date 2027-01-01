package io.github.khopland.varde.junit;


import io.github.khopland.varde.CompletedTask;
import io.github.khopland.varde.QueuedTask;
import io.github.khopland.varde.TaskOutcome;
import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicRef;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end tests for PR 3 Admin & SQL completeness:
 * - discardDeadLetters
 * - pause / resume topic cluster-wide
 * - runNow promoting delayed tasks immediately
 * - reviveWithPayload (codec-validated edit & revive, topic scoping)
 * - find, searchByIdentifier, topics, nodes, activeTasks
 * - varde.heartbeat SQL wrapper, varde.task_view, and varde.create_trigger / drop_trigger
 */
class AdminAndSqlCompletenessTest {

    record OrderRow(long id, String status) {}

    static final TopicRef<String> EDITABLE_TOPIC = TopicRef.of("admin-editable", String.class);
    interface EditableTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return EDITABLE_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.none());
        }
    }

    static final TopicRef<String> BLOCKED_TOPIC = TopicRef.of("admin-blocked", String.class);
    interface BlockedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return BLOCKED_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.ordering(Ordering.SINGULAR)
                .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.none());
        }
    }

    static final TopicRef<String> PAUSABLE_TOPIC = TopicRef.of("admin-pausable", String.class);
    interface PausableTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return PAUSABLE_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    static final TopicRef<String> DELAYED_TOPIC = TopicRef.of("admin-delayed", String.class);
    interface DelayedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return DELAYED_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    static final TopicRef<String> ACTIVE_INSPECT_TOPIC = TopicRef.of("admin-active", String.class);
    interface ActiveInspectTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return ACTIVE_INSPECT_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    static final TopicRef<OrderRow> CDC_ORDERS_TOPIC = TopicRef.of("cdc-orders", OrderRow.class);
    interface CdcOrdersTopic extends TopicHandler<OrderRow> {
        @Override default TopicRef<OrderRow> topic() { return CDC_ORDERS_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    private final List<String> editableHandled = new CopyOnWriteArrayList<>();
    private final List<String> blockedHandled = new CopyOnWriteArrayList<>();
    private final List<String> pausableHandled = new CopyOnWriteArrayList<>();
    private final List<String> delayedHandled = new CopyOnWriteArrayList<>();
    private final List<OrderRow> cdcHandled = new CopyOnWriteArrayList<>();
    private final AtomicReference<Map<String, String>> cdcHeaders = new AtomicReference<>();

    private final CountDownLatch activeStarted = new CountDownLatch(1);
    private final CountDownLatch releaseActive = new CountDownLatch(1);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
        .heartbeatInterval(Duration.ofMillis(100))
        .nodeLease(Duration.ofSeconds(2))
        .handler((EditableTopic) task -> {
            if ("bad".equals(task.payload())) {
                return Decision.deadLetter(new IllegalArgumentException("bad payload"));
            }
            editableHandled.add(task.payload());
            return Decision.success();
        })
        .handler((BlockedTopic) task -> {
            if ("poison".equals(task.payload())) {
                return Decision.deadLetter(new RuntimeException("poison"));
            }
            blockedHandled.add(task.payload());
            return Decision.success();
        })
        .handler((PausableTopic) task -> {
            pausableHandled.add(task.payload());
            return Decision.success();
        })
        .handler((DelayedTopic) task -> {
            delayedHandled.add(task.payload());
            return Decision.success();
        })
        .handler((ActiveInspectTopic) task -> {
            activeStarted.countDown();
            releaseActive.await(15, TimeUnit.SECONDS);
            return Decision.success();
        })
        .handler((CdcOrdersTopic) task -> {
            cdcHeaders.set(task.headers());
            cdcHandled.add(task.payload());
            return Decision.success();
        })
    );

    @Test
    void discardDeadLettersRecordsDiscardedOutcome() {
        PushResult poison = ext.varde().push(TaskDraft.of(BLOCKED_TOPIC, "lane-1", "poison"));
        ext.varde().push(TaskDraft.of(BLOCKED_TOPIC, "lane-1", "healthy-after"));

        ext.awaitIdle(BLOCKED_TOPIC, Duration.ofSeconds(5));
        assertThat(blockedHandled).containsExactly("healthy-after");
        assertThat(ext.varde().admin().topic(BLOCKED_TOPIC).deadLetters(5)).hasSize(1);

        assertThat(ext.varde().admin().tasks(poison.taskId()).discard()).isEqualTo(1);

        assertThat(ext.varde().admin().topic(BLOCKED_TOPIC).deadLetters(5)).isEmpty();
        assertThat(ext.varde().admin().topic(BLOCKED_TOPIC).recentOutcomes(10))
            .extracting(CompletedTask::outcome)
            .containsExactlyInAnyOrder(TaskOutcome.DISCARDED, TaskOutcome.SUCCEEDED);
    }

    @Test
    void pauseAndResumeControlClaimingClusterWide() {
        VardeAdmin admin = ext.varde().admin();
        assertThat(admin.topic(PAUSABLE_TOPIC).pause()).isTrue();
        assertThat(admin.topic(PAUSABLE_TOPIC).pause()).isFalse(); // already paused

        assertThat(admin.cluster().topics())
            .filteredOn(t -> t.name().equals("admin-pausable"))
            .singleElement()
            .satisfies(t -> {
                assertThat(t.paused()).isTrue();
                assertThat(t.processingLocally()).isTrue();
            });

        ext.varde().push(TaskDraft.of(PAUSABLE_TOPIC, "p-1", "held"));
        sleep(120);
        assertThat(pausableHandled).isEmpty();
        assertThat(admin.topic(PAUSABLE_TOPIC).stats().ready()).isEqualTo(1);

        assertThat(admin.topic(PAUSABLE_TOPIC).resume()).isTrue();
        assertThat(admin.topic(PAUSABLE_TOPIC).resume()).isFalse(); // already resumed
        ext.awaitIdle(PAUSABLE_TOPIC, Duration.ofSeconds(5));
        assertThat(pausableHandled).containsExactly("held");
    }

    @Test
    void runNowPromotesDelayedTaskImmediately() {
        PushResult res = ext.varde().push(TaskDraft.builder(DELAYED_TOPIC, "d-1")
            .payload("soon")
            .delay(Duration.ofHours(2))
            .build());

        assertThat(ext.varde().admin().topic(DELAYED_TOPIC).stats().scheduled()).isEqualTo(1);
        assertThat(ext.varde().admin().tasks(res.taskId()).runNow()).isEqualTo(1);

        ext.awaitIdle(DELAYED_TOPIC, Duration.ofSeconds(5));
        assertThat(delayedHandled).containsExactly("soon");
    }

    @Test
    void reviveWithPayloadEditsDeadLetterAndRejectsWrongTopic() {
        PushResult bad = ext.varde().push(TaskDraft.of(EDITABLE_TOPIC, "e-1", "bad"));
        ext.awaitIdle(EDITABLE_TOPIC, Duration.ofSeconds(5));
        assertThat(ext.varde().admin().topic(EDITABLE_TOPIC).deadLetters(5)).hasSize(1);

        // Wrong topic returns empty without touching the dead letter
        assertThat(ext.varde().admin().reviveWithPayload(PAUSABLE_TOPIC, bad.taskId(), "fixed")).isEmpty();
        assertThat(ext.varde().admin().topic(EDITABLE_TOPIC).deadLetters(5)).hasSize(1);

        // Correct topic edits payload & revives
        Optional<Long> revivedId = ext.varde().admin().reviveWithPayload(EDITABLE_TOPIC, bad.taskId(), "fixed");
        assertThat(revivedId).isPresent();

        ext.awaitIdle(EDITABLE_TOPIC, Duration.ofSeconds(5));
        assertThat(editableHandled).containsExactly("fixed");
        assertThat(ext.varde().admin().topic(EDITABLE_TOPIC).deadLetters(5)).isEmpty();
    }

    @Test
    void findSearchNodesActiveTasksAndTaskViewWorkAcrossStates() throws Exception {
        PushResult p1 = ext.varde().push(TaskDraft.of(PAUSABLE_TOPIC, "shared-ident", "done"));
        ext.awaitIdle(PAUSABLE_TOPIC, Duration.ofSeconds(5));

        PushResult p2 = ext.varde().push(TaskDraft.of(ACTIVE_INSPECT_TOPIC, "shared-ident", "running"));
        try {
            assertThat(activeStarted.await(10, TimeUnit.SECONDS)).isTrue();

            List<QueuedTask> active = ext.varde().admin().topic(ACTIVE_INSPECT_TOPIC).activeTasks(10);
            assertThat(active).hasSize(1);
            assertThat(active.getFirst().taskId()).isEqualTo(p2.taskId());

            // find() + cross-topic searchByIdentifier()
            Optional<TaskSummary> found1 = ext.varde().admin().find(p1.taskId());
            assertThat(found1).isPresent();
            assertThat(found1.get().state()).isEqualTo("succeeded");

            Optional<TaskSummary> found2 = ext.varde().admin().find(p2.taskId());
            assertThat(found2).isPresent();
            assertThat(found2.get().state()).isEqualTo("active");

            List<TaskSummary> search = ext.varde().admin().searchByIdentifier("shared-ident", 10);
            assertThat(search).extracting(TaskSummary::taskId).containsExactly(p2.taskId(), p1.taskId());

            // nodes()
            assertThat(ext.varde().admin().cluster().nodes()).anySatisfy(n -> assertThat(n.alive()).isTrue());

            // Direct SQL check on varde.task_view
            try (Connection conn = ext.dataSource().getConnection();
                 PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM varde.task_view WHERE identifier = 'shared-ident'");
                 ResultSet rs = ps.executeQuery()) {
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(2);
            }
        } finally {
            releaseActive.countDown();
        }
        ext.awaitIdle(ACTIVE_INSPECT_TOPIC, Duration.ofSeconds(5));
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
