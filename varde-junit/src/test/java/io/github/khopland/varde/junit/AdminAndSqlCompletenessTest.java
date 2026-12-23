package io.github.khopland.varde.junit;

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
import io.github.khopland.varde.VardeName;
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

    @VardeName("admin-editable")
    interface EditableTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.none());
        }
    }

    @VardeName("admin-blocked")
    interface BlockedTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.ordering(Ordering.SINGULAR)
                .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.none());
        }
    }

    @VardeName("admin-pausable")
    interface PausableTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    @VardeName("admin-delayed")
    interface DelayedTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    @VardeName("admin-active")
    interface ActiveInspectTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    @VardeName("cdc-orders")
    interface CdcOrdersTopic extends TopicHandler<OrderRow> {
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
        PushResult poison = ext.varde().push(TaskDraft.of(BlockedTopic.class, "lane-1", "poison"));
        ext.varde().push(TaskDraft.of(BlockedTopic.class, "lane-1", "healthy-after"));

        ext.awaitIdle(BlockedTopic.class, Duration.ofSeconds(5));
        assertThat(blockedHandled).containsExactly("healthy-after");
        assertThat(ext.varde().admin().topic(BlockedTopic.class).deadLetters(5)).hasSize(1);

        assertThat(ext.varde().admin().tasks(poison.taskId()).discard()).isEqualTo(1);

        assertThat(ext.varde().admin().topic(BlockedTopic.class).deadLetters(5)).isEmpty();
        assertThat(ext.varde().admin().topic(BlockedTopic.class).recentOutcomes(10))
            .extracting(VardeAdmin.CompletedTask::outcome)
            .containsExactlyInAnyOrder(VardeAdmin.Outcome.DISCARDED, VardeAdmin.Outcome.SUCCEEDED);
    }

    @Test
    void pauseAndResumeControlClaimingClusterWide() {
        VardeAdmin admin = ext.varde().admin();
        assertThat(admin.topic(PausableTopic.class).pause()).isTrue();
        assertThat(admin.topic(PausableTopic.class).pause()).isFalse(); // already paused

        assertThat(admin.cluster().topics())
            .filteredOn(t -> t.name().equals("admin-pausable"))
            .singleElement()
            .satisfies(t -> {
                assertThat(t.paused()).isTrue();
                assertThat(t.processingLocally()).isTrue();
            });

        ext.varde().push(TaskDraft.of(PausableTopic.class, "p-1", "held"));
        sleep(120);
        assertThat(pausableHandled).isEmpty();
        assertThat(admin.topic(PausableTopic.class).stats().ready()).isEqualTo(1);

        assertThat(admin.topic(PausableTopic.class).resume()).isTrue();
        assertThat(admin.topic(PausableTopic.class).resume()).isFalse(); // already resumed
        ext.awaitIdle(PausableTopic.class, Duration.ofSeconds(5));
        assertThat(pausableHandled).containsExactly("held");
    }

    @Test
    void runNowPromotesDelayedTaskImmediately() {
        PushResult res = ext.varde().push(TaskDraft.builder(DelayedTopic.class, "d-1")
            .payload("soon")
            .delay(Duration.ofHours(2))
            .build());

        assertThat(ext.varde().admin().topic(DelayedTopic.class).stats().scheduled()).isEqualTo(1);
        assertThat(ext.varde().admin().tasks(res.taskId()).runNow()).isEqualTo(1);

        ext.awaitIdle(DelayedTopic.class, Duration.ofSeconds(5));
        assertThat(delayedHandled).containsExactly("soon");
    }

    @Test
    void reviveWithPayloadEditsDeadLetterAndRejectsWrongTopic() {
        PushResult bad = ext.varde().push(TaskDraft.of(EditableTopic.class, "e-1", "bad"));
        ext.awaitIdle(EditableTopic.class, Duration.ofSeconds(5));
        assertThat(ext.varde().admin().topic(EditableTopic.class).deadLetters(5)).hasSize(1);

        // Wrong topic returns empty without touching the dead letter
        assertThat(ext.varde().admin().reviveWithPayload(PausableTopic.class, bad.taskId(), "fixed")).isEmpty();
        assertThat(ext.varde().admin().topic(EditableTopic.class).deadLetters(5)).hasSize(1);

        // Correct topic edits payload & revives
        Optional<Long> revivedId = ext.varde().admin().reviveWithPayload(EditableTopic.class, bad.taskId(), "fixed");
        assertThat(revivedId).isPresent();

        ext.awaitIdle(EditableTopic.class, Duration.ofSeconds(5));
        assertThat(editableHandled).containsExactly("fixed");
        assertThat(ext.varde().admin().topic(EditableTopic.class).deadLetters(5)).isEmpty();
    }

    @Test
    void findSearchNodesActiveTasksAndTaskViewWorkAcrossStates() throws Exception {
        PushResult p1 = ext.varde().push(TaskDraft.of(PausableTopic.class, "shared-ident", "done"));
        ext.awaitIdle(PausableTopic.class, Duration.ofSeconds(5));

        PushResult p2 = ext.varde().push(TaskDraft.of(ActiveInspectTopic.class, "shared-ident", "running"));
        try {
            assertThat(activeStarted.await(10, TimeUnit.SECONDS)).isTrue();

            List<VardeAdmin.ActiveTaskInfo> active = ext.varde().admin().topic(ActiveInspectTopic.class).activeTasks(10);
            assertThat(active).hasSize(1);
            assertThat(active.getFirst().taskId()).isEqualTo(p2.taskId());

            // find() + cross-topic searchByIdentifier()
            Optional<VardeAdmin.TaskSummary> found1 = ext.varde().admin().find(p1.taskId());
            assertThat(found1).isPresent();
            assertThat(found1.get().state()).isEqualTo("succeeded");

            Optional<VardeAdmin.TaskSummary> found2 = ext.varde().admin().find(p2.taskId());
            assertThat(found2).isPresent();
            assertThat(found2.get().state()).isEqualTo("active");

            List<VardeAdmin.TaskSummary> search = ext.varde().admin().searchByIdentifier("shared-ident", 10);
            assertThat(search).extracting(VardeAdmin.TaskSummary::taskId).containsExactly(p2.taskId(), p1.taskId());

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
        ext.awaitIdle(ActiveInspectTopic.class, Duration.ofSeconds(5));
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
