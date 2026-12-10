package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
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
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end tests for PR 3 Admin & SQL completeness:
 * - discardDeadLetters (and unblocking SINGULAR blockLaneOnDeadLetter)
 * - pause / resume topic cluster-wide
 * - runNow promoting delayed tasks immediately
 * - reviveWithPayload (codec-validated edit & revive, topic scoping)
 * - find, searchByIdentifier, topics, nodes, activeTasks
 * - varde.heartbeat SQL wrapper, varde.task_view, and varde.create_trigger / drop_trigger
 */
class AdminAndSqlCompletenessTest {

    record OrderRow(long id, String status) {}

    private static final TopicRef<String> EDITABLE = TopicRef.of("admin-editable", String.class);
    private static final TopicRef<String> BLOCKED = TopicRef.of("admin-blocked", String.class);
    private static final TopicRef<String> PAUSABLE = TopicRef.of("admin-pausable", String.class);
    private static final TopicRef<String> DELAYED = TopicRef.of("admin-delayed", String.class);
    private static final TopicRef<String> ACTIVE_INSPECT = TopicRef.of("admin-active", String.class);
    private static final TopicRef<OrderRow> CDC_ORDERS = TopicRef.of("cdc-orders", OrderRow.class);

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
        .heartbeatInterval(Duration.ofMillis(60))
        .nodeLease(Duration.ofMillis(600))
        .topic(EDITABLE, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.none())
            .build(), task -> {
                if ("bad".equals(task.payload())) {
                    return Decision.deadLetter(new IllegalArgumentException("bad payload"));
                }
                editableHandled.add(task.payload());
                return Decision.success();
            })
        .topic(BLOCKED, TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .blockLaneOnDeadLetter(true)
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.none())
            .build(), task -> {
                if ("poison".equals(task.payload())) {
                    return Decision.deadLetter(new RuntimeException("poison"));
                }
                blockedHandled.add(task.payload());
                return Decision.success();
            })
        .topic(PAUSABLE, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .build(), task -> {
                pausableHandled.add(task.payload());
                return Decision.success();
            })
        .topic(DELAYED, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .build(), task -> {
                delayedHandled.add(task.payload());
                return Decision.success();
            })
        .topic(ACTIVE_INSPECT, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .build(), task -> {
                task.reportProgress(65, "crunching");
                activeStarted.countDown();
                releaseActive.await(5, TimeUnit.SECONDS);
                return Decision.success();
            })
        .topic(CDC_ORDERS, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .build(), task -> {
                cdcHeaders.set(task.headers());
                cdcHandled.add(task.payload());
                return Decision.success();
            })
    );

    @Test
    void discardDeadLettersRecordsDiscardedOutcomeAndUnblocksSingularLane() {
        PushResult poison = ext.varde().push(TaskDraft.of(BLOCKED, "lane-1", "poison"));
        ext.varde().push(TaskDraft.of(BLOCKED, "lane-1", "healthy-after"));

        // Wait for poison to dead-letter; healthy-after remains blocked behind it
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && ext.varde().admin().deadLetters(BLOCKED, 5).isEmpty()) {
            sleep(15);
        }
        sleep(80);
        assertThat(blockedHandled).isEmpty();
        assertThat(ext.varde().admin().stats(BLOCKED).ready()).isEqualTo(1);

        // Discard poison -> records DISCARDED and wakes workers so healthy-after runs immediately!
        assertThat(ext.varde().admin().discardDeadLetters(poison.taskId())).isEqualTo(1);
        ext.awaitIdle(BLOCKED, Duration.ofSeconds(5));

        assertThat(blockedHandled).containsExactly("healthy-after");
        assertThat(ext.varde().admin().deadLetters(BLOCKED, 5)).isEmpty();
        assertThat(ext.varde().admin().recentOutcomes(BLOCKED, 10))
            .extracting(VardeAdmin.CompletedTask::outcome)
            .containsExactlyInAnyOrder(VardeAdmin.Outcome.DISCARDED, VardeAdmin.Outcome.SUCCEEDED);
    }

    @Test
    void pauseAndResumeControlClaimingClusterWide() {
        VardeAdmin admin = ext.varde().admin();
        assertThat(admin.pause(PAUSABLE)).isTrue();
        assertThat(admin.pause(PAUSABLE)).isFalse(); // already paused

        assertThat(admin.topics())
            .filteredOn(t -> t.name().equals(PAUSABLE.name()))
            .singleElement()
            .satisfies(t -> {
                assertThat(t.paused()).isTrue();
                assertThat(t.processingLocally()).isTrue();
            });

        ext.varde().push(TaskDraft.of(PAUSABLE, "p-1", "held"));
        sleep(120);
        assertThat(pausableHandled).isEmpty();
        assertThat(admin.stats(PAUSABLE).ready()).isEqualTo(1);

        assertThat(admin.resume(PAUSABLE)).isTrue();
        assertThat(admin.resume(PAUSABLE)).isFalse(); // already resumed
        ext.awaitIdle(PAUSABLE, Duration.ofSeconds(5));
        assertThat(pausableHandled).containsExactly("held");
    }

    @Test
    void runNowPromotesDelayedTaskImmediately() {
        PushResult res = ext.varde().push(TaskDraft.builder(DELAYED, "d-1")
            .payload("soon")
            .delay(Duration.ofHours(2))
            .build());

        assertThat(ext.varde().admin().stats(DELAYED).scheduled()).isEqualTo(1);
        assertThat(ext.varde().admin().runNow(res.taskId())).isEqualTo(1);

        ext.awaitIdle(DELAYED, Duration.ofSeconds(5));
        assertThat(delayedHandled).containsExactly("soon");
    }

    @Test
    void reviveWithPayloadEditsDeadLetterAndRejectsWrongTopic() {
        PushResult bad = ext.varde().push(TaskDraft.of(EDITABLE, "e-1", "bad"));
        ext.awaitIdle(EDITABLE, Duration.ofSeconds(5));
        assertThat(ext.varde().admin().deadLetters(EDITABLE, 5)).hasSize(1);

        // Wrong topic returns empty without touching the dead letter
        assertThat(ext.varde().admin().reviveWithPayload(PAUSABLE, bad.taskId(), "fixed")).isEmpty();
        assertThat(ext.varde().admin().deadLetters(EDITABLE, 5)).hasSize(1);

        // Correct topic edits payload & revives
        Optional<Long> revivedId = ext.varde().admin().reviveWithPayload(EDITABLE, bad.taskId(), "fixed");
        assertThat(revivedId).isPresent();

        ext.awaitIdle(EDITABLE, Duration.ofSeconds(5));
        assertThat(editableHandled).containsExactly("fixed");
        assertThat(ext.varde().admin().deadLetters(EDITABLE, 5)).isEmpty();
    }

    @Test
    void findSearchNodesActiveTasksAndTaskViewWorkAcrossStates() throws Exception {
        PushResult p1 = ext.varde().push(TaskDraft.of(PAUSABLE, "shared-ident", "done"));
        ext.awaitIdle(PAUSABLE, Duration.ofSeconds(5));

        PushResult p2 = ext.varde().push(TaskDraft.of(ACTIVE_INSPECT, "shared-ident", "running"));
        assertThat(activeStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // Wait for progress flush
        long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
        List<VardeAdmin.ActiveTaskInfo> active = List.of();
        while (System.nanoTime() < deadline) {
            active = ext.varde().admin().activeTasks(ACTIVE_INSPECT, 10);
            if (!active.isEmpty() && Integer.valueOf(65).equals(active.getFirst().progress())) {
                break;
            }
            sleep(20);
        }
        assertThat(active).hasSize(1);
        assertThat(active.getFirst().progress()).isEqualTo(65);
        assertThat(active.getFirst().progressMessage()).isEqualTo("crunching");

        // find() + cross-topic searchByIdentifier()
        Optional<VardeAdmin.TaskSummary> found1 = ext.varde().admin().find(p1.taskId());
        assertThat(found1).isPresent();
        assertThat(found1.get().state()).isEqualTo("succeeded");

        Optional<VardeAdmin.TaskSummary> found2 = ext.varde().admin().find(p2.taskId());
        assertThat(found2).isPresent();
        assertThat(found2.get().state()).isEqualTo("active");
        assertThat(found2.get().progress()).isEqualTo(65);

        List<VardeAdmin.TaskSummary> search = ext.varde().admin().searchByIdentifier("shared-ident", 10);
        assertThat(search).extracting(VardeAdmin.TaskSummary::taskId).containsExactly(p2.taskId(), p1.taskId());

        // nodes()
        assertThat(ext.varde().admin().nodes()).anySatisfy(n -> assertThat(n.alive()).isTrue());

        // Direct SQL check on varde.task_view
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM varde.task_view WHERE identifier = 'shared-ident'");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(2);
        }

        releaseActive.countDown();
        ext.awaitIdle(ACTIVE_INSPECT, Duration.ofSeconds(5));
    }

    @Test
    void sqlHeartbeatWrapperAndCreateDropTriggerWorkEndToEnd() throws Exception {
        // 1. Public varde.heartbeat SQL wrapper for non-JVM workers
        try (Connection conn = ext.dataSource().getConnection()) {
            long nodeId;
            try (PreparedStatement ps = conn.prepareStatement("SELECT varde.register_node('py-worker', 30000)");
                 ResultSet rs = ps.executeQuery()) {
                rs.next();
                nodeId = rs.getLong(1);
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT alive, server_now, cancel_requested_ids FROM varde.heartbeat(?, 30000)")) {
                ps.setLong(1, nodeId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getBoolean(1)).isTrue();
                    assertThat(rs.getTimestamp(2)).isNotNull();
                }
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT varde.unregister_node(?)")) {
                ps.setLong(1, nodeId);
                ps.execute();
            }
        }

        // 2. Transactional CDC trigger via varde.create_trigger / drop_trigger
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE public.app_orders (id bigint PRIMARY KEY, status text NOT NULL)");
            st.execute("SELECT varde.create_trigger('public.app_orders', 'cdc-orders', "
                + "p_events => ARRAY['INSERT', 'UPDATE'], "
                + "p_condition => 'NEW.status = ''PAID''')");
            st.execute("INSERT INTO public.app_orders (id, status) VALUES (101, 'PENDING')");
            st.execute("INSERT INTO public.app_orders (id, status) VALUES (102, 'PAID')");
            st.execute("UPDATE public.app_orders SET status = 'PAID' WHERE id = 101");
        }

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && cdcHandled.size() < 2) {
            sleep(20);
        }
        assertThat(cdcHandled).containsExactlyInAnyOrder(
            new OrderRow(102, "PAID"),
            new OrderRow(101, "PAID")
        );
        assertThat(cdcHeaders.get()).containsEntry("varde-table", "public.app_orders");

        // Drop trigger -> further writes produce no tasks
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("SELECT varde.drop_trigger('public.app_orders', 'cdc-orders')");
            st.execute("INSERT INTO public.app_orders (id, status) VALUES (103, 'PAID')");
        }
        sleep(100);
        assertThat(cdcHandled).hasSize(2);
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
