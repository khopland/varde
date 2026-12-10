package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class VardeEngineTest {

    record OrderItem(String sku, int qty) {}

    private static final TopicRef<List<OrderItem>> ORDERS =
        TopicRef.of("orders", new TypeRef<>() {});
    private static final TopicRef<String> SINGULAR_EVENTS =
        TopicRef.of("singular-events", String.class);
    private static final TopicRef<String> BLOCKED_LANE =
        TopicRef.of("blocked-lane", String.class);
    private static final TopicRef<String> GROUPED =
        TopicRef.of("grouped", String.class);
    private static final TopicRef<String> SINGULAR_ORDERED =
        TopicRef.of("singular-ordered", String.class);
    private static final TopicRef<String> PARALLEL =
        TopicRef.of("parallel-batch", String.class);
    private static final TopicRef<String> WAKE_ON_CONN =
        TopicRef.of("wake-on-conn", String.class);

    private final Map<String, List<Integer>> orderedByKey = new ConcurrentHashMap<>();
    private final AtomicInteger orderedSucceeded = new AtomicInteger();
    private final Set<String> activeOrderedKeys = ConcurrentHashMap.newKeySet();
    private final AtomicInteger orderedOverlaps = new AtomicInteger();

    private final AtomicInteger parallelRunning = new AtomicInteger();
    private final AtomicInteger parallelMaxRunning = new AtomicInteger();
    private final AtomicInteger parallelDone = new AtomicInteger();

    private final List<String> wakeHandled = new CopyOnWriteArrayList<>();

    private final List<List<OrderItem>> receivedOrders = new CopyOnWriteArrayList<>();
    private final List<Map<String, String>> receivedHeaders = new CopyOnWriteArrayList<>();
    private final AtomicBoolean ranOnVirtualThread = new AtomicBoolean();
    private final AtomicInteger lastClaimToken = new AtomicInteger();

    private final Set<String> activeSingularKeys = ConcurrentHashMap.newKeySet();
    private final AtomicInteger singularOverlapViolations = new AtomicInteger();
    private final AtomicInteger singularProcessed = new AtomicInteger();

    private final AtomicBoolean failPoison = new AtomicBoolean(true);
    private final List<String> blockedLaneProcessed = new CopyOnWriteArrayList<>();

    private final Set<String> activeGroups = ConcurrentHashMap.newKeySet();
    private final AtomicInteger groupCapViolations = new AtomicInteger();
    private final AtomicInteger groupProcessed = new AtomicInteger();

    @RegisterExtension
    final VardeExtension varde = VardeExtension.create().configure(b -> b
        .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
        .topic(ORDERS, TopicOptions.builder().concurrency(2).batchSize(5).pollInterval(Duration.ofMillis(30)).build(), task -> {
            ranOnVirtualThread.set(Thread.currentThread().isVirtual());
            lastClaimToken.set(task.claimToken());
            receivedOrders.add(task.payload());
            receivedHeaders.add(task.headers());
            task.onCommit(conn -> {
                try (Statement st = conn.createStatement()) {
                    st.execute("CREATE TABLE IF NOT EXISTS order_audit (task_id bigint PRIMARY KEY, claim_token int NOT NULL)");
                }
                try (PreparedStatement ps = conn.prepareStatement("INSERT INTO order_audit (task_id, claim_token) VALUES (?, ?)")) {
                    ps.setLong(1, task.id());
                    ps.setInt(2, task.claimToken());
                    ps.executeUpdate();
                }
            });
            return Decision.success();
        })
        .topic(SINGULAR_EVENTS, TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .concurrency(6)
            .batchSize(5)
            .pollInterval(Duration.ofMillis(20))
            .build(), task -> {
            if (!activeSingularKeys.add(task.identifier())) {
                singularOverlapViolations.incrementAndGet();
            }
            try {
                Thread.sleep(5);
                singularProcessed.incrementAndGet();
            } finally {
                activeSingularKeys.remove(task.identifier());
            }
            return Decision.success();
        })
        .topic(BLOCKED_LANE, TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .blockLaneOnDeadLetter(true)
            .retryPolicy(RetryPolicy.none())
            .concurrency(2)
            .batchSize(1)
            .pollInterval(Duration.ofMillis(20))
            .build(), task -> {
            if ("poison".equals(task.payload()) && failPoison.get()) {
                return Decision.deadLetter(new IllegalArgumentException("bad payload"));
            }
            blockedLaneProcessed.add(task.payload());
            return Decision.success();
        })
        .topic(GROUPED, TopicOptions.builder()
            .ordering(Ordering.FIFO)
            .maxActivePerGroup(1)
            .concurrency(4)
            .batchSize(1)
            .pollInterval(Duration.ofMillis(20))
            .build(), task -> {
            String g = task.groupKey();
            if (g != null && !activeGroups.add(g)) {
                groupCapViolations.incrementAndGet();
            }
            try {
                Thread.sleep(10);
                groupProcessed.incrementAndGet();
            } finally {
                if (g != null) {
                    activeGroups.remove(g);
                }
            }
            return Decision.success();
        })
        .topic(SINGULAR_ORDERED, TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .concurrency(6)
            .batchSize(3)
            .pollInterval(Duration.ofMillis(20))
            .build(), task -> {
            String[] parts = String.valueOf(task.payload()).split(":");
            String key = parts[0];
            int seq = Integer.parseInt(parts[1]);
            if (!activeOrderedKeys.add(key)) {
                orderedOverlaps.incrementAndGet();
            }
            try {
                // Every third task fails its first attempt and must still run before the next one for its key
                if (seq % 3 == 0 && task.failures() == 0) {
                    return Decision.retryAfter(Duration.ofMillis(30), new IllegalStateException("first attempt"));
                }
                orderedByKey.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>()).add(seq);
                orderedSucceeded.incrementAndGet();
                return Decision.success();
            } finally {
                activeOrderedKeys.remove(key);
            }
        })
        .topic(PARALLEL, TopicOptions.builder()
            .concurrency(3)
            .batchSize(10)
            .pollInterval(Duration.ofMillis(20))
            .build(), task -> {
            int now = parallelRunning.incrementAndGet();
            parallelMaxRunning.accumulateAndGet(now, Math::max);
            try {
                Thread.sleep(150);
            } finally {
                parallelRunning.decrementAndGet();
                parallelDone.incrementAndGet();
            }
            return Decision.success();
        })
        .topic(WAKE_ON_CONN, TopicOptions.builder()
            .concurrency(1)
            .batchSize(1)
            // Long poll: only an explicit wake-up gets a task picked up quickly
            .pollInterval(Duration.ofSeconds(30))
            .build(), task -> {
            wakeHandled.add(String.valueOf(task.payload()));
            return Decision.success();
        })
    );

    @Test
    void genericTypeRefPayloadCommitHookVirtualThreadAndReplay() throws Exception {
        List<OrderItem> items = List.of(new OrderItem("SKATT-1", 2), new OrderItem("SKATT-2", 5));
        PushResult res = varde.varde().push(
            TaskDraft.builder(ORDERS, "order-42")
                .payload(items)
                .header("traceId", "t-999")
                .build()
        );
        assertThat(res.status()).isEqualTo(PushResult.Status.ENQUEUED);

        varde.awaitIdle(ORDERS, Duration.ofSeconds(5));

        assertThat(ranOnVirtualThread.get()).isTrue();
        assertThat(lastClaimToken.get()).isEqualTo(1);
        assertThat(receivedOrders).containsExactly(items);
        assertThat(receivedHeaders).containsExactly(Map.of("traceId", "t-999"));

        // Verify CommitHook wrote atomically in the completion transaction
        try (Connection conn = varde.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT claim_token FROM order_audit WHERE task_id = ?")) {
            ps.setLong(1, res.taskId());
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isEqualTo(1);
            }
        }

        // Verify replay joins task_outcome + task_body and re-executes exact original generic payload
        List<VardeAdmin.CompletedTask> outcomes = varde.varde().admin().recentOutcomes(ORDERS, 10);
        assertThat(outcomes).hasSize(1);
        assertThat(outcomes.getFirst().outcome()).isEqualTo(VardeAdmin.Outcome.SUCCEEDED);

        var replayedId = varde.varde().admin().replay(outcomes.getFirst().taskId(), outcomes.getFirst().completedAt());
        assertThat(replayedId).isPresent();

        varde.awaitIdle(ORDERS, Duration.ofSeconds(5));
        assertThat(receivedOrders).hasSize(2);
        assertThat(receivedOrders.get(1)).isEqualTo(items);
    }

    @Test
    void singularShardedClaimNeverOverlapsSameIdentifier() {
        List<TaskDraft<String>> drafts = new java.util.ArrayList<>();
        for (int i = 0; i < 60; i++) {
            drafts.add(TaskDraft.of(SINGULAR_EVENTS, "fnr-" + (i % 5), "ev-" + i));
        }
        varde.varde().pushAll(drafts);

        varde.awaitIdle(SINGULAR_EVENTS, Duration.ofSeconds(10));

        assertThat(singularProcessed.get()).isEqualTo(60);
        assertThat(singularOverlapViolations.get()).isZero();
    }

    @Test
    void deadLetterBlocksLaneUntilRevived() throws Exception {
        PushResult poison = varde.varde().push(TaskDraft.of(BLOCKED_LANE, "case-1", "poison"));
        varde.varde().push(TaskDraft.of(BLOCKED_LANE, "case-1", "after-poison"));
        varde.varde().push(TaskDraft.of(BLOCKED_LANE, "case-2", "other-case"));

        // Wait until poison dead-letters and case-2 runs
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            if (varde.varde().admin().deadLetters(BLOCKED_LANE, 10).size() == 1
                && blockedLaneProcessed.contains("other-case")) {
                break;
            }
            Thread.sleep(20);
        }

        assertThat(blockedLaneProcessed).containsExactly("other-case");
        assertThat(varde.varde().admin().stats(BLOCKED_LANE).ready()).isEqualTo(1);
        assertThat(varde.varde().admin().stats(BLOCKED_LANE).deadLetter()).isEqualTo(1);

        // Fix bug and revive dead letter -> both poison and after-poison drain!
        failPoison.set(false);
        assertThat(varde.varde().admin().reviveDeadLetters(poison.taskId())).isEqualTo(1);

        varde.awaitIdle(BLOCKED_LANE, Duration.ofSeconds(5));
        assertThat(blockedLaneProcessed).containsExactlyInAnyOrder("other-case", "poison", "after-poison");
        assertThat(varde.varde().admin().deadLetters(BLOCKED_LANE, 10)).isEmpty();
    }

    @Test
    void movableClockPromotesDelayedTasksAndExpiresTtl() {
        varde.varde().push(
            TaskDraft.builder(ORDERS, "delayed-1")
                .payload(List.of(new OrderItem("FUTURE", 1)))
                .delay(Duration.ofMinutes(10))
                .build()
        );
        varde.varde().push(
            TaskDraft.builder(ORDERS, "expiring-1")
                .payload(List.of(new OrderItem("EXPIRED", 1)))
                .delay(Duration.ofMinutes(30))
                .ttl(Duration.ofMinutes(5))
                .build()
        );

        assertThat(varde.varde().admin().stats(ORDERS).scheduled()).isEqualTo(2);
        assertThat(receivedOrders).isEmpty();

        // Advance Postgres clock by 11 minutes -> delayed-1 promotes and runs, expiring-1 expires via TTL!
        varde.advanceClock(Duration.ofMinutes(11));
        varde.awaitIdle(ORDERS, Duration.ofSeconds(5));

        assertThat(receivedOrders).hasSize(1);
        assertThat(receivedOrders.getFirst().getFirst().sku()).isEqualTo("FUTURE");
        List<VardeAdmin.CompletedTask> outcomes = varde.varde().admin().recentOutcomes(ORDERS, 10);
        assertThat(outcomes).extracting(VardeAdmin.CompletedTask::outcome)
            .containsExactlyInAnyOrder(VardeAdmin.Outcome.SUCCEEDED, VardeAdmin.Outcome.EXPIRED);
    }

    @Test
    void fairGroupCapEnforcesMaxActivePerGroup() {
        for (int i = 0; i < 16; i++) {
            varde.varde().push(
                TaskDraft.builder(GROUPED, "g-" + i)
                    .groupKey("tenant-" + (i % 2))
                    .payload("p-" + i)
                    .build()
            );
        }
        varde.awaitIdle(GROUPED, Duration.ofSeconds(5));
        assertThat(groupProcessed.get()).isEqualTo(16);
        assertThat(groupCapViolations.get()).isZero();
    }

    @Test
    void dedupKeyPreventsDuplicateActiveTasks() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        // Pause by pushing delayed tasks with the same dedupKey
        PushResult r1 = varde.varde().push(
            TaskDraft.builder(ORDERS, "d-1")
                .dedupKey("invoice-100")
                .delay(Duration.ofHours(1))
                .payload(List.of(new OrderItem("A", 1)))
                .build()
        );
        PushResult r2 = varde.varde().push(
            TaskDraft.builder(ORDERS, "d-2")
                .dedupKey("invoice-100")
                .delay(Duration.ofHours(1))
                .payload(List.of(new OrderItem("B", 2)))
                .build()
        );
        release.countDown();
        assertThat(r1.status()).isEqualTo(PushResult.Status.ENQUEUED);
        assertThat(r2.status()).isEqualTo(PushResult.Status.DEDUPLICATED);
        assertThat(r2.taskId()).isEqualTo(r1.taskId());
        assertThat(release.await(1, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void singularRunsEachKeyInPushOrderAcrossRetries() throws Exception {
        int keys = 5;
        int perKey = 8;
        List<TaskDraft<String>> drafts = new ArrayList<>();
        for (int seq = 0; seq < perKey; seq++) {
            for (int k = 0; k < keys; k++) {
                drafts.add(TaskDraft.of(SINGULAR_ORDERED, "key-" + k, "key-" + k + ":" + seq));
            }
        }
        varde.varde().pushAll(drafts);

        awaitCount(orderedSucceeded, keys * perKey, Duration.ofSeconds(20));

        List<Integer> expected = new ArrayList<>();
        for (int seq = 0; seq < perKey; seq++) {
            expected.add(seq);
        }
        for (int k = 0; k < keys; k++) {
            assertThat(orderedByKey.get("key-" + k)).as("order for key-" + k).isEqualTo(expected);
        }
        assertThat(orderedOverlaps.get()).isZero();
    }

    @Test
    void claimedBatchRunsInParallelButNeverAboveConcurrency() throws Exception {
        List<TaskDraft<String>> drafts = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            drafts.add(TaskDraft.of(PARALLEL, "p-" + i, "p-" + i));
        }
        varde.varde().pushAll(drafts);

        awaitCount(parallelDone, 9, Duration.ofSeconds(10));
        assertThat(parallelMaxRunning.get()).isEqualTo(3);
    }

    @Test
    void explicitConnectionPushWakesWorkersAfterCommit() throws Exception {
        // Let the worker finish its first (empty) claim and settle into its 30s poll wait
        Thread.sleep(300);

        try (Connection conn = varde.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            Varde.Pusher pusher = varde.varde().on(conn);
            pusher.push(TaskDraft.of(WAKE_ON_CONN, "w-1", "in-tx"));
            conn.commit();

            Thread.sleep(500);
            assertThat(wakeHandled).as("committed but not announced yet").isEmpty();

            pusher.afterCommit();
            awaitContains(wakeHandled, "in-tx", Duration.ofSeconds(3));
        }

        try (Connection conn = varde.dataSource().getConnection()) {
            conn.setAutoCommit(true);
            varde.varde().on(conn).push(TaskDraft.of(WAKE_ON_CONN, "w-2", "auto-commit"));
            awaitContains(wakeHandled, "auto-commit", Duration.ofSeconds(3));
        }
    }

    private static void awaitCount(AtomicInteger counter, int target, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (counter.get() < target && System.nanoTime() < deadline) {
            Thread.sleep(15);
        }
        assertThat(counter.get()).isEqualTo(target);
    }

    private static void awaitContains(List<String> list, String value, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!list.contains(value) && System.nanoTime() < deadline) {
            Thread.sleep(15);
        }
        assertThat(list).contains(value);
    }
}
