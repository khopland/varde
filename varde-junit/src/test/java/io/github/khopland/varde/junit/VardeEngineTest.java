package io.github.khopland.varde.junit;



import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.TopicRef;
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
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class VardeEngineTest {

    record OrderItem(String sku, int qty) {}

    static final TopicRef<List<OrderItem>> ORDERS_TOPIC = TopicRef.of("orders", new TypeRef<List<OrderItem>>() {});
    interface OrdersTopic extends TopicHandler<List<OrderItem>> {
        @Override default TopicRef<List<OrderItem>> topic() { return ORDERS_TOPIC; }
    }

    static final TopicRef<String> SINGULAR_EVENTS_TOPIC = TopicRef.of("singular-events", String.class);
    interface SingularEventsTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return SINGULAR_EVENTS_TOPIC; }
    }

    static final TopicRef<String> BLOCKED_LANE_TOPIC = TopicRef.of("blocked-lane", String.class);
    interface BlockedLaneTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return BLOCKED_LANE_TOPIC; }
    }

    static final TopicRef<String> SINGULAR_ORDERED_TOPIC = TopicRef.of("singular-ordered", String.class);
    interface SingularOrderedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return SINGULAR_ORDERED_TOPIC; }
    }

    static final TopicRef<String> PARALLEL_BATCH_TOPIC = TopicRef.of("parallel-batch", String.class);
    interface ParallelBatchTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return PARALLEL_BATCH_TOPIC; }
    }

    static final TopicRef<String> WAKE_ON_CONN_TOPIC = TopicRef.of("wake-on-conn", String.class);
    interface WakeOnConnTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return WAKE_ON_CONN_TOPIC; }
    }

    private final Map<String, List<Integer>> orderedByKey = new ConcurrentHashMap<>();
    private final AtomicInteger orderedSucceeded = new AtomicInteger();
    private final Set<String> activeOrderedKeys = ConcurrentHashMap.newKeySet();
    private final AtomicInteger orderedOverlaps = new AtomicInteger();

    private final AtomicInteger parallelRunning = new AtomicInteger();
    private final AtomicInteger parallelMaxRunning = new AtomicInteger();
    private final AtomicInteger parallelDone = new AtomicInteger();
    private final CountDownLatch parallelBarrier = new CountDownLatch(3);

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

    @RegisterExtension
    final VardeExtension varde = VardeExtension.create().configure(b -> b
        .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
        .handler(new OrdersTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(2).batchSize(5).pollInterval(Duration.ofMillis(30));
            }

            @Override
            public Decision handle(Task<List<OrderItem>> task) {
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
            }
        })
        .handler(new SingularEventsTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.SINGULAR)
                    .concurrency(6)
                    .batchSize(5)
                    .pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) throws Exception {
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
            }
        })
        .handler(new BlockedLaneTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.SINGULAR)
                    .retryPolicy(RetryPolicy.none())
                    .concurrency(2)
                    .batchSize(1)
                    .pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                if ("poison".equals(task.payload()) && failPoison.get()) {
                    return Decision.deadLetter(new IllegalArgumentException("bad payload"));
                }
                blockedLaneProcessed.add(task.payload());
                return Decision.success();
            }
        })
        .handler(new SingularOrderedTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.SINGULAR)
                    .concurrency(6)
                    .batchSize(3)
                    .pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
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
                    orderedByKey.computeIfAbsent(key, _ -> new CopyOnWriteArrayList<>()).add(seq);
                    orderedSucceeded.incrementAndGet();
                    return Decision.success();
                } finally {
                    activeOrderedKeys.remove(key);
                }
            }
        })
        .handler(new ParallelBatchTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(3)
                    .batchSize(10)
                    .pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) throws Exception {
                int now = parallelRunning.incrementAndGet();
                parallelMaxRunning.accumulateAndGet(now, Math::max);
                try {
                    parallelBarrier.countDown();
                    parallelBarrier.await(5, TimeUnit.SECONDS);
                } finally {
                    parallelRunning.decrementAndGet();
                    parallelDone.incrementAndGet();
                }
                return Decision.success();
            }
        })
        .handler(new WakeOnConnTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1)
                    .batchSize(1)
                    // Long poll: only an explicit wake-up gets a task picked up quickly
                    .pollInterval(Duration.ofSeconds(30));
            }

            @Override
            public Decision handle(Task<String> task) {
                wakeHandled.add(String.valueOf(task.payload()));
                return Decision.success();
            }
        })
    );

    @Test
    void genericTypeRefPayloadCommitHookVirtualThreadAndReplay() throws Exception {
        List<OrderItem> items = List.of(new OrderItem("SKU-1", 2), new OrderItem("SKU-2", 5));
        PushResult res = varde.varde().push(
            TaskDraft.builder(ORDERS_TOPIC, "order-42")
                .payload(items)
                .header("traceId", "t-999")
                .build()
        );
        assertThat(res.status()).isEqualTo(PushResult.Status.ENQUEUED);

        varde.awaitIdle(ORDERS_TOPIC, Duration.ofSeconds(5));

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
        List<VardeAdmin.CompletedTask> outcomes = varde.varde().admin().topic(ORDERS_TOPIC).recentOutcomes(10);
        assertThat(outcomes).hasSize(1);
        assertThat(outcomes.getFirst().outcome()).isEqualTo(VardeAdmin.Outcome.SUCCEEDED);

        var replayedId = varde.varde().admin().replay(outcomes.getFirst().taskId(), outcomes.getFirst().completedAt());
        assertThat(replayedId).isPresent();

        varde.awaitIdle(ORDERS_TOPIC, Duration.ofSeconds(5));
        assertThat(receivedOrders).hasSize(2);
        assertThat(receivedOrders.get(1)).isEqualTo(items);
    }

    @Test
    void singularNeverRunsTwoTasksOfAnIdentifierAtOnce() {
        List<TaskDraft<String>> drafts = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            drafts.add(TaskDraft.of(SINGULAR_EVENTS_TOPIC, "customer-" + (i % 5), "ev-" + i));
        }
        varde.varde().pushAll(drafts);

        varde.awaitIdle(SINGULAR_EVENTS_TOPIC, Duration.ofSeconds(10));

        assertThat(singularProcessed.get()).isEqualTo(60);
        assertThat(singularOverlapViolations.get()).isZero();
    }

    @Test
    void deadLetterDoesNotBlockLaneAndCanBeRevived() throws Exception {
        PushResult poison = varde.varde().push(TaskDraft.of(BLOCKED_LANE_TOPIC, "case-1", "poison"));
        varde.varde().push(TaskDraft.of(BLOCKED_LANE_TOPIC, "case-1", "after-poison"));
        varde.varde().push(TaskDraft.of(BLOCKED_LANE_TOPIC, "case-2", "other-case"));

        varde.awaitIdle(BLOCKED_LANE_TOPIC, Duration.ofSeconds(5));
        assertThat(blockedLaneProcessed).containsExactlyInAnyOrder("other-case", "after-poison");
        assertThat(varde.varde().admin().topic(BLOCKED_LANE_TOPIC).stats().deadLetter()).isEqualTo(1);

        // Fix bug and revive dead letter -> poison succeeds too!
        failPoison.set(false);
        assertThat(varde.varde().admin().tasks(poison.taskId()).revive()).isEqualTo(1);

        varde.awaitIdle(BLOCKED_LANE_TOPIC, Duration.ofSeconds(5));
        assertThat(blockedLaneProcessed).containsExactlyInAnyOrder("other-case", "poison", "after-poison");
        assertThat(varde.varde().admin().topic(BLOCKED_LANE_TOPIC).deadLetters(10)).isEmpty();
    }

    @Test
    void movableClockPromotesDelayedTasksAndExpiresTtl() throws InterruptedException {
        varde.varde().push(
            TaskDraft.builder(ORDERS_TOPIC, "delayed-1")
                .payload(List.of(new OrderItem("FUTURE", 1)))
                .delay(Duration.ofMinutes(10))
                .build()
        );
        varde.varde().push(
            TaskDraft.builder(ORDERS_TOPIC, "expiring-1")
                .payload(List.of(new OrderItem("EXPIRED", 1)))
                .delay(Duration.ofMinutes(30))
                .ttl(Duration.ofMinutes(5))
                .build()
        );

        assertThat(varde.varde().admin().topic(ORDERS_TOPIC).stats().scheduled()).isEqualTo(2);
        assertThat(receivedOrders).isEmpty();

        // Advance Postgres clock by 11 minutes -> delayed-1 promotes and runs, expiring-1 expires via TTL!
        varde.advanceClock(Duration.ofMinutes(11));
        // Not awaitIdle: the background housekeeper can hold delayed-1's row lock while advanceClock's own
        // pass skips it (SKIP LOCKED), so the topic briefly shows nothing ready or active before the
        // promotion commits. Wait for both terminal outcomes instead.
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && varde.varde().admin().topic(ORDERS_TOPIC).recentOutcomes(10).size() < 2) {
            Thread.sleep(15);
        }

        assertThat(receivedOrders).hasSize(1);
        assertThat(receivedOrders.getFirst().getFirst().sku()).isEqualTo("FUTURE");
        List<VardeAdmin.CompletedTask> outcomes = varde.varde().admin().topic(ORDERS_TOPIC).recentOutcomes(10);
        assertThat(outcomes).extracting(VardeAdmin.CompletedTask::outcome)
            .containsExactlyInAnyOrder(VardeAdmin.Outcome.SUCCEEDED, VardeAdmin.Outcome.EXPIRED);
    }

    @Test
    void dedupKeyPreventsDuplicateActiveTasks() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        // Pause by pushing delayed tasks with the same dedupKey
        PushResult r1 = varde.varde().push(
            TaskDraft.builder(ORDERS_TOPIC, "d-1")
                .dedupKey("invoice-100")
                .delay(Duration.ofHours(1))
                .payload(List.of(new OrderItem("A", 1)))
                .build()
        );
        PushResult r2 = varde.varde().push(
            TaskDraft.builder(ORDERS_TOPIC, "d-2")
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
                drafts.add(TaskDraft.of(SINGULAR_ORDERED_TOPIC, "key-" + k, "key-" + k + ":" + seq));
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
            drafts.add(TaskDraft.of(PARALLEL_BATCH_TOPIC, "p-" + i, "p-" + i));
        }
        varde.varde().pushAll(drafts);

        awaitCount(parallelDone, 9, Duration.ofSeconds(10));
        assertThat(parallelMaxRunning.get()).isEqualTo(3);
    }

    @Test
    void explicitConnectionPushWakesWorkersAfterCommit() throws Exception {
        // Wait for LISTEN to be up and the worker to drain its startup wake-up and settle into its 30s poll wait
        long listenDeadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!((io.github.khopland.varde.engine.VardeEngine) varde.varde()).isListening()
            && System.nanoTime() < listenDeadline) {
            Thread.sleep(10);
        }
        varde.varde().push(TaskDraft.of(WAKE_ON_CONN_TOPIC, "w-0", "warmup"));
        varde.awaitIdle(WAKE_ON_CONN_TOPIC, Duration.ofSeconds(5));
        // Let the FIFO cursor's 100ms start-over sweep finish so the worker settles into its 30s poll wait
        Thread.sleep(200);
        varde.awaitIdle(WAKE_ON_CONN_TOPIC, Duration.ofSeconds(5));
        assertThat(wakeHandled).containsExactly("warmup");
        wakeHandled.clear();

        try (Connection conn = varde.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            Varde.Pusher pusher = varde.varde().on(conn);
            pusher.push(TaskDraft.of(WAKE_ON_CONN_TOPIC, "w-1", "in-tx"));
            conn.commit();

            Thread.sleep(500);
            assertThat(wakeHandled).as("committed but not announced yet").isEmpty();

            pusher.afterCommit();
            awaitContains(wakeHandled, "in-tx", Duration.ofSeconds(8));
        }

        try (Connection conn = varde.dataSource().getConnection()) {
            conn.setAutoCommit(true);
            varde.varde().on(conn).push(TaskDraft.of(WAKE_ON_CONN_TOPIC, "w-2", "auto-commit"));
            awaitContains(wakeHandled, "auto-commit", Duration.ofSeconds(8));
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
