package io.github.khopland.varde.junit;


import io.github.khopland.varde.CompletedTask;
import io.github.khopland.varde.QueueState;
import io.github.khopland.varde.TaskOutcome;
import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.TopicExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Admin actions taken on one node must wake workers on another node through NOTIFY. The worker node
 * polls only every 30 s, so each assertion's few-second deadline can only be met by a cross-node wake-up.
 * The admin node registers no worker topics at all, as a separate admin service or UI node would.
 */
class CrossNodeAdminWakeUpTest {

    private static final Duration SLOW_POLL = Duration.ofSeconds(30);
    private static final Duration WAKE_DEADLINE = Duration.ofSeconds(5);

    private static final String BLOCKED_NAME = "xnode-blocked";
    private static final String PAUSABLE_NAME = "xnode-pausable";
    private static final String GATED_NAME = "xnode-gated";

    static final TopicRef<String> GATED_TOPIC = TopicRef.of(GATED_NAME, String.class);
    interface GatedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return GATED_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            slowPoll(o);
        }
    }

    static final TopicRef<String> BLOCKED_TOPIC = TopicRef.of(BLOCKED_NAME, String.class);
    interface BlockedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return BLOCKED_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            slowPoll(o);
            o.ordering(Ordering.SINGULAR);
        }
    }

    static final TopicRef<String> REVIVABLE_TOPIC = TopicRef.of("xnode-revivable", String.class);
    interface RevivableTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return REVIVABLE_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            slowPoll(o);
        }
    }

    static final TopicRef<String> DELAYED_TOPIC = TopicRef.of("xnode-delayed", String.class);
    interface DelayedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return DELAYED_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            slowPoll(o);
        }
    }

    static final TopicRef<String> PAUSABLE_TOPIC = TopicRef.of(PAUSABLE_NAME, String.class);
    interface PausableTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return PAUSABLE_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            slowPoll(o);
        }
    }

    static final TopicRef<String> TTL_SINGULAR_TOPIC = TopicRef.of("xnode-ttl-singular", String.class);
    interface TtlSingularTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return TTL_SINGULAR_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1)
                .batchSize(1)
                .pollInterval(SLOW_POLL)
                .ordering(Ordering.SINGULAR)
                .retryPolicy(RetryPolicy.standard()
                    .withBackoff(Duration.ofHours(1), Duration.ofHours(1))
                    .withMultiplier(1.0)
                    .withJitter(0.0)
                    .attempts(5));
        }
    }

    private final List<String> blockedHandled = new CopyOnWriteArrayList<>();
    private final List<String> revivableHandled = new CopyOnWriteArrayList<>();
    private final List<String> delayedHandled = new CopyOnWriteArrayList<>();
    private final List<String> pausableHandled = new CopyOnWriteArrayList<>();
    private final List<String> gatedHandled = new CopyOnWriteArrayList<>();
    private final AtomicBoolean failRevivableOnce = new AtomicBoolean(true);
    /** While false, the gate defers the gated topic for a day, as a rate limit out of tokens would. */
    private final AtomicBoolean gateOpen = new AtomicBoolean(false);
    private final java.util.concurrent.atomic.AtomicInteger gateDeferrals = new java.util.concurrent.atomic.AtomicInteger();

    private EmbeddedVardePostgres.TestDatabase db;
    private Varde worker;
    private Varde adminNode;

    @BeforeEach
    void startNodes() {
        db = EmbeddedVardePostgres.createDatabase();
        worker = Varde.builder(db.dataSource())
            .migrateSchema(false)
            .defaultRetention(io.github.khopland.varde.Retention.allOutcomes(Duration.ofDays(7)))
            .nodeName("worker")
            .heartbeatInterval(Duration.ofMillis(200))
            .nodeLease(Duration.ofSeconds(2))
            .handler((BlockedTopic) task -> {
                if ("poison".equals(task.payload())) {
                    return Decision.deadLetter(new IllegalStateException("poison"));
                }
                blockedHandled.add(task.payload());
                return Decision.success();
            })
            .handler((RevivableTopic) task -> {
                if (failRevivableOnce.compareAndSet(true, false)) {
                    return Decision.deadLetter(new IllegalStateException("first attempt fails"));
                }
                revivableHandled.add(task.payload());
                return Decision.success();
            })
            .handler((DelayedTopic) task -> {
                delayedHandled.add(task.payload());
                return Decision.success();
            })
            .handler((PausableTopic) task -> {
                pausableHandled.add(task.payload());
                return Decision.success();
            })
            .handler((GatedTopic) task -> {
                gatedHandled.add(task.payload());
                return Decision.success();
            })
            .extension(new TopicExtension() {
                @Override
                public String name() {
                    return "day-long-gate";
                }

                @Override
                public boolean appliesTo(String topic, TopicOptions options) {
                    return topic.equals(GATED_NAME);
                }

                @Override
                public ClaimGate claimGate(String topic, TopicOptions options) {
                    return maxTasks -> {
                        if (gateOpen.get()) {
                            return ClaimGate.ClaimPermit.allow(maxTasks);
                        }
                        gateDeferrals.incrementAndGet();
                        return ClaimGate.ClaimPermit.defer(Duration.ofDays(1));
                    };
                }
            })
            .build();
        worker.start();
        awaitTrue(() -> ((io.github.khopland.varde.engine.VardeEngine) worker).isListening());

        adminNode = Varde.builder(db.dataSource())
            .migrateSchema(false)
            .nodeName("admin")
            .producerOnly()
            .build();
        adminNode.start();
    }

    @AfterEach
    void stopNodes() {
        if (adminNode != null) {
            adminNode.close();
        }
        if (worker != null) {
            worker.close();
        }
        if (db != null) {
            db.close();
        }
    }

    private static void slowPoll(TopicOptions.Builder o) {
        o.concurrency(1)
            .batchSize(1)
            .pollInterval(SLOW_POLL)
            .retryPolicy(RetryPolicy.none());
    }

    @Test
    void discardOnAdminNodeRecordsDiscardedOutcome() {
        PushResult poison = adminNode.push(TaskDraft.of(BLOCKED_TOPIC, "lane-1", "poison"));
        adminNode.push(TaskDraft.of(BLOCKED_TOPIC, "lane-1", "after-poison"));
        awaitTrue(() -> !worker.admin().topic(BLOCKED_TOPIC).deadLetters(5).isEmpty());
        awaitTrue(() -> blockedHandled.contains("after-poison"));

        assertThat(adminNode.admin().tasks(poison.taskId()).discard()).isEqualTo(1);

        awaitTrue(() -> worker.admin().topic(BLOCKED_NAME).recentOutcomes(10).stream()
            .anyMatch(t -> t.outcome() == TaskOutcome.SUCCEEDED));
        assertThat(worker.admin().topic(BLOCKED_NAME).recentOutcomes(10))
            .extracting(CompletedTask::outcome)
            .contains(TaskOutcome.DISCARDED, TaskOutcome.SUCCEEDED);
    }

    @Test
    void reviveAndReplayOnAdminNodeWakeWorkerNode() {
        PushResult first = adminNode.push(TaskDraft.of(REVIVABLE_TOPIC, "r-1", "payload"));
        awaitTrue(() -> !worker.admin().topic(REVIVABLE_TOPIC).deadLetters(5).isEmpty());
        sleep(300);

        assertThat(adminNode.admin().tasks(first.taskId()).revive()).isEqualTo(1);
        awaitTrue(() -> revivableHandled.size() == 1);

        CompletedTask succeeded = awaitSucceeded();
        sleep(300);
        assertThat(adminNode.admin().replay(succeeded.taskId(), succeeded.completedAt())).isPresent();
        awaitTrue(() -> revivableHandled.size() == 2);
    }

    @Test
    void reviveWithPayloadOnAdminNodeWakesWorkerNode() {
        PushResult first = adminNode.push(TaskDraft.of(REVIVABLE_TOPIC, "r-2", "original"));
        awaitTrue(() -> !worker.admin().topic(REVIVABLE_TOPIC).deadLetters(5).isEmpty());
        sleep(300);

        assertThat(adminNode.admin().reviveWithPayload(REVIVABLE_TOPIC, first.taskId(), "edited")).isPresent();
        awaitTrue(() -> revivableHandled.contains("edited"));
    }

    @Test
    void runNowOnAdminNodeWakesWorkerNode() {
        PushResult delayed = adminNode.push(TaskDraft.builder(DELAYED_TOPIC, "d-1").payload("later").delay(Duration.ofHours(1)).build());
        sleep(300);
        assertThat(delayedHandled).isEmpty();

        assertThat(adminNode.admin().tasks(delayed.taskId()).runNow()).isEqualTo(1);
        awaitTrue(() -> delayedHandled.contains("later"));
    }

    @Test
    void bulkReviveOnAdminNodeWakesWorkerNode() {
        adminNode.push(TaskDraft.of(REVIVABLE_TOPIC, "r-bulk", "bulk"));
        awaitTrue(() -> !worker.admin().topic(REVIVABLE_TOPIC).deadLetters(5).isEmpty());
        sleep(300);

        TaskSelector sel = TaskSelector.builder(REVIVABLE_TOPIC).identifier("r-bulk").limit(10).build();
        assertThat(adminNode.admin().tasks(sel).revive()).isEqualTo(1);
        awaitTrue(() -> revivableHandled.contains("bulk"));
    }

    @Test
    void bulkRunNowAndRescheduleOnAdminNodeWakeWorkerNode() {
        adminNode.push(TaskDraft.builder(DELAYED_TOPIC, "d-bulk").payload("bulk-now").delay(Duration.ofHours(1)).build());
        PushResult moved = adminNode.push(TaskDraft.builder(DELAYED_TOPIC, "d-moved").payload("moved").delay(Duration.ofHours(1)).build());
        sleep(300);
        assertThat(delayedHandled).isEmpty();

        assertThat(adminNode.admin().tasks(TaskSelector.builder(DELAYED_TOPIC).identifier("d-bulk").limit(10).build()).runNow())
            .isEqualTo(1);
        awaitTrue(() -> delayedHandled.contains("bulk-now"));

        assertThat(adminNode.admin().tasks(moved.taskId()).reschedule(java.time.Instant.EPOCH)).isEqualTo(1);
        awaitTrue(() -> delayedHandled.contains("moved"));
    }

    @Test
    void resumeOnAdminNodeWakesWorkerNode() {
        // A claim already in flight when the pause commits can still pick up a task pushed right after it,
        // so let the worker's startup polls finish first
        sleep(300);
        assertThat(adminNode.admin().topic(PAUSABLE_NAME).pause()).isTrue();
        adminNode.push(TaskDraft.of(PAUSABLE_TOPIC, "p-1", "held"));
        sleep(300);
        assertThat(pausableHandled).isEmpty();

        assertThat(adminNode.admin().topic(PAUSABLE_NAME).resume()).isTrue();
        awaitTrue(() -> pausableHandled.contains("held"));
    }

    @Test
    void ttlExpiryOfWaitingRetryWakesWorkerNodeToUnblockSingularLane() throws Exception {
        // Queue a task that fails with a long retry backoff and a short TTL, followed by a second task on the same key
        List<String> ttlHandled = new CopyOnWriteArrayList<>();
        try (EmbeddedVardePostgres.TestDatabase localDb = EmbeddedVardePostgres.createDatabase()) {
            Varde localWorker = Varde.builder(localDb.dataSource())
                .migrateSchema(false)
                .nodeName("ttl-worker")
                .handler((TtlSingularTopic) task -> {
                    if ("expiring".equals(task.payload())) {
                        return Decision.retry(new IllegalStateException("retry later"));
                    }
                    ttlHandled.add(task.payload());
                    return Decision.success();
                })
                .build();
            localWorker.start();
            Varde localAdmin = Varde.builder(localDb.dataSource())
                .migrateSchema(false)
                .nodeName("ttl-admin")
                .producerOnly()
                .build();
            localAdmin.start();
            try {
                PushResult first = localAdmin.push(TaskDraft.builder(TTL_SINGULAR_TOPIC, "lane-ttl")
                    .payload("expiring")
                    .ttl(Duration.ofHours(1))
                    .build());
                localAdmin.push(TaskDraft.of(TTL_SINGULAR_TOPIC, "lane-ttl", "unblocked-after-ttl"));

                // Wait until the first task is in SCHEDULED (waiting retry), blocking the second task
                awaitTrue(() -> localWorker.admin().topic(TTL_SINGULAR_TOPIC).queuedTasks(QueueState.SCHEDULED, 0, 5)
                    .stream().anyMatch(t -> t.taskId() == first.taskId()));
                sleep(300);
                assertThat(ttlHandled).isEmpty();

                // Force the waiting retry's TTL into the past and run housekeeping on the admin node
                try (var conn = localDb.dataSource().getConnection(); var st = conn.createStatement()) {
                    st.execute("UPDATE varde.run_queue SET expires_at = now() - interval '1 second' WHERE task_id = " + first.taskId());
                }
                ((io.github.khopland.varde.engine.VardeEngine) localAdmin).runHousekeepingOnce();

                // The expired topic_id must be announced via NOTIFY so the 30s-polling worker wakes immediately
                awaitTrue(() -> ttlHandled.contains("unblocked-after-ttl"));
            } finally {
                localAdmin.close();
                localWorker.close();
            }
        }
    }

    @Test
    void announceReadyResolvesTopicsTheNodeHasNeverSeen() {
        sleep(300); // see resumeOnAdminNodeWakesWorkerNode
        assertThat(adminNode.admin().topic(PAUSABLE_NAME).pause()).isTrue();
        adminNode.push(TaskDraft.of(PAUSABLE_TOPIC, "p-2", "via-announce"));
        sleep(300);
        // Resume directly in SQL so nothing announces it, then announce from a node that has no cached id
        try (var conn = db.dataSource().getConnection(); var st = conn.createStatement()) {
            st.execute("UPDATE varde.topic SET paused_at = NULL WHERE name = '" + PAUSABLE_NAME + "'");
        } catch (java.sql.SQLException e) {
            throw new IllegalStateException(e);
        }
        Varde scheduler = Varde.builder(db.dataSource())
            .migrateSchema(false)
            .producerOnly()
            .build();
        scheduler.start();
        try {
            ((io.github.khopland.varde.engine.VardeEngine) scheduler).announceReady(PAUSABLE_NAME);
            awaitTrue(() -> pausableHandled.contains("via-announce"));
        } finally {
            scheduler.close();
        }
    }

    @Test
    void announceGateOnAdminNodeWakesWorkerTheGateDeferred() {
        deferGatedTask("rate-set");

        ((io.github.khopland.varde.engine.VardeEngine) adminNode).announceGate(GATED_NAME);
        awaitTrue(() -> gatedHandled.contains("rate-set"));
    }

    @Test
    void announceGateOnTheWorkerNodeWakesItsOwnDeferredWorker() {
        deferGatedTask("rate-local");

        ((io.github.khopland.varde.engine.VardeEngine) worker).announceGate(GATED_NAME);
        awaitTrue(() -> gatedHandled.contains("rate-local"));
    }

    /** Pushes a task, waits until the closed gate deferred it for a day, then opens the gate without waking anyone. */
    private void deferGatedTask(String payload) {
        adminNode.push(TaskDraft.of(GATED_TOPIC, payload, payload));
        // The worker's only slot asked the closed gate at least once, so it sleeps for a day, which a push won't cut
        awaitTrue(() -> gateDeferrals.get() > 0);
        gateOpen.set(true);
        assertThat(gatedHandled).isEmpty();
    }

    private CompletedTask awaitSucceeded() {
        long deadline = System.nanoTime() + WAKE_DEADLINE.toNanos();
        while (System.nanoTime() < deadline) {
            for (CompletedTask t : worker.admin().topic(REVIVABLE_TOPIC).recentOutcomes(10)) {
                if (t.outcome() == TaskOutcome.SUCCEEDED) {
                    return t;
                }
            }
            sleep(20);
        }
        throw new AssertionError("no succeeded outcome within " + WAKE_DEADLINE);
    }

    private static void awaitTrue(BooleanSupplier condition) {
        long deadline = System.nanoTime() + WAKE_DEADLINE.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            sleep(20);
        }
        assertThat(condition.getAsBoolean()).as("condition met within %s (worker polls every %s)", WAKE_DEADLINE, SLOW_POLL).isTrue();
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
