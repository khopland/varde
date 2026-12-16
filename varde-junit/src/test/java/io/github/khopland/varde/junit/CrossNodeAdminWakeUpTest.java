package io.github.khopland.varde.junit;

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
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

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

    private static final TopicRef<String> BLOCKED = TopicRef.of("xnode-blocked", String.class);
    private static final TopicRef<String> REVIVABLE = TopicRef.of("xnode-revivable", String.class);
    private static final TopicRef<String> DELAYED = TopicRef.of("xnode-delayed", String.class);
    private static final TopicRef<String> PAUSABLE = TopicRef.of("xnode-pausable", String.class);

    private final List<String> blockedHandled = new CopyOnWriteArrayList<>();
    private final List<String> revivableHandled = new CopyOnWriteArrayList<>();
    private final List<String> delayedHandled = new CopyOnWriteArrayList<>();
    private final List<String> pausableHandled = new CopyOnWriteArrayList<>();
    private final AtomicBoolean failRevivableOnce = new AtomicBoolean(true);

    private EmbeddedVardePostgres.TestDatabase db;
    private Varde worker;
    private Varde adminNode;

    @BeforeEach
    void startNodes() {
        db = EmbeddedVardePostgres.createDatabase();
        worker = Varde.builder(db.dataSource())
            .migrateSchema(false)
            .managePartitions(false)
            .defaultRetention(io.github.khopland.varde.Retention.allOutcomes(Duration.ofDays(7)))
            .nodeName("worker")
            .heartbeatInterval(Duration.ofMillis(200))
            .nodeLease(Duration.ofSeconds(2))
            .topic(BLOCKED, slowPoll().ordering(Ordering.SINGULAR).blockLaneOnDeadLetter(true).build(), task -> {
                if ("poison".equals(task.payload())) {
                    return Decision.deadLetter(new IllegalStateException("poison"));
                }
                blockedHandled.add(task.payload());
                return Decision.success();
            })
            .topic(REVIVABLE, slowPoll().build(), task -> {
                if (failRevivableOnce.compareAndSet(true, false)) {
                    return Decision.deadLetter(new IllegalStateException("first attempt fails"));
                }
                revivableHandled.add(task.payload());
                return Decision.success();
            })
            .topic(DELAYED, slowPoll().build(), task -> {
                delayedHandled.add(task.payload());
                return Decision.success();
            })
            .topic(PAUSABLE, slowPoll().build(), task -> {
                pausableHandled.add(task.payload());
                return Decision.success();
            })
            .build();
        worker.start();
        awaitTrue(() -> ((io.github.khopland.varde.engine.VardeEngine) worker).isListening());

        adminNode = Varde.builder(db.dataSource())
            .migrateSchema(false)
            .managePartitions(false)
            .nodeName("admin")
            .processingEnabled(false)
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

    private static TopicOptions.Builder slowPoll() {
        return TopicOptions.builder()
            .concurrency(1)
            .batchSize(1)
            .pollInterval(SLOW_POLL)
            .retryPolicy(RetryPolicy.none());
    }

    @Test
    void discardOnAdminNodeUnblocksSingularLaneOnWorkerNode() {
        PushResult poison = adminNode.push(TaskDraft.of(BLOCKED, "lane-1", "poison"));
        adminNode.push(TaskDraft.of(BLOCKED, "lane-1", "after-poison"));
        awaitTrue(() -> !worker.admin().deadLetters(BLOCKED, 5).isEmpty());
        // The worker has gone back to its 30 s poll with after-poison blocked behind the dead letter
        sleep(300);
        assertThat(blockedHandled).isEmpty();

        assertThat(adminNode.admin().discardDeadLetters(poison.taskId())).isEqualTo(1);

        awaitTrue(() -> blockedHandled.contains("after-poison"));
        // The handler records "after-poison" before its completion commits, so wait for the outcome row
        awaitTrue(() -> worker.admin().recentOutcomes(BLOCKED.name(), 10).stream()
            .anyMatch(t -> t.outcome() == VardeAdmin.Outcome.SUCCEEDED));
        assertThat(worker.admin().recentOutcomes(BLOCKED.name(), 10))
            .extracting(VardeAdmin.CompletedTask::outcome)
            .contains(VardeAdmin.Outcome.DISCARDED, VardeAdmin.Outcome.SUCCEEDED);
    }

    @Test
    void reviveAndReplayOnAdminNodeWakeWorkerNode() {
        PushResult first = adminNode.push(TaskDraft.of(REVIVABLE, "r-1", "payload"));
        awaitTrue(() -> !worker.admin().deadLetters(REVIVABLE, 5).isEmpty());
        sleep(300);

        assertThat(adminNode.admin().reviveDeadLetters(first.taskId())).isEqualTo(1);
        awaitTrue(() -> revivableHandled.size() == 1);

        VardeAdmin.CompletedTask succeeded = awaitSucceeded();
        sleep(300);
        assertThat(adminNode.admin().replay(succeeded.taskId(), succeeded.completedAt())).isPresent();
        awaitTrue(() -> revivableHandled.size() == 2);
    }

    @Test
    void reviveWithPayloadOnAdminNodeWakesWorkerNode() {
        PushResult first = adminNode.push(TaskDraft.of(REVIVABLE, "r-2", "original"));
        awaitTrue(() -> !worker.admin().deadLetters(REVIVABLE, 5).isEmpty());
        sleep(300);

        assertThat(adminNode.admin().reviveWithPayload(REVIVABLE, first.taskId(), "edited")).isPresent();
        awaitTrue(() -> revivableHandled.contains("edited"));
    }

    @Test
    void runNowOnAdminNodeWakesWorkerNode() {
        PushResult delayed = adminNode.push(TaskDraft.builder(DELAYED, "d-1").payload("later").delay(Duration.ofHours(1)).build());
        sleep(300);
        assertThat(delayedHandled).isEmpty();

        assertThat(adminNode.admin().runNow(delayed.taskId())).isEqualTo(1);
        awaitTrue(() -> delayedHandled.contains("later"));
    }

    @Test
    void bulkReviveOnAdminNodeWakesWorkerNode() {
        adminNode.push(TaskDraft.of(REVIVABLE, "r-bulk", "bulk"));
        awaitTrue(() -> !worker.admin().deadLetters(REVIVABLE, 5).isEmpty());
        sleep(300);

        VardeAdmin.Selector sel = VardeAdmin.Selector.builder(REVIVABLE).identifier("r-bulk").limit(10).build();
        assertThat(adminNode.admin().reviveDeadLetters(sel)).isEqualTo(1);
        awaitTrue(() -> revivableHandled.contains("bulk"));
    }

    @Test
    void bulkRunNowAndRescheduleOnAdminNodeWakeWorkerNode() {
        adminNode.push(TaskDraft.builder(DELAYED, "d-bulk").payload("bulk-now").delay(Duration.ofHours(1)).build());
        PushResult moved = adminNode.push(TaskDraft.builder(DELAYED, "d-moved").payload("moved").delay(Duration.ofHours(1)).build());
        sleep(300);
        assertThat(delayedHandled).isEmpty();

        assertThat(adminNode.admin().runNow(VardeAdmin.Selector.builder(DELAYED).identifier("d-bulk").limit(10).build()))
            .isEqualTo(1);
        awaitTrue(() -> delayedHandled.contains("bulk-now"));

        assertThat(adminNode.admin().reschedule(java.time.Instant.EPOCH, moved.taskId())).isEqualTo(1);
        awaitTrue(() -> delayedHandled.contains("moved"));
    }

    @Test
    void resumeOnAdminNodeWakesWorkerNode() {
        // A claim already in flight when the pause commits can still pick up a task pushed right after it,
        // so let the worker's startup polls finish first
        sleep(300);
        assertThat(adminNode.admin().pause(PAUSABLE.name())).isTrue();
        adminNode.push(TaskDraft.of(PAUSABLE, "p-1", "held"));
        sleep(300);
        assertThat(pausableHandled).isEmpty();

        assertThat(adminNode.admin().resume(PAUSABLE.name())).isTrue();
        awaitTrue(() -> pausableHandled.contains("held"));
    }

    @Test
    void ttlExpiryOfWaitingRetryWakesWorkerNodeToUnblockSingularLane() throws Exception {
        // Queue a task that fails with a long retry backoff and a short TTL, followed by a second task on the same key
        TopicRef<String> ttlSingular = TopicRef.of("xnode-ttl-singular", String.class);
        List<String> ttlHandled = new CopyOnWriteArrayList<>();
        try (EmbeddedVardePostgres.TestDatabase localDb = EmbeddedVardePostgres.createDatabase()) {
            Varde localWorker = Varde.builder(localDb.dataSource())
                .migrateSchema(false)
                .managePartitions(false)
                .nodeName("ttl-worker")
                .topic(ttlSingular, TopicOptions.builder()
                    .concurrency(1)
                    .batchSize(1)
                    .pollInterval(SLOW_POLL)
                    .ordering(Ordering.SINGULAR)
                    .retryPolicy(new RetryPolicy(Duration.ofHours(1), 1.0, Duration.ofHours(1), 0.0, 5, null))
                    .build(), task -> {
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
                .managePartitions(false)
                .nodeName("ttl-admin")
                .processingEnabled(false)
                .build();
            localAdmin.start();
            try {
                PushResult first = localAdmin.push(TaskDraft.builder(ttlSingular, "lane-ttl")
                    .payload("expiring")
                    .ttl(Duration.ofHours(1))
                    .build());
                localAdmin.push(TaskDraft.of(ttlSingular, "lane-ttl", "unblocked-after-ttl"));

                // Wait until the first task is in SCHEDULED (waiting retry), blocking the second task
                awaitTrue(() -> localWorker.admin().queuedTasks(ttlSingular, VardeAdmin.QueueState.SCHEDULED, 0, 5)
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
        assertThat(adminNode.admin().pause(PAUSABLE.name())).isTrue();
        adminNode.push(TaskDraft.of(PAUSABLE, "p-2", "via-announce"));
        sleep(300);
        // Resume directly in SQL so nothing announces it, then announce from a node that has no cached id
        try (var conn = db.dataSource().getConnection(); var st = conn.createStatement()) {
            st.execute("UPDATE varde.topic SET paused_at = NULL WHERE name = '" + PAUSABLE.name() + "'");
        } catch (java.sql.SQLException e) {
            throw new IllegalStateException(e);
        }
        Varde scheduler = Varde.builder(db.dataSource())
            .migrateSchema(false)
            .managePartitions(false)
            .processingEnabled(false)
            .build();
        scheduler.start();
        try {
            ((io.github.khopland.varde.engine.VardeEngine) scheduler).announceReady(PAUSABLE.name());
            awaitTrue(() -> pausableHandled.contains("via-announce"));
        } finally {
            scheduler.close();
        }
    }

    private VardeAdmin.CompletedTask awaitSucceeded() {
        long deadline = System.nanoTime() + WAKE_DEADLINE.toNanos();
        while (System.nanoTime() < deadline) {
            for (VardeAdmin.CompletedTask t : worker.admin().recentOutcomes(REVIVABLE, 10)) {
                if (t.outcome() == VardeAdmin.Outcome.SUCCEEDED) {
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
