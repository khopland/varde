package io.github.khopland.varde.concurrency;

import java.io.InterruptedIOException;
import java.net.ConnectException;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.junit.VardeTester;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class AdaptiveConcurrencyIntegrationTest {

    private static final TopicRef<String> WEBHOOKS = TopicRef.of("webhooks", String.class);
    private static final TopicRef<String> EMAILS = TopicRef.of("emails", String.class);
    private static final TopicRef<String> BULK = TopicRef.of("bulk", String.class);
    private static final TopicRef<String> BACKGROUND = TopicRef.of("background", String.class);
    private static final TopicRef<String> URGENT = TopicRef.of("urgent", String.class);

    @Nested
    class AdaptiveDownstreamThrottling {

        private final AtomicInteger throttleRemaining = new AtomicInteger();
        private final AtomicInteger succeeded = new AtomicInteger();

        private final AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .initialConcurrency(3)
            .maxConcurrency(10)
            .backoffRatio(0.5)
            .backoffCooldown(Duration.ofSeconds(1))
            .maxBackoffPause(Duration.ofSeconds(2))
            .additiveIncrease(1.0)
            .build();

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create()
            .manualProcessing()
            .configure(b -> b
                .extension(adaptive)
                .topic(WEBHOOKS, opts -> opts
                    .concurrency(12)
                    .batchSize(4)
                    .pollInterval(Duration.ofMillis(20)),
                    _ -> {
                        if (throttleRemaining.getAndDecrement() > 0) {
                            return Decision.retryAfter(
                                Duration.ofSeconds(2), new ConnectException("HTTP 429 Too Many Requests"));
                        }
                        succeeded.incrementAndGet();
                        return Decision.success();
                    }));

        @Test
        void rampsUpUnderHealthyLoadDropsOn429BackpressureAndDrainsCleanly() {
            Varde varde = ext.varde();
            VardeTester tester = ext.tester();

            for (int i = 0; i < 18; i++) {
                varde.push(WEBHOOKS, "ok-" + i, "payload-" + i);
            }
            tester.drain(WEBHOOKS);

            assertThat(succeeded).hasValue(18);
            int peakLimit = adaptive.limit(WEBHOOKS);
            assertThat(peakLimit).as("ramped up from initial=3").isGreaterThanOrEqualTo(5);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();

            VardeHealth healthySnapshot = varde.health();
            assertThat(healthySnapshot.status()).isEqualTo(VardeHealth.Status.UP);
            Map<String, String> diagBefore = healthySnapshot.extensionDiagnostics().get("adaptive-concurrency");
            assertThat(diagBefore).isNotNull();
            assertThat(diagBefore.get("webhooks")).contains("limit=" + peakLimit + "/10", "inFlight=0", "state=NORMAL");

            throttleRemaining.set(4);
            for (int i = 0; i < 6; i++) {
                varde.push(WEBHOOKS, "throttled-" + i, "payload-" + i);
            }
            int stepped = tester.step(WEBHOOKS);
            assertThat(stepped).isGreaterThan(0);

            int reducedLimit = adaptive.limit(WEBHOOKS);
            assertThat(reducedLimit).as("dropped multiplicatively on 429").isLessThan(peakLimit);
            ConcurrencySnapshot duringBackoff = adaptive.snapshot(WEBHOOKS);
            assertThat(duringBackoff).isNotNull();
            assertThat(duringBackoff.backpressureEvents()).isGreaterThanOrEqualTo(1L);
            assertThat(duringBackoff.state()).isEqualTo(ConcurrencySnapshot.State.BACKOFF_PAUSE);
            assertThat(varde.health().extensionDiagnostics().get("adaptive-concurrency").get("webhooks"))
                .contains("BACKOFF_PAUSE");

            tester.drain(WEBHOOKS);

            assertThat(succeeded).hasValue(24);
            tester.assertNoDeadLetters();
            assertThat(adaptive.inFlight(WEBHOOKS)).as("zero leaked permits").isZero();
            assertThat(varde.health().status()).isEqualTo(VardeHealth.Status.UP);
        }
    }

    @Test
    void idleSharedTopicsDoNotSpinAgainstPostgres() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            AdaptiveConcurrency shared = AdaptiveConcurrency.builder()
                .name("shared-idle")
                .topics(WEBHOOKS, EMAILS)
                .shared()
                .minConcurrency(1)
                .initialConcurrency(4)
                .maxConcurrency(4)
                .deferDelay(Duration.ofMillis(50))
                .build();

            try (Varde varde = Varde.builder(db.dataSource())
                    .migrateSchema(false)
                    .heartbeatInterval(Duration.ofMillis(200))
                    .nodeLease(Duration.ofSeconds(5))
                    .extension(shared)
                    .topic(WEBHOOKS, opts -> opts.concurrency(8).batchSize(4).pollInterval(Duration.ofMillis(200)),
                        _ -> Decision.success())
                    .topic(EMAILS, opts -> opts.concurrency(8).batchSize(4).pollInterval(Duration.ofMillis(200)),
                        _ -> Decision.success())
                    .build()) {
                varde.start();
                varde.push(WEBHOOKS, "w-1", "v");
                varde.push(EMAILS, "e-1", "v");

                try (VardeTester tester = VardeTester.of(varde)) {
                    tester.awaitIdle();
                    long deferredAtIdle = shared.deferredCount();
                    tester.awaitIdle();
                    assertThat(shared.deferredCount() - deferredAtIdle)
                        .as("no idle shared spin loop")
                        .isLessThan(25L);
                }
            }
            assertThat(shared.totalInFlight()).isZero();
        }
    }

    @Test
    void batchHandlerClaimsFullBatchesAndCapsConcurrentPartialBatchesStrictly() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
                .topics(BULK)
                .minConcurrency(1)
                .initialConcurrency(2)
                .maxConcurrency(2)
                .deferDelay(Duration.ofMillis(20))
                .build();

            AtomicInteger inHandler = new AtomicInteger();
            AtomicInteger maxConcurrentHandlers = new AtomicInteger();
            AtomicInteger maxObservedBatch = new AtomicInteger();
            AtomicInteger processed = new AtomicInteger();
            CountDownLatch firstEntered = new CountDownLatch(1);
            CountDownLatch secondEntered = new CountDownLatch(2);
            CountDownLatch releaseFirstTwo = new CountDownLatch(1);

            try (Varde varde = Varde.builder(db.dataSource())
                    .migrateSchema(false)
                    .heartbeatInterval(Duration.ofMillis(200))
                    .nodeLease(Duration.ofSeconds(5))
                    .extension(adaptive)
                    // Topic concurrency is 16 with batchSize 50, while adaptive maxConcurrency is 2 batches
                    .batchTopic(BULK, opts -> opts.concurrency(16).batchSize(50).pollInterval(Duration.ofMillis(20)),
                        batch -> {
                            int now = inHandler.incrementAndGet();
                            maxConcurrentHandlers.accumulateAndGet(now, Math::max);
                            maxObservedBatch.accumulateAndGet(batch.size(), Math::max);
                            try {
                                if (secondEntered.getCount() > 0) {
                                    firstEntered.countDown();
                                    secondEntered.countDown();
                                    releaseFirstTwo.await(5, TimeUnit.SECONDS);
                                }
                                processed.addAndGet(batch.size());
                                return Map.of();
                            } finally {
                                inHandler.decrementAndGet();
                            }
                        })
                    .build()) {
                varde.start();
                // Push 1 task -> slot 0 claims partial batch #1 and blocks
                varde.push(BULK, "trickle-0", "v");
                assertThat(firstEntered.await(5, TimeUnit.SECONDS)).isTrue();
                // Push 1 task -> slot 1 claims partial batch #2 and blocks
                varde.push(BULK, "trickle-1", "v");
                assertThat(secondEntered.await(5, TimeUnit.SECONDS)).isTrue();
                // Push 6 more tasks -> remaining 14 slots MUST defer while the 2 partial batches hold permits
                for (int i = 2; i < 8; i++) {
                    varde.push(BULK, "trickle-" + i, "v");
                }
                awaitCondition("extra slots deferred while 2 partial batches hold permits",
                    () -> adaptive.deferredCount() >= 1L);
                assertThat(maxConcurrentHandlers.get())
                    .as("partial batches must never exceed batch concurrency limit=2")
                    .isEqualTo(2);
                releaseFirstTwo.countDown();

                try (VardeTester tester = VardeTester.of(varde)) {
                    tester.awaitIdle();
                    // Now push 200 rows in manual mode and verify full 50-task batches are claimed
                    tester.setManualProcessing(true);
                    for (int i = 0; i < 200; i++) {
                        varde.push(BULK, "full-" + i, "v");
                    }
                    tester.drain(BULK);
                    tester.assertNoDeadLetters();
                }

                assertThat(processed).hasValue(208);
                assertThat(maxConcurrentHandlers.get()).isLessThanOrEqualTo(2);
                assertThat(maxObservedBatch).hasValue(50);
                assertThat(varde.health().extensionDiagnostics().get("adaptive-concurrency").get("bulk"))
                    .contains("batches");
            }
            assertThat(adaptive.inFlight(BULK)).isZero();
        }
    }

    @Test
    void sharedBatchTopicClaimsFullBatchesWithoutThrottlingToTaskCount() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            AdaptiveConcurrency shared = AdaptiveConcurrency.builder()
                .name("shared-bulk")
                .topics(BULK, EMAILS)
                .shared()
                .minConcurrency(1)
                .initialConcurrency(4)
                .maxConcurrency(4)
                .build();

            AtomicInteger maxObservedBatch = new AtomicInteger();
            AtomicInteger handlerCalls = new AtomicInteger();
            AtomicInteger processed = new AtomicInteger();
            try (Varde varde = Varde.builder(db.dataSource())
                    .migrateSchema(false)
                    .heartbeatInterval(Duration.ofMillis(200))
                    .nodeLease(Duration.ofSeconds(5))
                    .extension(shared)
                    .batchTopic(BULK, opts -> opts.concurrency(4).batchSize(50).pollInterval(Duration.ofMillis(20)),
                        batch -> {
                            handlerCalls.incrementAndGet();
                            maxObservedBatch.accumulateAndGet(batch.size(), Math::max);
                            processed.addAndGet(batch.size());
                            return Map.of();
                        })
                    .topic(EMAILS, opts -> opts.concurrency(4).pollInterval(Duration.ofMillis(20)),
                        _ -> Decision.success())
                    .build()) {
                try (VardeTester tester = VardeTester.of(varde)) {
                    tester.setManualProcessing(true);
                    varde.start();
                    for (int i = 0; i < 200; i++) {
                        varde.push(BULK, "shared-row-" + i, "v");
                    }
                    // Step one batch at a time so concurrent FIFO slots do not split a batch via cursor wrap-around
                    for (int b = 0; b < 4; b++) {
                        assertThat(tester.step(BULK)).isEqualTo(50);
                    }
                    assertThat(tester.step(BULK)).isZero();
                    tester.assertNoDeadLetters();
                }
                assertThat(processed).hasValue(200);
                assertThat(maxObservedBatch).hasValue(50);
                assertThat(handlerCalls.get()).isEqualTo(4);
            }
            assertThat(shared.totalInFlight()).isZero();
        }
    }

    @Test
    void sharedModeDoesNotStarveQuietTopicBehindBusyTopic() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            AdaptiveConcurrency shared = AdaptiveConcurrency.builder()
                .name("shared-fair")
                .topics(WEBHOOKS, EMAILS)
                .shared()
                .minConcurrency(1)
                .initialConcurrency(1)
                .maxConcurrency(1)
                .deferDelay(Duration.ofMillis(20))
                .build();

            AtomicInteger webhooksRan = new AtomicInteger();
            CountDownLatch firstWebhookEntered = new CountDownLatch(1);
            CountDownLatch releaseFirstWebhook = new CountDownLatch(1);
            CountDownLatch emailDone = new CountDownLatch(1);
            AtomicInteger webhooksRanBeforeEmail = new AtomicInteger();

            try (Varde varde = Varde.builder(db.dataSource())
                    .migrateSchema(false)
                    .heartbeatInterval(Duration.ofMillis(200))
                    .nodeLease(Duration.ofSeconds(5))
                    .extension(shared)
                    .topic(WEBHOOKS, opts -> opts.concurrency(4).batchSize(1).pollInterval(Duration.ofMillis(20)),
                        _ -> {
                            int n = webhooksRan.incrementAndGet();
                            if (n == 1) {
                                firstWebhookEntered.countDown();
                                releaseFirstWebhook.await(5, TimeUnit.SECONDS);
                            }
                            return Decision.success();
                        })
                    .topic(EMAILS, opts -> opts.concurrency(2).batchSize(1).pollInterval(Duration.ofMillis(20)),
                        _ -> {
                            webhooksRanBeforeEmail.set(webhooksRan.get());
                            emailDone.countDown();
                            return Decision.success();
                        })
                    .build()) {
                varde.start();
                for (int i = 0; i < 40; i++) {
                    varde.push(WEBHOOKS, "busy-" + i, "v");
                }
                assertThat(firstWebhookEntered.await(5, TimeUnit.SECONDS)).isTrue();
                // Push 1 quiet email task while webhooks holds the only shared permit
                varde.push(EMAILS, "quiet-1", "v");
                awaitCondition("emails deferred behind busy webhooks", () -> shared.deferredCount() >= 1L);
                releaseFirstWebhook.countDown();

                assertThat(emailDone.await(5, TimeUnit.SECONDS)).isTrue();
                // Quiet topic must run promptly rather than waiting for all 40 busy tasks to finish
                assertThat(webhooksRanBeforeEmail.get())
                    .as("quiet topic should not be starved behind entire busy backlog")
                    .isLessThan(20);

                try (VardeTester tester = VardeTester.of(varde)) {
                    tester.awaitIdle();
                    tester.assertNoDeadLetters();
                }
            }
            assertThat(shared.totalInFlight()).isZero();
        }
    }

    @Test
    void sharedModeLimitOneWithMultiSlotIdlePeerDoesNotRepeatedlyWakeIdlePeer() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            AdaptiveConcurrency shared = AdaptiveConcurrency.builder()
                .name("shared-busy-vs-idle")
                .topics(WEBHOOKS, EMAILS)
                .shared()
                .minConcurrency(1)
                .initialConcurrency(1)
                .maxConcurrency(1)
                .deferDelay(Duration.ofMillis(50))
                .build();

            AtomicInteger emptyPeerClaims = new AtomicInteger();
            io.github.khopland.varde.extension.TopicExtension peerCounter = new io.github.khopland.varde.extension.TopicExtension() {
                @Override
                public String name() {
                    return "peer-counter";
                }

                @Override
                public boolean appliesTo(String topic, io.github.khopland.varde.TopicOptions options) {
                    return topic.equals(EMAILS.name());
                }

                @Override
                public io.github.khopland.varde.extension.ClaimGate claimGate(
                    String topic, io.github.khopland.varde.TopicOptions options
                ) {
                    return new io.github.khopland.varde.extension.ClaimGate() {
                        @Override
                        public ClaimPermit beforeClaim(int maxTasks) {
                            return ClaimPermit.allow(maxTasks);
                        }

                        @Override
                        public void afterClaim(int allowed, int claimed) {
                            if (claimed == 0) {
                                emptyPeerClaims.incrementAndGet();
                            }
                        }
                    };
                }
            };

            AtomicInteger busyDone = new AtomicInteger();
            AtomicInteger peerDone = new AtomicInteger();
            try (Varde varde = Varde.builder(db.dataSource())
                    .migrateSchema(false)
                    .heartbeatInterval(Duration.ofMillis(200))
                    .nodeLease(Duration.ofSeconds(5))
                    .extension(shared)
                    .extension(peerCounter)
                    .topic(WEBHOOKS, opts -> opts.concurrency(4).batchSize(1).pollInterval(Duration.ofMillis(50)),
                        _ -> {
                            busyDone.incrementAndGet();
                            return Decision.success();
                        })
                    .topic(EMAILS, opts -> opts.concurrency(6).batchSize(1).pollInterval(Duration.ofSeconds(5)),
                        _ -> {
                            peerDone.incrementAndGet();
                            return Decision.success();
                        })
                    .build()) {
                varde.start();
                try (VardeTester tester = VardeTester.of(varde)) {
                    // Let initial startup polls settle before measuring empty claims during the busy run
                    tester.awaitIdle();
                    int baselineEmptyClaims = emptyPeerClaims.get();

                    // Push 150 busy tasks interspersed with 2 trickle tasks on the 6-slot quiet peer so all 6 peer
                    // slots wake and contend at shared limit=1, then drain to empty while busy keeps running.
                    for (int i = 0; i < 150; i++) {
                        varde.push(WEBHOOKS, "busy-" + i, "v");
                        if (i == 20 || i == 60) {
                            varde.push(EMAILS, "trickle-" + i, "v");
                        }
                    }
                    awaitCondition("all busy and trickle peer tasks completed",
                        () -> busyDone.get() == 150 && peerDone.get() == 2);
                    tester.awaitIdle();
                    tester.assertNoDeadLetters();

                    assertThat(busyDone).hasValue(150);
                    assertThat(peerDone).hasValue(2);
                    // Without the foundWork fix, the 6-slot peer re-enters waitingTopics and gets woken on
                    // nearly every busy completion (~100+ empty peer claims). With the fix, each trickle burst
                    // causes only a few empty claims before the peer parks cleanly.
                    assertThat(emptyPeerClaims.get() - baselineEmptyClaims)
                        .as("multi-slot idle peer must not be woken repeatedly by busy topic completions")
                        .isLessThan(25);
                }
            }
            assertThat(shared.totalInFlight()).isZero();
        }
    }

    @Test
    void adminCancelDoesNotTriggerBackpressureWhileExecutionTimeoutDoes() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
                .topics(WEBHOOKS, EMAILS)
                .minConcurrency(1)
                .initialConcurrency(6)
                .maxConcurrency(6)
                .backoffRatio(0.5)
                .backoffCooldown(Duration.ZERO)
                .build();

            CountDownLatch cancelStarted = new CountDownLatch(1);
            CountDownLatch wrappedCancelStarted = new CountDownLatch(1);
            CountDownLatch timeoutStarted = new CountDownLatch(1);

            try (Varde varde = Varde.builder(db.dataSource())
                    .migrateSchema(false)
                    .heartbeatInterval(Duration.ofMillis(50))
                    .nodeLease(Duration.ofSeconds(5))
                    .extension(adaptive)
                    .topic(WEBHOOKS, opts -> opts
                        .concurrency(6)
                        .batchSize(1)
                        .executionTimeout(Duration.ofSeconds(30))
                        .pollInterval(Duration.ofMillis(20)),
                        task -> {
                            if ("cancel-me".equals(task.payload())) {
                                cancelStarted.countDown();
                                new CountDownLatch(1).await();
                            } else if ("cancel-io".equals(task.payload())) {
                                wrappedCancelStarted.countDown();
                                try {
                                    new CountDownLatch(1).await();
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    InterruptedIOException io = new InterruptedIOException("cancelled socket");
                                    io.initCause(e);
                                    throw io;
                                }
                            }
                            return Decision.success();
                        })
                    .topic(EMAILS, opts -> opts
                        .concurrency(6)
                        .batchSize(1)
                        .executionTimeout(Duration.ofMillis(200))
                        .pollInterval(Duration.ofMillis(20)),
                        task -> {
                            if ("timeout-wrapped".equals(task.payload())) {
                                timeoutStarted.countDown();
                                try {
                                    new CountDownLatch(1).await();
                                } catch (InterruptedException e) {
                                    // Handler restores interrupt flag and throws a plain RuntimeException
                                    Thread.currentThread().interrupt();
                                    throw new RuntimeException("downstream call aborted");
                                }
                            }
                            return Decision.success();
                        })
                    .build()) {
                varde.start();

                // 1. Plain admin cancel -> must NOT drop limit
                long cancelTaskId = varde.push(WEBHOOKS, "k-cancel", "cancel-me").taskId();
                assertThat(cancelStarted.await(5, TimeUnit.SECONDS)).isTrue();
                varde.admin().tasks(cancelTaskId).cancel();
                awaitCondition("cancelled task settled", () -> varde.admin().topic(WEBHOOKS).stats().active() == 0);
                assertThat(adaptive.limit(WEBHOOKS)).as("admin cancel is not downstream overload").isEqualTo(6);

                // 2. Admin cancel surfacing as InterruptedIOException -> must NOT drop limit
                long cancelIoId = varde.push(WEBHOOKS, "k-cancel-io", "cancel-io").taskId();
                assertThat(wrappedCancelStarted.await(5, TimeUnit.SECONDS)).isTrue();
                varde.admin().tasks(cancelIoId).cancel();
                awaitCondition("wrapped cancelled task settled", () -> varde.admin().topic(WEBHOOKS).stats().active() == 0);
                assertThat(adaptive.limit(WEBHOOKS)).as("wrapped admin cancel is not downstream overload").isEqualTo(6);
                assertThat(adaptive.backpressureCount()).isZero();

                // 3. Execution timeout restoring interrupt flag and throwing RuntimeException -> MUST drop limit (6 -> 3)
                varde.push(EMAILS, "k-timeout", "timeout-wrapped");
                assertThat(timeoutStarted.await(5, TimeUnit.SECONDS)).isTrue();
                awaitCondition("timeout triggers backpressure drop", () -> adaptive.limit(EMAILS) < 6);
                assertThat(adaptive.limit(EMAILS)).isEqualTo(3);
                assertThat(adaptive.backpressureCount()).isGreaterThanOrEqualTo(1L);
            }
        }
    }

    @Test
    void poolBackpressureProtectsConstrainedHikariPoolAndRecoversWhenTrafficSubsides() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource pool = db.newPool(8)) {

            AtomicInteger backgroundExecuted = new AtomicInteger();
            CountDownLatch backgroundDone = new CountDownLatch(3);
            CountDownLatch urgentDone = new CountDownLatch(2);

            PoolBackpressure poolGuard = PoolBackpressure.builder()
                .excludeTopics(URGENT)
                .maxUtilization(0.75)
                .resumeUtilization(0.50)
                .deferDelay(Duration.ofMillis(50))
                .build();

            try (Varde varde = Varde.builder(pool)
                    .migrateSchema(false)
                    .heartbeatInterval(Duration.ofMillis(200))
                    .nodeLease(Duration.ofSeconds(5))
                    .maxDbInFlight(4)
                    .extension(poolGuard)
                    .topic(BACKGROUND, opts -> opts
                        .concurrency(4)
                        .batchSize(2)
                        .pollInterval(Duration.ofMillis(20)),
                        _ -> {
                            backgroundExecuted.incrementAndGet();
                            backgroundDone.countDown();
                            return Decision.success();
                        })
                    .topic(URGENT, opts -> opts
                        .concurrency(2)
                        .batchSize(2)
                        .pollInterval(Duration.ofMillis(20)),
                        _ -> {
                            urgentDone.countDown();
                            return Decision.success();
                        })
                    .build()) {
                varde.start();

                List<Connection> webConnections = new ArrayList<>(6);
                try {
                    for (int i = 0; i < 6; i++) {
                        webConnections.add(pool.getConnection());
                    }
                    assertThat(poolGuard.refresh()).as("pool guard enters shedding at 75%").isTrue();

                    for (int i = 0; i < 3; i++) {
                        varde.push(BACKGROUND, "bg-" + i, "v");
                    }
                    for (int i = 0; i < 2; i++) {
                        varde.push(URGENT, "urg-" + i, "v");
                    }

                    assertThat(urgentDone.await(10, TimeUnit.SECONDS)).isTrue();
                    awaitCondition("background topic deferred by pool guard",
                        () -> poolGuard.snapshot().deferredClaims() >= 1L);
                    assertThat(backgroundExecuted).as("background tasks shed while pool is saturated").hasValue(0);

                    Map<String, String> diagWhileShedding =
                        varde.health().extensionDiagnostics().get("pool-backpressure");
                    assertThat(diagWhileShedding).isNotNull();
                    assertThat(diagWhileShedding.get("state")).startsWith("SHEDDING");
                } finally {
                    for (Connection conn : webConnections) {
                        conn.close();
                    }
                }

                assertThat(poolGuard.refresh()).as("pool guard clears shedding after connections released").isFalse();
                assertThat(backgroundDone.await(10, TimeUnit.SECONDS)).isTrue();

                try (VardeTester tester = VardeTester.of(varde)) {
                    tester.awaitIdle();
                    tester.assertNoDeadLetters();
                }
                assertThat(poolGuard.snapshot().shedding()).isFalse();
                assertThat(varde.health().extensionDiagnostics().get("pool-backpressure").get("state"))
                    .startsWith("HEALTHY");
            }
            assertThat(poolGuard.inFlight(BACKGROUND)).isZero();
        }
    }

    @Test
    void twoLiveNodesFairShareGlobalMaxConcurrencyAcrossCluster() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            AdaptiveConcurrency node1Limit = AdaptiveConcurrency.builder()
                .topics(WEBHOOKS)
                .minConcurrency(1)
                .maxConcurrency(10)
                .initialConcurrency(10)
                .globalMaxConcurrency(7)
                .nodeRefreshInterval(Duration.ofSeconds(5))
                .build();
            AdaptiveConcurrency node2Limit = AdaptiveConcurrency.builder()
                .topics(WEBHOOKS)
                .minConcurrency(1)
                .maxConcurrency(10)
                .initialConcurrency(10)
                .globalMaxConcurrency(7)
                .nodeRefreshInterval(Duration.ofSeconds(5))
                .build();

            AtomicInteger completed = new AtomicInteger();
            try (Varde node1 = Varde.builder(db.dataSource())
                    .migrateSchema(false)
                    .nodeName("node-1")
                    .heartbeatInterval(Duration.ofMillis(200))
                    .nodeLease(Duration.ofSeconds(5))
                    .extension(node1Limit)
                    .topic(WEBHOOKS, opts -> opts.concurrency(10).pollInterval(Duration.ofMillis(20)), _ -> {
                        completed.incrementAndGet();
                        return Decision.success();
                    })
                    .build();
                 Varde node2 = Varde.builder(db.dataSource())
                    .migrateSchema(false)
                    .nodeName("node-2")
                    .heartbeatInterval(Duration.ofMillis(200))
                    .nodeLease(Duration.ofSeconds(5))
                    .extension(node2Limit)
                    .topic(WEBHOOKS, opts -> opts.concurrency(10).pollInterval(Duration.ofMillis(20)), _ -> {
                        completed.incrementAndGet();
                        return Decision.success();
                    })
                    .build()) {
                node1.start();
                node2.start();

                node1Limit.refreshCluster();
                node2Limit.refreshCluster();

                for (int i = 0; i < 12; i++) {
                    node1.push(WEBHOOKS, "g-" + i, "v");
                }
                try (VardeTester tester = VardeTester.of(node1, node2)) {
                    tester.awaitIdle();
                    tester.assertNoDeadLetters();
                }

                assertThat(completed).hasValue(12);
                ConcurrencySnapshot s1 = node1Limit.snapshot(WEBHOOKS);
                ConcurrencySnapshot s2 = node2Limit.snapshot(WEBHOOKS);
                assertThat(s1).isNotNull();
                assertThat(s2).isNotNull();
                assertThat(s1.liveNodes()).isEqualTo(2);
                assertThat(s2.liveNodes()).isEqualTo(2);
                assertThat(s1.effectiveCeiling() + s2.effectiveCeiling()).isEqualTo(7);
            }
            assertThat(node1Limit.inFlight(WEBHOOKS)).isZero();
            assertThat(node2Limit.inFlight(WEBHOOKS)).isZero();
        }
    }

    @Test
    void adaptiveConcurrencyHonorsRuntimeDatabaseOverridesAndRevertsOnClear() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            AdaptiveConcurrency node1Limit = AdaptiveConcurrency.builder()
                .topics(WEBHOOKS)
                .minConcurrency(1)
                .initialConcurrency(3)
                .maxConcurrency(4)
                .minUtilizationToGrow(0.0)
                .additiveIncrease(2.0)
                .nodeRefreshInterval(Duration.ofSeconds(5))
                .build();
            AdaptiveConcurrency node2Limit = AdaptiveConcurrency.builder()
                .topics(WEBHOOKS)
                .minConcurrency(1)
                .initialConcurrency(3)
                .maxConcurrency(4)
                .minUtilizationToGrow(0.0)
                .additiveIncrease(2.0)
                .nodeRefreshInterval(Duration.ofSeconds(5))
                .build();

            try (Varde node1 = Varde.builder(db.dataSource())
                    .migrateSchema(false)
                    .nodeName("ov-node-1")
                    .heartbeatInterval(Duration.ofMillis(50))
                    .nodeLease(Duration.ofSeconds(10))
                    .extension(node1Limit)
                    .topic(WEBHOOKS, opts -> opts.concurrency(4).batchSize(2).pollInterval(Duration.ofMillis(20)),
                        _ -> Decision.success())
                    .build();
                 Varde node2 = Varde.builder(db.dataSource())
                    .migrateSchema(false)
                    .nodeName("ov-node-2")
                    .heartbeatInterval(Duration.ofMillis(50))
                    .nodeLease(Duration.ofSeconds(10))
                    .extension(node2Limit)
                    .topic(WEBHOOKS, opts -> opts.concurrency(4).batchSize(2).pollInterval(Duration.ofMillis(20)),
                        _ -> Decision.success())
                    .build()) {
                node1.start();
                node2.start();

                assertThat(node1Limit.snapshot(WEBHOOKS).effectiveCeiling()).isEqualTo(4);

                // Raise perNode above startup maxConcurrency=4 and TopicOptions.concurrency=4
                node1.admin().topic(WEBHOOKS).setConcurrency(10);
                awaitCondition("both nodes raise adaptive ceiling to 10", () ->
                    node1Limit.snapshot(WEBHOOKS).effectiveCeiling() == 10
                        && node2Limit.snapshot(WEBHOOKS).effectiveCeiling() == 10);

                // Push healthy work and verify adaptive limit ramps above startup max=4
                for (int i = 0; i < 40; i++) {
                    node1.push(WEBHOOKS, "raise-" + i, "v");
                }
                try (VardeTester tester = VardeTester.of(node1, node2)) {
                    tester.awaitIdle();
                }
                assertThat(Math.max(node1Limit.limit(WEBHOOKS), node2Limit.limit(WEBHOOKS)))
                    .as("ramped above startup maxConcurrency=4 after DB perNode override")
                    .isGreaterThan(4);

                // Set cluster-wide globalMax=6 with perNode=10 across 2 live nodes -> 3 per node
                node1.admin().topic(WEBHOOKS).setConcurrency(s -> s.perNode(10).globalMax(6));
                awaitCondition("both nodes converge to globalMax=6 fair share (3 each)", () ->
                    node1Limit.snapshot(WEBHOOKS).effectiveCeiling() == 3
                        && node2Limit.snapshot(WEBHOOKS).effectiveCeiling() == 3
                        && node1Limit.limit(WEBHOOKS) <= 3
                        && node2Limit.limit(WEBHOOKS) <= 3);

                // Clear override -> both nodes revert to startup maxConcurrency=4
                assertThat(node1.admin().topic(WEBHOOKS).clearConcurrency()).isTrue();
                awaitCondition("both nodes revert to startup maxConcurrency=4", () ->
                    node1Limit.snapshot(WEBHOOKS).effectiveCeiling() == 4
                        && node2Limit.snapshot(WEBHOOKS).effectiveCeiling() == 4
                        && node1Limit.snapshot(WEBHOOKS).liveNodes() == 1
                        && node2Limit.snapshot(WEBHOOKS).liveNodes() == 1);
            }
        }
    }

    private static void awaitCondition(String description, BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime())
                .as("Timed out waiting for: " + description)
                .isLessThan(deadline);
            Thread.onSpinWait();
        }
    }
}
