package io.github.khopland.varde.concurrency;

import java.io.IOException;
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
                                Duration.ofSeconds(2), new IOException("HTTP 429 Too Many Requests"));
                        }
                        succeeded.incrementAndGet();
                        return Decision.success();
                    }));

        @Test
        void rampsUpUnderHealthyLoadDropsOn429BackpressureAndDrainsCleanly() {
            Varde varde = ext.varde();
            VardeTester tester = ext.tester();

            // 1. Healthy load: push 18 tasks -> adaptive limit ramps up above initial 3
            for (int i = 0; i < 18; i++) {
                varde.push(WEBHOOKS, "ok-" + i, "payload-" + i);
            }
            tester.drain(WEBHOOKS);

            assertThat(succeeded).hasValue(18);
            int peakLimit = adaptive.limit(WEBHOOKS);
            assertThat(peakLimit).as("ramped up from initial=3").isGreaterThanOrEqualTo(6);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();

            VardeHealth healthySnapshot = varde.health();
            assertThat(healthySnapshot.status()).isEqualTo(VardeHealth.Status.UP);
            Map<String, String> diagBefore = healthySnapshot.extensionDiagnostics().get("adaptive-concurrency");
            assertThat(diagBefore).isNotNull();
            assertThat(diagBefore.get("webhooks")).contains("limit=" + peakLimit + "/10", "inFlight=0", "state=NORMAL");

            // 2. Downstream begins returning HTTP 429 with Retry-After -> limit drops multiplicatively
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

            // 3. Recovery: drain advances simulated clock past backoff pause & retry delays
            tester.drain(WEBHOOKS);

            assertThat(succeeded).hasValue(24);
            tester.assertNoDeadLetters();
            assertThat(adaptive.inFlight(WEBHOOKS)).as("zero leaked permits").isZero();
            assertThat(varde.health().status()).isEqualTo(VardeHealth.Status.UP);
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

                // Hold 6 of 8 HikariCP connections (75% utilization) simulating live web traffic,
                // leaving 2 connections free so urgent tasks, pushes, and health probes never block.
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

                    // Urgent topic is excluded from shedding and finishes promptly
                    assertThat(urgentDone.await(10, TimeUnit.SECONDS)).isTrue();
                    // Background worker attempted to claim and was deferred by PoolBackpressure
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

                // Web traffic subsided: utilization drops to 0% <= 50% -> refresh wakes background workers immediately
                assertThat(poolGuard.refresh()).as("pool guard clears shedding after connections released").isFalse();
                assertThat(backgroundDone.await(10, TimeUnit.SECONDS)).isTrue();

                try (VardeTester tester = VardeTester.of(varde)) {
                    tester.awaitIdle();
                    tester.assertNoDeadLetters();
                }
                assertThat(poolGuard.inFlight(BACKGROUND)).isZero();
                assertThat(poolGuard.snapshot().shedding()).isFalse();
                assertThat(varde.health().extensionDiagnostics().get("pool-backpressure").get("state"))
                    .startsWith("HEALTHY");
            }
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
                .nodeRefreshInterval(Duration.ofMillis(50))
                .build();
            AdaptiveConcurrency node2Limit = AdaptiveConcurrency.builder()
                .topics(WEBHOOKS)
                .minConcurrency(1)
                .maxConcurrency(10)
                .initialConcurrency(10)
                .globalMaxConcurrency(7)
                .nodeRefreshInterval(Duration.ofMillis(50))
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
                // Deterministic fair-share partition of 7 across 2 nodes: 4 + 3 = 7
                assertThat(s1.effectiveCeiling() + s2.effectiveCeiling()).isEqualTo(7);
                assertThat(s1.inFlight()).isZero();
                assertThat(s2.inFlight()).isZero();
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
