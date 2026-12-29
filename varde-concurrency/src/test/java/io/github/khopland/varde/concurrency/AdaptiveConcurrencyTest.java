package io.github.khopland.varde.concurrency;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskTimeoutException;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.PoolUsage;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.junit.ExtensionHarness;
import io.github.khopland.varde.junit.TestTask;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class AdaptiveConcurrencyTest {

    private static final TopicRef<String> WEBHOOKS = TopicRef.of("webhooks", String.class);
    private static final TopicRef<String> EMAILS = TopicRef.of("emails", String.class);

    @Test
    void builderRejectsInvalidParameters() {
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().name("  "));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().minConcurrency(0));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().maxConcurrency(0));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().initialConcurrency(0));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().minConcurrency(5).maxConcurrency(4).build());
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().minConcurrency(3).initialConcurrency(2).build());
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().maxConcurrency(4).initialConcurrency(5).build());
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().backoffRatio(0.0));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().backoffRatio(1.0));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().backoffRatio(Double.NaN));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().additiveIncrease(0.0));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().latencyTolerance(1.0));
        assertThatIllegalArgumentException().isThrownBy(() ->
            AdaptiveConcurrency.builder().latencyTolerance(1.5).latencyHoldThreshold(1.6).build());
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().deferDelay(Duration.ZERO));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().backoffCooldown(Duration.ofMillis(-1)));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().globalMaxConcurrency(0));
    }

    @Test
    void rampsUpAdditivelyUnderHealthyCompletionsUpToMaxConcurrency() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .initialConcurrency(2)
            .maxConcurrency(5)
            .additiveIncrease(1.0)
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(16).build())
                .start()) {
            // Initial limit is 2
            ExtensionHarness.Claim c1 = h.claim("webhooks", 10, 10);
            assertThat(c1.allowed()).isEqualTo(2);
            assertThat(c1.claimed()).isEqualTo(2);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(2);
            assertThat(adaptive.inFlight(WEBHOOKS)).isEqualTo(2);

            // While 2 are in flight, further claims defer
            ExtensionHarness.Claim blocked = h.claim("webhooks", 10, 10);
            assertThat(blocked.deferred()).isTrue();

            // Complete 2 healthy tasks -> +1.0 (2 * 1/2) -> limit rises to 3, and wakes deferred slot
            h.clearWoken();
            runHealthy(h, "webhooks", 2, Duration.ofMillis(10));
            h.finishBatch("webhooks", 2);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(3);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();
            assertThat(h.woken()).contains("webhooks");

            // At limit 3, 3 healthy completions raise limit to 4
            assertThat(h.claim("webhooks", 10, 10).claimed()).isEqualTo(3);
            runHealthy(h, "webhooks", 3, Duration.ofMillis(10));
            h.finishBatch("webhooks", 3);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(4);

            // At limit 4, 4 healthy completions raise limit to 5 (max)
            assertThat(h.claim("webhooks", 10, 10).claimed()).isEqualTo(4);
            runHealthy(h, "webhooks", 4, Duration.ofMillis(10));
            h.finishBatch("webhooks", 4);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(5);

            // Further healthy completions stay clamped at maxConcurrency=5
            assertThat(h.claim("webhooks", 10, 10).claimed()).isEqualTo(5);
            runHealthy(h, "webhooks", 10, Duration.ofMillis(10));
            h.finishBatch("webhooks", 5);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(5);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();
        }
    }

    @Test
    void dropsMultiplicativelyOnRetryAndRetryAfterAndRecoversAfterCooldown() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .initialConcurrency(10)
            .maxConcurrency(16)
            .backoffRatio(0.5)
            .backoffCooldown(Duration.ofSeconds(2))
            .maxBackoffPause(Duration.ofSeconds(3))
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(16).build())
                .start()) {
            assertThat(h.claim("webhooks", 10, 10).claimed()).isEqualTo(10);

            // Simulate a wave of 429 retries with Retry-After=10s (capped at maxBackoffPause=3s)
            Task<String> task = TestTask.of(WEBHOOKS, "k-1", "p");
            h.run("webhooks", task, _ -> Decision.retryAfter(Duration.ofSeconds(10), new IOException("429")));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(5);

            // Additional failures in the same in-flight wave during cooldown must NOT collapse limit further
            h.run("webhooks", task, _ -> Decision.retry(new IOException("429 wave 2")));
            h.run("webhooks", task, _ -> Decision.retry(new IOException("429 wave 3")));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(5);
            h.finishBatch("webhooks", 10);

            // Diagnostics report BACKOFF_PAUSE and claims are deferred for the capped pause (3s)
            ConcurrencySnapshot paused = adaptive.snapshot(WEBHOOKS);
            assertThat(paused).isNotNull();
            assertThat(paused.state()).isEqualTo(ConcurrencySnapshot.State.BACKOFF_PAUSE);
            assertThat(paused.stateRemaining()).isEqualTo(Duration.ofSeconds(3));
            assertThat(h.diagnostics().get("adaptive-concurrency").get("webhooks"))
                .contains("limit=5/16", "BACKOFF_PAUSE");

            ExtensionHarness.Claim duringPause = h.claim("webhooks", 10, 10);
            assertThat(duringPause.deferred()).isTrue();
            assertThat(duringPause.deferredFor()).isEqualTo(Duration.ofSeconds(3));

            // Advance past pause (and cooldown) -> claims resume at reduced limit 5
            h.advanceClock(Duration.ofSeconds(3));
            assertThat(h.claim("webhooks", 10, 10).claimed()).isEqualTo(5);
            runHealthy(h, "webhooks", 5, Duration.ofMillis(10));
            h.finishBatch("webhooks", 5);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(6);
        }
    }

    @Test
    void trimsOnLatencySpikeHoldsInMiddleZoneAndRecoversWhenLatencyNormalizes() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(2)
            .initialConcurrency(10)
            .maxConcurrency(16)
            .backoffRatio(0.6)
            .backoffCooldown(Duration.ofSeconds(1))
            .latencyTolerance(2.0)
            .latencyHoldThreshold(1.4)
            .latencySmoothing(0.5)
            .baselineDecay(0.0)
            .minLatencySamples(3)
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(16).build())
                .start()) {
            h.claim("webhooks", 1, 0); // initialize limiter

            // Establish 10ms baseline over 3 healthy samples
            runHealthy(h, "webhooks", 3, Duration.ofMillis(10));
            int limitAfterBaseline = adaptive.limit(WEBHOOKS);
            assertThat(limitAfterBaseline).isEqualTo(10);

            // Moderate latency (16ms -> smoothed = 13ms, then 14.5ms -> ratio 1.45 in hold zone [1.4, 2.0])
            runHealthy(h, "webhooks", 2, Duration.ofMillis(16));
            assertThat(adaptive.limit(WEBHOOKS)).as("holds steady in middle zone").isEqualTo(10);
            assertThat(adaptive.snapshot(WEBHOOKS).latencyTrimEvents()).isZero();

            // Severe latency spike (60ms -> smoothed jumps past 2.0x baseline) triggers Vegas/Gradient trim
            runHealthy(h, "webhooks", 2, Duration.ofMillis(60));
            assertThat(adaptive.limit(WEBHOOKS)).isLessThan(10);
            assertThat(adaptive.snapshot(WEBHOOKS).latencyTrimEvents()).isEqualTo(1L);
            assertThat(adaptive.snapshot(WEBHOOKS).state()).isEqualTo(ConcurrencySnapshot.State.COOLDOWN);
            int trimmedLimit = adaptive.limit(WEBHOOKS);

            // Advance past cooldown and feed fast 10ms completions until smoothed RTT drops below hold threshold
            h.advanceClock(Duration.ofSeconds(2));
            runHealthy(h, "webhooks", 20, Duration.ofMillis(10));
            assertThat(adaptive.limit(WEBHOOKS)).as("recovers after latency normalizes").isGreaterThan(trimmedLimit);
        }
    }

    @Test
    void respectsCustomBackpressurePredicateAndIgnoresNonOverloadOutcomes() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .initialConcurrency(8)
            .maxConcurrency(16)
            .backoffRatio(0.5)
            .backoffCooldown(Duration.ZERO)
            .backpressureOn(t -> t instanceof IOException)
            .build();

        TopicOptions options = TopicOptions.builder()
            .concurrency(16)
            .retryPolicy(RetryPolicy.builder().deadLetterAt(IllegalArgumentException.class).build())
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic("webhooks", options).start()) {
            h.claim("webhooks", 1, 0);
            Task<String> task = TestTask.of(WEBHOOKS, "k-1", "p");

            // Non-overload decisions do not lower concurrency
            h.run("webhooks", task, _ -> Decision.deadLetter(new IllegalStateException("bad data")));
            h.run("webhooks", task, _ -> Decision.filtered("irrelevant"));
            h.run("webhooks", task, _ -> Decision.cancelled());
            h.run("webhooks", task, _ -> Decision.later(Duration.ofSeconds(5)));
            // Dead-lettered thrown exception does not lower concurrency
            h.run("webhooks", task, _ -> {
                throw new IllegalArgumentException("invalid payload");
            });
            // Non-matching retry cause does not lower concurrency
            h.run("webhooks", task, _ -> Decision.retry(new IllegalStateException("not IO")));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(8);

            // Matching IOException drops concurrency
            h.run("webhooks", task, _ -> {
                throw new IOException("connection reset");
            });
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(4);

            // TaskTimeoutException always triggers backpressure regardless of custom predicate
            h.run("webhooks", task, _ -> Decision.retry(
                new TaskTimeoutException("timed out", Duration.ofSeconds(5), true, null)));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(2);
        }
    }

    @Test
    void neverLeaksPermitsAcrossPartialClaimsDownstreamDefersExceptionsDecodeFailuresAndBatches() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .initialConcurrency(6)
            .maxConcurrency(10)
            .build();

        AtomicReference<ClaimGate.ClaimPermit> downstreamDecision = new AtomicReference<>(ClaimGate.ClaimPermit.allow(10));
        AtomicReference<RuntimeException> downstreamFailure = new AtomicReference<>();

        TopicExtension downstreamGate = new TopicExtension() {
            @Override
            public String name() {
                return "downstream";
            }

            @Override
            public ClaimGate claimGate(String topic, TopicOptions options) {
                return _ -> {
                    RuntimeException boom = downstreamFailure.get();
                    if (boom != null) {
                        throw boom;
                    }
                    return downstreamDecision.get();
                };
            }
        };

        try (ExtensionHarness h = ExtensionHarness.of(adaptive, downstreamGate)
                .topic("webhooks", TopicOptions.builder().concurrency(10).build())
                .start()) {
            // 1. Downstream gate defers -> all reserved permits returned immediately
            downstreamDecision.set(ClaimGate.ClaimPermit.defer(Duration.ofSeconds(1)));
            assertThat(h.claim("webhooks", 6, 6).deferred()).isTrue();
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();

            // 2. Downstream gate throws -> all reserved permits unwound
            downstreamFailure.set(new IllegalStateException("gate boom"));
            try {
                h.claim("webhooks", 6, 6);
            } catch (IllegalStateException expected) {
                // expected
            }
            downstreamFailure.set(null);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();

            // 3. Downstream gate narrows limit + Postgres returns even fewer ready tasks (partial claim)
            downstreamDecision.set(ClaimGate.ClaimPermit.allow(4));
            ExtensionHarness.Claim partial = h.claim("webhooks", 6, 2);
            assertThat(partial.allowed()).isEqualTo(4);
            assertThat(partial.claimed()).isEqualTo(2);
            assertThat(adaptive.inFlight(WEBHOOKS)).isEqualTo(2);

            // 4. Zero ready tasks -> all unused permits returned
            ExtensionHarness.Claim empty = h.claim("webhooks", 6, 0);
            assertThat(empty.claimed()).isZero();
            assertThat(adaptive.inFlight(WEBHOOKS)).isEqualTo(2);

            // 5. Simulate decode failure (finishBatch without invoking TaskInterceptor) + normal handler exception
            h.finishBatch("webhooks", 1); // decode failure
            assertThat(adaptive.inFlight(WEBHOOKS)).isEqualTo(1);
            h.run("webhooks", TestTask.of(WEBHOOKS, "k-err", "p"), _ -> {
                throw new RuntimeException("boom");
            });
            h.finishBatch("webhooks", 1);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();

            // 6. BatchInterceptor path also accounts cleanly and adjusts limit
            downstreamDecision.set(ClaimGate.ClaimPermit.allow(10));
            ExtensionHarness.Claim batchClaim = h.claim("webhooks", 10, 3);
            assertThat(batchClaim.claimed()).isEqualTo(3);
            assertThat(adaptive.inFlight(WEBHOOKS)).isEqualTo(3);
            List<Task<String>> batch = List.of(
                TestTask.of(WEBHOOKS, "b1", "p"),
                TestTask.of(WEBHOOKS, "b2", "p"),
                TestTask.of(WEBHOOKS, "b3", "p")
            );
            h.runBatch("webhooks", batch, _ -> Map.of(
                batch.get(0).id(), Decision.success(),
                batch.get(1).id(), Decision.retryAfter(Duration.ofSeconds(1), new IOException("429"))
            ));
            h.finishBatch("webhooks", 3);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();
            assertThat(adaptive.snapshot(WEBHOOKS).state()).isEqualTo(ConcurrencySnapshot.State.BACKOFF_PAUSE);
        }
    }

    @Test
    void sharedModeEnforcesSingleConcurrencyBudgetAcrossMultipleTopics() {
        AdaptiveConcurrency shared = AdaptiveConcurrency.builder()
            .name("partner-api")
            .topics(WEBHOOKS, EMAILS)
            .shared()
            .minConcurrency(1)
            .initialConcurrency(4)
            .maxConcurrency(8)
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(shared)
                .topic("webhooks", TopicOptions.builder().concurrency(8).build())
                .topic("emails", TopicOptions.builder().concurrency(8).build())
                .start()) {
            assertThat(h.claim("webhooks", 10, 3).claimed()).isEqualTo(3);
            assertThat(h.claim("emails", 10, 10).claimed()).isEqualTo(1);
            assertThat(h.claim("emails", 10, 10).deferred()).isTrue();
            assertThat(shared.inFlight(WEBHOOKS)).isEqualTo(4);
            assertThat(shared.inFlight(EMAILS)).isEqualTo(4);

            h.clearWoken();
            h.finishBatch("webhooks", 3);
            assertThat(shared.inFlight(EMAILS)).isEqualTo(1);
            assertThat(h.woken()).containsExactlyInAnyOrder("webhooks", "emails");
            h.finishBatch("emails", 1);
            assertThat(shared.inFlight(WEBHOOKS)).isZero();
        }
    }

    @Test
    void globalMaxConcurrencyPartitionsEvenlyAcrossLiveNodes() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .maxConcurrency(12)
            .initialConcurrency(10)
            .globalMaxConcurrency(10)
            .nodeRefreshInterval(Duration.ofSeconds(5))
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(12).build())
                .liveNodes(1)
                .start()) {
            // 1 node -> full share 10
            assertThat(h.claim("webhooks", 12, 12).claimed()).isEqualTo(10);
            h.finishBatch("webhooks", 10);
            assertThat(adaptive.snapshot(WEBHOOKS).effectiveCeiling()).isEqualTo(10);
            assertThat(adaptive.snapshot(WEBHOOKS).liveNodes()).isEqualTo(1);

            // Scale to 3 nodes -> node 1 (rank 0) gets ceil(10/3) = 4
            h.liveNodes(3);
            h.advanceClock(Duration.ofSeconds(5));
            assertThat(h.claim("webhooks", 12, 12).claimed()).isEqualTo(4);
            h.finishBatch("webhooks", 4);
            assertThat(adaptive.snapshot(WEBHOOKS).effectiveCeiling()).isEqualTo(4);
            assertThat(adaptive.snapshot(WEBHOOKS).liveNodes()).isEqualTo(3);

            // Scale back to 2 nodes -> share rises to 5
            h.liveNodes(2);
            h.advanceClock(Duration.ofSeconds(5));
            assertThat(h.claim("webhooks", 12, 0).allowed()).isEqualTo(4); // limit was clamped to 4, ceiling is now 5
            assertThat(adaptive.snapshot(WEBHOOKS).effectiveCeiling()).isEqualTo(5);
            runHealthy(h, "webhooks", 4, Duration.ofMillis(10));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(5);
        }
    }

    @Test
    void integratedPoolProtectionShedsAndWakesOnRecovery() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .initialConcurrency(6)
            .maxConcurrency(12)
            .protectPool(p -> p.maxUtilization(0.75).resumeUtilization(0.60).deferDelay(Duration.ofMillis(250)))
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(12).build())
                .poolUsage(PoolUsage.of(20, 20, 6, 0, Duration.ZERO))
                .start()) {
            // Healthy pool (30%) -> claims normally
            assertThat(h.claim("webhooks", 10, 6).claimed()).isEqualTo(6);
            h.finishBatch("webhooks", 6);

            // Pool spikes to 80% -> sheds immediately
            h.poolUsage(PoolUsage.of(20, 20, 16, 0, Duration.ZERO));
            ExtensionHarness.Claim shed = h.claim("webhooks", 10, 10);
            assertThat(shed.deferred()).isTrue();
            assertThat(shed.deferredFor()).isEqualTo(Duration.ofMillis(250));
            assertThat(adaptive.snapshot(WEBHOOKS).state()).isEqualTo(ConcurrencySnapshot.State.POOL_SHED);
            assertThat(h.diagnostics().get("adaptive-concurrency").get("pool")).contains("SHEDDING");

            // Pool drops to 50% (<= resume 60%) -> refreshPool wakes topic immediately
            h.clearWoken();
            h.poolUsage(PoolUsage.of(20, 20, 10, 0, Duration.ZERO));
            assertThat(adaptive.refreshPool()).isFalse();
            assertThat(h.woken()).containsExactly("webhooks");
            assertThat(h.claim("webhooks", 10, 6).claimed()).isEqualTo(6);
            h.finishBatch("webhooks", 6);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();
        }
    }

    @Test
    void resetsCleanlyAcrossRestartCycles() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .initialConcurrency(4)
            .maxConcurrency(8)
            .backoffRatio(0.5)
            .build();

        try (ExtensionHarness h1 = ExtensionHarness.of(adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(8).build())
                .start()) {
            assertThat(h1.claim("webhooks", 4, 4).claimed()).isEqualTo(4);
            h1.run("webhooks", TestTask.of(WEBHOOKS, "k1", "p"), _ -> Decision.retry(new IOException("429")));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(2);
        }

        // Second lifecycle starts fresh with initialConcurrency=4 and inFlight=0
        try (ExtensionHarness h2 = ExtensionHarness.of(adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(8).build())
                .start()) {
            assertThat(h2.claim("webhooks", 8, 8).claimed()).isEqualTo(4);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(4);
            assertThat(adaptive.inFlight(WEBHOOKS)).isEqualTo(4);
            h2.finishBatch("webhooks", 4);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();
        }
    }

    @Test
    void concurrentClaimsAndCompletionsNeverLeakPermitsOrBreakBounds() throws Exception {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(2)
            .initialConcurrency(6)
            .maxConcurrency(12)
            .backoffRatio(0.7)
            .backoffCooldown(Duration.ZERO)
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(12).build())
                .start();
             ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            int workers = 16;
            int iterations = 100;
            CountDownLatch ready = new CountDownLatch(workers);
            CountDownLatch go = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>(workers);
            for (int w = 0; w < workers; w++) {
                int workerId = w;
                futures.add(exec.submit(() -> {
                    ready.countDown();
                    go.await();
                    for (int i = 0; i < iterations; i++) {
                        ExtensionHarness.Claim claim = h.claim("webhooks", 4, (i % 3) + 1);
                        if (claim.claimed() > 0) {
                            try {
                                Task<String> task = TestTask.of(WEBHOOKS, "w" + workerId + "-" + i, "p");
                                if ((workerId + i) % 17 == 0) {
                                    h.run("webhooks", task, _ -> Decision.retry(new IOException("transient")));
                                } else {
                                    h.run("webhooks", task, _ -> Decision.success());
                                }
                            } finally {
                                h.finishBatch("webhooks", claim.claimed());
                            }
                        }
                        int currentLimit = adaptive.limit(WEBHOOKS);
                        assertThat(currentLimit).isBetween(2, 12);
                    }
                    return null;
                }));
            }
            ready.await();
            go.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();
            assertThat(adaptive.totalInFlight()).isZero();
            assertThat(adaptive.limit(WEBHOOKS)).isBetween(2, 12);
        }
    }

    private static void runHealthy(ExtensionHarness h, String topic, int count, Duration simulatedLatency) {
        TopicRef<String> ref = TopicRef.of(topic, String.class);
        for (int i = 0; i < count; i++) {
            Task<String> task = TestTask.of(ref, "k-" + i, "payload");
            Decision result = h.run(topic, task, _ -> {
                h.advanceClock(simulatedLatency);
                return Decision.success();
            });
            assertThat(result).isEqualTo(Decision.success());
        }
    }
}
