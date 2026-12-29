package io.github.khopland.varde.concurrency;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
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
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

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
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().minUtilizationToGrow(-0.1));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().minUtilizationToGrow(1.1));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().latencyTolerance(1.0));
        assertThatIllegalArgumentException().isThrownBy(() ->
            AdaptiveConcurrency.builder().latencyTolerance(1.5).latencyHoldThreshold(1.6).build());
        assertThatIllegalArgumentException().isThrownBy(() ->
            AdaptiveConcurrency.builder().latencySmoothing(0.2).longLatencySmoothing(0.2).build());
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().deferDelay(Duration.ZERO));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().backoffCooldown(Duration.ofMillis(-1)));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().globalMaxConcurrency(0));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().batchBackpressureThreshold(0.0));
        assertThatIllegalArgumentException().isThrownBy(() -> AdaptiveConcurrency.builder().batchBackpressureThreshold(1.1));

        // shared() requires both name(...) and maxConcurrency(...)
        assertThatIllegalStateException().isThrownBy(() -> AdaptiveConcurrency.builder().shared().maxConcurrency(8).build());
        assertThatIllegalStateException().isThrownBy(() -> AdaptiveConcurrency.builder().name("s").shared().build());
    }

    @Test
    void rampsUpAdditivelyUnderLoadAndDoesNotGrowBlindlyUnderTrickleLoad() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .initialConcurrency(4)
            .maxConcurrency(6)
            .additiveIncrease(1.0)
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(16).build())
                .start()) {
            // Trickle load: 1 in flight at limit=4 (25% < 50% minUtilizationToGrow) must NOT grow the limit
            for (int i = 0; i < 20; i++) {
                assertThat(h.claim("webhooks", 1, 1).claimed()).isEqualTo(1);
                runHealthy(h, "webhooks", 1, Duration.ofMillis(10));
                h.finishBatch("webhooks", 1);
            }
            assertThat(adaptive.limit(WEBHOOKS)).as("trickle load does not inflate limit blindly").isEqualTo(4);

            // Real load: 4 in flight at limit=4 -> 4 healthy completions raise limit to 5
            assertThat(h.claim("webhooks", 10, 10).claimed()).isEqualTo(4);
            assertThat(h.claim("webhooks", 10, 10).deferred()).isTrue();
            h.clearWoken();
            runHealthy(h, "webhooks", 4, Duration.ofMillis(10));
            h.finishBatch("webhooks", 4);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(5);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();
            assertThat(h.woken()).contains("webhooks");

            // At limit=5, 5 healthy completions under load raise limit to 6 (max)
            assertThat(h.claim("webhooks", 10, 10).claimed()).isEqualTo(5);
            runHealthy(h, "webhooks", 5, Duration.ofMillis(10));
            h.finishBatch("webhooks", 5);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(6);

            // Clamped at maxConcurrency=6
            assertThat(h.claim("webhooks", 10, 10).claimed()).isEqualTo(6);
            runHealthy(h, "webhooks", 10, Duration.ofMillis(10));
            h.finishBatch("webhooks", 6);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(6);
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

            Task<String> task = TestTask.of(WEBHOOKS, "k-1", "p");
            h.run("webhooks", task, _ -> Decision.retryAfter(Duration.ofSeconds(10), new IOException("429")));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(5);

            // Additional failures during cooldown do not collapse limit further
            h.run("webhooks", task, _ -> Decision.retry(new IOException("429 wave 2")));
            h.run("webhooks", task, _ -> Decision.retry(new IOException("429 wave 3")));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(5);
            h.finishBatch("webhooks", 10);

            ConcurrencySnapshot paused = adaptive.snapshot(WEBHOOKS);
            assertThat(paused).isNotNull();
            assertThat(paused.state()).isEqualTo(ConcurrencySnapshot.State.BACKOFF_PAUSE);
            assertThat(paused.stateRemaining()).isEqualTo(Duration.ofSeconds(3));
            assertThat(h.diagnostics().get("adaptive-concurrency").get("webhooks"))
                .contains("limit=5/16", "BACKOFF_PAUSE");

            ExtensionHarness.Claim duringPause = h.claim("webhooks", 10, 10);
            assertThat(duringPause.deferred()).isTrue();
            assertThat(duringPause.deferredFor()).isEqualTo(Duration.ofSeconds(3));

            // Advance past pause & cooldown -> claims resume at reduced limit 5 and ramp to 6
            h.advanceClock(Duration.ofSeconds(3));
            assertThat(h.claim("webhooks", 10, 10).claimed()).isEqualTo(5);
            runHealthy(h, "webhooks", 5, Duration.ofMillis(10));
            h.finishBatch("webhooks", 5);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(6);
        }
    }

    @Test
    void waveFailuresOutlastingCooldownOnlyDropLimitOnce() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .initialConcurrency(16)
            .maxConcurrency(16)
            .backoffRatio(0.7)
            .backoffCooldown(Duration.ofSeconds(1))
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(16).build())
                .start()) {
            assertThat(h.claim("webhooks", 16, 16).claimed()).isEqualTo(16);

            // Simulate 8 slow tasks that ALL started before the first failure, finishing 500ms apart over 4s (> 1s cooldown)
            // We invoke them via a nested barrier/latch on virtual threads? Simpler: run via AimdVegasLimiter's exact contract
            // by using 2 virtual threads? Even cleaner: spawn 8 virtual threads that all enter h.run() at T=0!
            CountDownLatch allEntered = new CountDownLatch(8);
            List<CountDownLatch> release = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                release.add(new CountDownLatch(1));
            }
            try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<?>> futures = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    int idx = i;
                    futures.add(exec.submit(() -> {
                        Task<String> task = TestTask.of(WEBHOOKS, "slow-" + idx, "p");
                        h.run("webhooks", task, _ -> {
                            allEntered.countDown();
                            release.get(idx).await();
                            return Decision.retry(new IOException("downstream 503"));
                        });
                        return null;
                    }));
                }
                allEntered.await();

                // Release failures one by one, advancing clock 1.5s (> 1s cooldown) between each!
                for (int i = 0; i < 8; i++) {
                    h.advanceClock(Duration.ofMillis(1_500));
                    release.get(i).countDown();
                    futures.get(i).get();
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            h.finishBatch("webhooks", 16);

            // Limit dropped ONCE (16 -> 11) even though failures spanned 12 seconds (> 1s cooldown)
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(11);
            assertThat(adaptive.backpressureCount()).isEqualTo(8L);
        }
    }

    @Test
    void optInLatencyControlStaysHealthyUnderVariableAndBimodalLatencyAndTrimsOnRealSurge() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(2)
            .initialConcurrency(4)
            .maxConcurrency(16)
            .backoffRatio(0.6)
            .backoffCooldown(Duration.ofSeconds(1))
            .latencyControl(true)
            .latencyTolerance(2.0)
            .latencyHoldThreshold(1.5)
            .latencySmoothing(0.25)
            .longLatencySmoothing(0.02)
            .minLatencySamples(20)
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(16).build())
                .start()) {
            // Bimodal distribution: 5% fast path (5ms), 95% normal path (100ms) -> must ramp up to 16 and stay healthy
            Random rng = new Random(42L);
            for (int round = 0; round < 30; round++) {
                int claimed = h.claim("webhooks", 16, 16).claimed();
                for (int i = 0; i < claimed; i++) {
                    long ms = rng.nextDouble() < 0.05 ? 5L : 80L + rng.nextInt(41);
                    runHealthy(h, "webhooks", 1, Duration.ofMillis(ms));
                }
                h.finishBatch("webhooks", claimed);
            }
            assertThat(adaptive.limit(WEBHOOKS)).as("bimodal/variable healthy load reaches maxConcurrency").isEqualTo(16);
            assertThat(adaptive.latencyTrimCount()).isZero();

            // Genuine load-induced latency surge: latency jumps 3.5x from ~100ms to 350ms
            int claimedSurge = h.claim("webhooks", 16, 16).claimed();
            for (int i = 0; i < claimedSurge; i++) {
                runHealthy(h, "webhooks", 1, Duration.ofMillis(350));
            }
            h.finishBatch("webhooks", claimedSurge);

            assertThat(adaptive.limit(WEBHOOKS)).as("trims on real latency surge").isLessThan(16);
            assertThat(adaptive.latencyTrimCount()).isGreaterThanOrEqualTo(1L);
            int trimmed = adaptive.limit(WEBHOOKS);

            // Recovery: advance past cooldown and return to 100ms -> recovers cleanly without double-dropping
            h.advanceClock(Duration.ofSeconds(2));
            for (int round = 0; round < 10; round++) {
                int c = h.claim("webhooks", 16, 16).claimed();
                runHealthy(h, "webhooks", c, Duration.ofMillis(100));
                h.finishBatch("webhooks", c);
            }
            assertThat(adaptive.limit(WEBHOOKS)).as("recovers after latency normalizes").isGreaterThan(trimmed);
        }
    }

    @Test
    void defaultPredicateIgnoresOrdinaryBugsAndObserverErrorsNeverAlterHandlerOutcome() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .initialConcurrency(8)
            .maxConcurrency(16)
            .backoffRatio(0.5)
            .backoffCooldown(Duration.ZERO)
            .build();

        TopicOptions options = TopicOptions.builder()
            .concurrency(16)
            .retryPolicy(RetryPolicy.builder().deadLetterAt(IllegalArgumentException.class).build())
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic("webhooks", options).start()) {
            h.claim("webhooks", 1, 0);
            Task<String> task = TestTask.of(WEBHOOKS, "k-1", "p");

            // Ordinary bugs & non-overload decisions do NOT drop concurrency by default
            h.run("webhooks", task, _ -> Decision.deadLetter(new IllegalStateException("bad data")));
            h.run("webhooks", task, _ -> Decision.filtered("irrelevant"));
            h.run("webhooks", task, _ -> Decision.cancelled());
            h.run("webhooks", task, _ -> Decision.later(Duration.ofSeconds(5)));
            h.run("webhooks", task, _ -> Decision.retry(new NullPointerException("bug")));
            h.run("webhooks", task, _ -> {
                throw new IllegalArgumentException("invalid payload");
            });
            h.run("webhooks", task, _ -> {
                throw new NullPointerException("app bug");
            });
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(8);

            // IOException triggers default backpressure
            h.run("webhooks", task, _ -> {
                throw new IOException("connection reset");
            });
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(4);

            // TaskTimeoutException always triggers backpressure in a subsequent wave
            h.advanceClock(Duration.ofMillis(1));
            h.run("webhooks", task, _ -> Decision.retry(
                new TaskTimeoutException("timed out", Duration.ofSeconds(5), true, null)));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(2);
        }

        // A throwing custom predicate must NEVER replace the handler's returned Decision
        AdaptiveConcurrency brokenPred = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .initialConcurrency(4)
            .maxConcurrency(8)
            .backpressureOn(_ -> {
                throw new IllegalStateException("predicate bug");
            })
            .build();
        try (ExtensionHarness h = ExtensionHarness.of(brokenPred).topic("webhooks").start()) {
            Decision expected = Decision.retry(new IOException("downstream"));
            Decision actual = h.run("webhooks", TestTask.of(WEBHOOKS, "k-pred", "p"), _ -> expected);
            assertThat(actual).isSameAs(expected);
        }
    }

    @Test
    void batchTopicUsesBatchUnitsAndBatchFailureThreshold() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .initialConcurrency(4)
            .maxConcurrency(4)
            .backoffRatio(0.5)
            .backoffCooldown(Duration.ZERO)
            .batchBackpressureThreshold(0.5)
            .build();

        TopicOptions batchOpts = TopicOptions.builder().concurrency(4).batchSize(100).build();
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).batchTopic("webhooks", batchOpts).start()) {
            // 4 batches * 100 batchSize = 400 task capacity -> full 100-task batches are allowed!
            assertThat(h.claim("webhooks", 100, 100).claimed()).isEqualTo(100);
            assertThat(h.claim("webhooks", 100, 100).claimed()).isEqualTo(100);
            assertThat(h.claim("webhooks", 100, 100).claimed()).isEqualTo(100);
            assertThat(h.claim("webhooks", 100, 100).claimed()).isEqualTo(100);
            assertThat(h.claim("webhooks", 100, 100).deferred()).isTrue();
            assertThat(adaptive.inFlight(WEBHOOKS)).isEqualTo(400);

            // 1 failure in a batch of 4 (25% < 50% threshold, no retryAfter) does NOT drop concurrency
            List<Task<String>> batch = List.of(
                TestTask.of(WEBHOOKS, "b1", "p"),
                TestTask.of(WEBHOOKS, "b2", "p"),
                TestTask.of(WEBHOOKS, "b3", "p"),
                TestTask.of(WEBHOOKS, "b4", "p")
            );
            h.runBatch("webhooks", batch, _ -> Map.of(
                batch.get(0).id(), Decision.retry(new IOException("single bad host")),
                batch.get(1).id(), Decision.success(),
                batch.get(2).id(), Decision.success(),
                batch.get(3).id(), Decision.success()
            ));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(4);

            // >= 50% failures in a batch drops batch limit 4 -> 2
            h.runBatch("webhooks", batch, _ -> Map.of(
                batch.get(0).id(), Decision.retry(new IOException("503")),
                batch.get(1).id(), Decision.retry(new IOException("503"))
            ));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(2);

            h.finishBatch("webhooks", 400);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();
            // At limit=2 batches, capacity is 200 tasks (2 full batches of 100)
            assertThat(h.claim("webhooks", 100, 100).claimed()).isEqualTo(100);
            assertThat(h.claim("webhooks", 100, 100).claimed()).isEqualTo(100);
            assertThat(h.claim("webhooks", 100, 100).deferred()).isTrue();
            h.finishBatch("webhooks", 200);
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
            downstreamDecision.set(ClaimGate.ClaimPermit.defer(Duration.ofSeconds(1)));
            assertThat(h.claim("webhooks", 6, 6).deferred()).isTrue();
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();

            downstreamFailure.set(new IllegalStateException("gate boom"));
            try {
                h.claim("webhooks", 6, 6);
            } catch (IllegalStateException expected) {
                // expected
            }
            downstreamFailure.set(null);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();

            downstreamDecision.set(ClaimGate.ClaimPermit.allow(4));
            ExtensionHarness.Claim partial = h.claim("webhooks", 6, 2);
            assertThat(partial.allowed()).isEqualTo(4);
            assertThat(partial.claimed()).isEqualTo(2);
            assertThat(adaptive.inFlight(WEBHOOKS)).isEqualTo(2);

            ExtensionHarness.Claim empty = h.claim("webhooks", 6, 0);
            assertThat(empty.claimed()).isZero();
            assertThat(adaptive.inFlight(WEBHOOKS)).isEqualTo(2);

            h.finishBatch("webhooks", 1); // decode failure
            assertThat(adaptive.inFlight(WEBHOOKS)).isEqualTo(1);
            h.run("webhooks", TestTask.of(WEBHOOKS, "k-err", "p"), _ -> {
                throw new IOException("boom");
            });
            h.finishBatch("webhooks", 1);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();
        }
    }

    @Test
    void sharedModeEnforcesSingleBudgetAndWakesOnlyDeferredTopics() {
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
            // Only emails actually deferred -> webhooks is not woken unnecessarily
            assertThat(h.woken()).containsExactly("emails");
            h.finishBatch("emails", 1);
            assertThat(shared.inFlight(WEBHOOKS)).isZero();
        }
    }

    @Test
    void globalMaxConcurrencyPartitionsAcrossNodesIncludingMoreNodesThanCap() {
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
            assertThat(h.claim("webhooks", 12, 4).claimed()).isEqualTo(4);
            assertThat(adaptive.snapshot(WEBHOOKS).effectiveCeiling()).isEqualTo(5);
            runHealthy(h, "webhooks", 4, Duration.ofMillis(10));
            h.finishBatch("webhooks", 4);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(5);
        }

        // Verify exact cap when globalMaxConcurrency < liveNodes (nodes with share 0 defer!)
        AimdVegasLimiter.Config cfg = new AimdVegasLimiter.Config(
            1, 10, 4, 1, 2, 0.7, 1.0, 0.5, Duration.ofSeconds(1), Duration.ofSeconds(5),
            true, Duration.ofMillis(100), false, 2.0, 1.5, 0.25, 0.02, 20, Duration.ofMillis(1));
        AimdVegasLimiter highRankLimiter = new AimdVegasLimiter(cfg, null);
        highRankLimiter.bindTopic("webhooks");
        try (ExtensionHarness h = ExtensionHarness.of(AdaptiveConcurrency.builder().build())
                .topic("webhooks").liveNodes(5).start()) {
            // Simulate node with id=5 (rank 4 among nodes 1..5) under globalMaxConcurrency=2 -> share=0
            List<io.github.khopland.varde.VardeAdmin.NodeInfo> nodes = new ArrayList<>();
            for (long id = 1; id <= 5; id++) {
                nodes.add(io.github.khopland.varde.VardeAdmin.NodeInfo
                    .builder(id, "n-" + id, h.now(), h.now(), h.now().plusSeconds(30))
                    .alive(true).topics(List.of("webhooks")).build());
            }
            io.github.khopland.varde.extension.ExtensionContext node5Ctx = new io.github.khopland.varde.extension.ExtensionContext() {
                @Override public javax.sql.DataSource dataSource() { throw new UnsupportedOperationException(); }
                @Override public long nodeId() { return 5L; }
                @Override public java.time.InstantSource clock() { return h::now; }
                @Override public Duration clockOffset() { return Duration.ZERO; }
                @Override public io.github.khopland.varde.VardeAdmin admin() { throw new UnsupportedOperationException(); }
                @Override public Map<String, TopicOptions> workerTopics() { return Map.of(); }
                @Override public void wakeTopic(String topic) {}
                @Override public void announceReady(String topic) {}
            };
            highRankLimiter.applyClusterNodes(nodes, node5Ctx);
            assertThat(highRankLimiter.snapshot(node5Ctx).effectiveCeiling()).isZero();
            assertThat(highRankLimiter.currentLimit()).isZero();
            assertThat(highRankLimiter.beforeClaim("webhooks", 5, h.now(), null))
                .isInstanceOf(ClaimGate.ClaimPermit.Defer.class);
        }
    }

    @Test
    void integratedPoolProtectionShedsAcrossTopicsAndWakesAllOnRecoveryWithoutReadSideEffects() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS, EMAILS)
            .minConcurrency(1)
            .initialConcurrency(6)
            .maxConcurrency(12)
            .protectPool(p -> p.maxUtilization(0.75).resumeUtilization(0.60).deferDelay(Duration.ofMillis(250)))
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(12).build())
                .topic("emails", TopicOptions.builder().concurrency(12).build())
                .poolUsage(PoolUsage.of(20, 20, 6, 0, Duration.ZERO))
                .start()) {
            assertThat(h.claim("webhooks", 10, 6).claimed()).isEqualTo(6);
            h.finishBatch("webhooks", 6);

            // Pool spikes to 80% -> both topics defer
            h.poolUsage(PoolUsage.of(20, 20, 16, 0, Duration.ZERO));
            assertThat(h.claim("webhooks", 10, 10).deferred()).isTrue();
            assertThat(h.claim("emails", 10, 10).deferred()).isTrue();
            assertThat(adaptive.snapshot(WEBHOOKS).state()).isEqualTo(ConcurrencySnapshot.State.POOL_SHED);

            // Pool drops to 50%: calling pure getters/diagnostics must NOT mutate state or wake workers
            h.clearWoken();
            h.poolUsage(PoolUsage.of(20, 20, 10, 0, Duration.ZERO));
            assertThat(adaptive.snapshot(WEBHOOKS).state()).isEqualTo(ConcurrencySnapshot.State.POOL_SHED);
            assertThat(adaptive.diagnostics().get("pool")).contains("SHEDDING");
            assertThat(h.woken()).isEmpty();

            // Recovery via beforeClaim on webhooks wakes BOTH webhooks and emails!
            assertThat(h.claim("webhooks", 10, 6).claimed()).isEqualTo(6);
            assertThat(h.woken()).containsExactlyInAnyOrder("webhooks", "emails");
            h.finishBatch("webhooks", 6);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();
        }
    }

    @Test
    void resetsCleanlyAcrossRestartCyclesAndRejectsConcurrentDoubleStart() {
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
            // Attempting to attach the same instance to a second running engine fails fast
            assertThatIllegalStateException().isThrownBy(() ->
                ExtensionHarness.of(adaptive).topic("webhooks").start());

            assertThat(h1.claim("webhooks", 4, 4).claimed()).isEqualTo(4);
            h1.run("webhooks", TestTask.of(WEBHOOKS, "k1", "p"), _ -> Decision.retry(new IOException("429")));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(2);
        }

        // Second lifecycle after close() starts fresh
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
