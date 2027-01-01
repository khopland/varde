package io.github.khopland.varde.concurrency;

import java.io.FileNotFoundException;
import java.io.InterruptedIOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedByInterruptException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.ConcurrencyOverride;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.NodeInfo;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskTimeoutException;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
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
                runHealthy(h, "webhooks", 1);
                h.finishBatch("webhooks", 1);
            }
            assertThat(adaptive.limit(WEBHOOKS)).as("trickle load does not inflate limit blindly").isEqualTo(4);

            // Real load: 4 in flight at limit=4 -> 4 healthy completions raise limit to 5
            assertThat(h.claim("webhooks", 10, 10).claimed()).isEqualTo(4);
            assertThat(h.claim("webhooks", 10, 10).deferred()).isTrue();
            h.clearWoken();
            runHealthy(h, "webhooks", 4);
            h.finishBatch("webhooks", 4);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(5);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();
            assertThat(h.woken()).contains("webhooks");

            // At limit=5, 5 healthy completions under load raise limit to 6 (max)
            assertThat(h.claim("webhooks", 10, 10).claimed()).isEqualTo(5);
            runHealthy(h, "webhooks", 5);
            h.finishBatch("webhooks", 5);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(6);

            // Clamped at maxConcurrency=6
            assertThat(h.claim("webhooks", 10, 10).claimed()).isEqualTo(6);
            runHealthy(h, "webhooks", 10);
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
            h.run("webhooks", task, _ -> Decision.retryAfter(Duration.ofSeconds(10), new ConnectException("429")));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(5);

            // Additional failures during cooldown do not collapse limit further
            h.run("webhooks", task, _ -> Decision.retry(new ConnectException("429 wave 2")));
            h.run("webhooks", task, _ -> Decision.retry(new ConnectException("429 wave 3")));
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
            runHealthy(h, "webhooks", 5);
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
                            return Decision.retry(new SocketTimeoutException("downstream 503"));
                        });
                        return null;
                    }));
                }
                allEntered.await();

                // Release failures one by one, advancing clock 1.5s (> 1s cooldown) between each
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
    void defaultPredicateCancelsTimeoutsAndObserverErrorsAreClassifiedAccurately() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .initialConcurrency(16)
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

            // Ordinary bugs, local I/O errors (FileNotFoundException), & non-overload decisions do NOT drop concurrency
            h.run("webhooks", task, _ -> Decision.deadLetter(new IllegalStateException("bad data")));
            h.run("webhooks", task, _ -> Decision.filtered("irrelevant"));
            h.run("webhooks", task, _ -> Decision.cancelled());
            h.run("webhooks", task, _ -> Decision.later(Duration.ofSeconds(5)));
            h.run("webhooks", task, _ -> Decision.retry(new NullPointerException("bug")));
            h.run("webhooks", task, _ -> Decision.retry(new FileNotFoundException("missing config")));
            h.run("webhooks", task, _ -> {
                throw new IllegalArgumentException("invalid payload");
            });
            h.run("webhooks", task, _ -> {
                throw new NullPointerException("app bug");
            });
            h.run("webhooks", task, _ -> {
                throw new FileNotFoundException("missing local file");
            });
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(16);

            // Admin cancel surfacing as InterruptedIOException, wrapped ClosedByInterruptException, or
            // Decision.retry(InterruptedException) must NEVER drop concurrency
            TestTask<String> cancelledTask = TestTask.of(WEBHOOKS, "k-cancel", "p");
            cancelledTask.requestCancel();
            h.run("webhooks", cancelledTask, _ -> {
                throw new InterruptedIOException("cancelled socket");
            });
            h.run("webhooks", cancelledTask, _ -> {
                throw new RuntimeException("wrapped cancel", new ClosedByInterruptException());
            });
            h.run("webhooks", cancelledTask, _ -> Decision.retry(new InterruptedException("cancelled")));
            assertThat(adaptive.limit(WEBHOOKS)).as("wrapped admin cancels do not drop limit").isEqualTo(16);

            // ConnectException triggers default backpressure (16 -> 8)
            h.run("webhooks", task, _ -> {
                throw new ConnectException("connection refused");
            });
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(8);

            // Handler that restores interrupt flag on timeout and throws plain RuntimeException drops limit (8 -> 4)
            h.advanceClock(Duration.ofMillis(1));
            try {
                h.run("webhooks", task, _ -> {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("wrapped execution timeout");
                });
            } finally {
                var _ = Thread.interrupted();
            }
            assertThat(adaptive.limit(WEBHOOKS)).as("restored interrupt flag triggers backpressure").isEqualTo(4);

            // TaskTimeoutException triggers backpressure (4 -> 2)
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
                throw new NoClassDefFoundError("predicate bug");
            })
            .build();
        try (ExtensionHarness h = ExtensionHarness.of(brokenPred).topic("webhooks").start()) {
            Decision expected = Decision.retry(new ConnectException("downstream"));
            Decision actual = h.run("webhooks", TestTask.of(WEBHOOKS, "k-pred", "p"), _ -> expected);
            assertThat(actual).isSameAs(expected);
        }
    }

    @Test
    void batchTopicCountsOnePermitPerNonEmptyBatchEvenOnPartialBatchesAndIgnoresNullBatchResult() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(1)
            .initialConcurrency(2)
            .maxConcurrency(4)
            .backoffRatio(0.5)
            .backoffCooldown(Duration.ZERO)
            .batchBackpressureThreshold(0.5)
            .build();

        TopicOptions batchOpts = TopicOptions.builder().concurrency(16).batchSize(50).build();
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).batchTopic("webhooks", batchOpts).start()) {
            // Partial batch of 1 task still takes 1 full batch permit (allowing full batchSize=50)
            ExtensionHarness.Claim c1 = h.claim("webhooks", 50, 1);
            assertThat(c1.allowed()).isEqualTo(50);
            assertThat(c1.claimed()).isEqualTo(1);
            assertThat(adaptive.inFlight(WEBHOOKS)).isEqualTo(1);

            ExtensionHarness.Claim c2 = h.claim("webhooks", 50, 3);
            assertThat(c2.allowed()).isEqualTo(50);
            assertThat(c2.claimed()).isEqualTo(3);
            assertThat(adaptive.inFlight(WEBHOOKS)).isEqualTo(2);

            // 3rd partial batch MUST defer even though only 4 tasks are running across the 2 batches
            assertThat(h.claim("webhooks", 50, 50).deferred()).isTrue();

            // Null batch result must NOT be counted as healthy
            List<Task<String>> batch = List.of(
                TestTask.of(WEBHOOKS, "b1", "p"),
                TestTask.of(WEBHOOKS, "b2", "p"),
                TestTask.of(WEBHOOKS, "b3", "p"),
                TestTask.of(WEBHOOKS, "b4", "p")
            );
            h.runBatch("webhooks", batch, _ -> null);
            assertThat(adaptive.snapshot(WEBHOOKS).healthyCompletions()).isZero();

            // 1 failure in a batch of 4 (25% < 50% threshold, no retryAfter) does NOT drop concurrency
            h.runBatch("webhooks", batch, _ -> Map.of(
                batch.get(0).id(), Decision.retry(new ConnectException("single bad host")),
                batch.get(1).id(), Decision.success(),
                batch.get(2).id(), Decision.success(),
                batch.get(3).id(), Decision.success()
            ));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(2);

            // >= 50% failures in a batch drops batch limit 2 -> 1
            h.runBatch("webhooks", batch, _ -> Map.of(
                batch.get(0).id(), Decision.retry(new ConnectException("503")),
                batch.get(1).id(), Decision.retry(new ConnectException("503"))
            ));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(1);

            // Finish both partial batches -> inFlight returns cleanly to 0
            h.finishBatch("webhooks", 1);
            assertThat(adaptive.inFlight(WEBHOOKS)).isEqualTo(1);
            h.finishBatch("webhooks", 3);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();

            // Empty claim refunds its 1 batch permit immediately
            assertThat(h.claim("webhooks", 50, 0).claimed()).isZero();
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();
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
                throw new ConnectException("boom");
            });
            h.finishBatch("webhooks", 1);
            assertThat(adaptive.inFlight(WEBHOOKS)).isZero();
        }
    }

    @Test
    void sharedModeEnforcesSingleBudgetYieldsFairlyToWaitersAndSupportsBatchTopics() {
        AdaptiveConcurrency shared = AdaptiveConcurrency.builder()
            .name("partner-api")
            .topics(WEBHOOKS, EMAILS)
            .shared()
            .minConcurrency(1)
            .initialConcurrency(2)
            .maxConcurrency(8)
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(shared)
                .batchTopic("webhooks", TopicOptions.builder().concurrency(8).batchSize(50).build())
                .topic("emails", TopicOptions.builder().concurrency(8).build())
                .start()) {
            // Batch topic in shared mode gets full 50-task batch for 1 permit!
            ExtensionHarness.Claim batchClaim = h.claim("webhooks", 50, 50);
            assertThat(batchClaim.allowed()).isEqualTo(50);
            assertThat(batchClaim.claimed()).isEqualTo(50);
            assertThat(shared.inFlight(WEBHOOKS)).isEqualTo(1);

            // Single-task topic takes the remaining 1 permit
            assertThat(h.claim("emails", 10, 10).claimed()).isEqualTo(1);
            assertThat(h.claim("emails", 10, 10).deferred()).isTrue();
            assertThat(shared.inFlight(EMAILS)).isEqualTo(2);

            // When webhooks finishes its batch, only emails (which deferred) is woken, and webhooks yields briefly
            // so emails gets its turn instead of being starved
            h.clearWoken();
            h.finishBatch("webhooks", 50);
            assertThat(shared.inFlight(EMAILS)).isEqualTo(1);
            assertThat(h.woken()).containsExactly("emails");

            // Webhooks immediately trying again yields the 1 free permit to preferred waiter emails
            assertThat(h.claim("webhooks", 50, 50).deferred()).isTrue();
            // Emails claims its reserved permit immediately
            assertThat(h.claim("emails", 10, 1).claimed()).isEqualTo(1);

            // Clean up
            h.finishBatch("emails", 2);
            assertThat(shared.inFlight(WEBHOOKS)).isZero();

            // After yield expires (via virtual clock), webhooks claims freely even if emails never showed up
            assertThat(h.claim("webhooks", 50, 50).claimed()).isEqualTo(50);
            assertThat(h.claim("webhooks", 50, 50).claimed()).isEqualTo(50);
            assertThat(h.claim("emails", 10, 1).deferred()).isTrue();
            h.finishBatch("webhooks", 50); // wakes emails, sets preferred={emails}
            h.advanceClock(Duration.ofMillis(20)); // yield window (10ms) expires
            assertThat(h.claim("webhooks", 50, 50).claimed()).isEqualTo(50);
            h.finishBatch("webhooks", 50);
            h.finishBatch("webhooks", 50);
            assertThat(shared.totalInFlight()).isZero();
        }
    }

    @Test
    void sharedModeEmptyPeerClaimClearsWaitingAndWakesBusyPeerWithoutIdleSpin() {
        AdaptiveConcurrency shared = AdaptiveConcurrency.builder()
            .name("shared-empty-peer")
            .topics(WEBHOOKS, EMAILS)
            .shared()
            .minConcurrency(1)
            .initialConcurrency(1)
            .maxConcurrency(1)
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(shared)
                .topic("webhooks", TopicOptions.builder().concurrency(4).build())
                .topic("emails", TopicOptions.builder().concurrency(4).build())
                .start()) {
            // Busy topic webhooks claims work (recorded in foundWork)
            assertThat(h.claim("webhooks", 1, 1).claimed()).isEqualTo(1);
            // Quiet peer emails defers while webhooks holds the only permit
            assertThat(h.claim("emails", 1, 0).deferred()).isTrue();

            // Webhooks finishes -> wakes emails and yields briefly
            h.clearWoken();
            h.finishBatch("webhooks", 1);
            assertThat(h.woken()).containsExactly("emails");

            // Webhooks immediately loops and yields (deferred, added to waitingTopics)
            assertThat(h.claim("webhooks", 1, 1).deferred()).isTrue();

            // Quiet peer emails has an empty queue: slot 0 claims 0 -> refunds permit, removes emails from
            // waiting/preferred/foundWork, and wakes busy webhooks immediately!
            h.clearWoken();
            assertThat(h.claim("emails", 1, 0).claimed()).isZero();
            assertThat(h.woken()).containsExactly("webhooks");

            // Subsequent completions on webhooks do NOT wake idle emails again
            h.clearWoken();
            assertThat(h.claim("webhooks", 1, 1).claimed()).isEqualTo(1);
            h.finishBatch("webhooks", 1);
            assertThat(h.woken()).isEmpty();
            assertThat(shared.totalInFlight()).isZero();
        }
    }

    @Test
    void globalMaxConcurrencyHandlesMinAboveGlobalFailedFirstRefreshAndProducerOnlyNodes() {
        // Medium 4: minConcurrency(4) with globalMaxConcurrency(3) must NOT fail at startup
        AdaptiveConcurrency minAboveGlobal = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(4)
            .initialConcurrency(4)
            .maxConcurrency(8)
            .globalMaxConcurrency(3)
            .build();
        try (ExtensionHarness h = ExtensionHarness.of(minAboveGlobal)
                .topic("webhooks", TopicOptions.builder().concurrency(8).build())
                .liveNodes(1)
                .start()) {
            assertThat(h.claim("webhooks", 8, 8).claimed()).isEqualTo(3);
            assertThat(minAboveGlobal.limit(WEBHOOKS)).isEqualTo(3);
            h.finishBatch("webhooks", 3);
        }

        // Scale across 1 -> 3 -> 2 nodes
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

            h.liveNodes(3);
            h.advanceClock(Duration.ofSeconds(5));
            assertThat(h.claim("webhooks", 12, 12).claimed()).isEqualTo(4);
            h.finishBatch("webhooks", 4);
            assertThat(adaptive.snapshot(WEBHOOKS).effectiveCeiling()).isEqualTo(4);
            assertThat(adaptive.snapshot(WEBHOOKS).liveNodes()).isEqualTo(3);

            h.liveNodes(2);
            h.advanceClock(Duration.ofSeconds(5));
            assertThat(h.claim("webhooks", 12, 4).claimed()).isEqualTo(4);
            assertThat(adaptive.snapshot(WEBHOOKS).effectiveCeiling()).isEqualTo(5);
            runHealthy(h, "webhooks", 4);
            h.finishBatch("webhooks", 4);
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(5);
        }

        // Low 3: If first cluster refresh fails, limiter starts conservatively at minConcurrency (1), NOT globalMax (10)
        AimdLimiter.Config conservativeCfg = new AimdLimiter.Config(
            false, 1, 12, 8, 10, 0.7, 1.0, 0.5, Duration.ofSeconds(1), Duration.ofSeconds(5),
            true, Duration.ofMillis(100));
        AimdLimiter unsynced = new AimdLimiter(conservativeCfg, null);
        assertThat(unsynced.currentLimit()).as("conservative limit before first cluster sync").isEqualTo(1);

        // Excess nodes past globalMaxConcurrency receive ceiling 0 and defer
        AimdLimiter.Config cap2Cfg = new AimdLimiter.Config(
            false, 1, 10, 4, 2, 0.7, 1.0, 0.5, Duration.ofSeconds(1), Duration.ofSeconds(5),
            true, Duration.ofMillis(100));
        AimdLimiter highRankLimiter = new AimdLimiter(cap2Cfg, null);
        highRankLimiter.bindTopic("webhooks", false);
        try (ExtensionHarness h = ExtensionHarness.of(AdaptiveConcurrency.builder().build())
                .topic("webhooks").liveNodes(5).start()) {
            List<NodeInfo> nodes = new ArrayList<>();
            for (long id = 1; id <= 5; id++) {
                nodes.add(NodeInfo
                    .builder(id, "n-" + id, h.now(), h.now(), h.now().plusSeconds(30))
                    .alive(true).topics(List.of("webhooks")).build());
            }
            ExtensionContext node5Ctx = new ExtensionContext() {
                @Override public javax.sql.DataSource dataSource() { throw new UnsupportedOperationException(); }
                @Override public long nodeId() { return 5L; }
                @Override public java.time.InstantSource clock() { return h::now; }
                @Override public Duration clockOffset() { return Duration.ZERO; }
                @Override public VardeAdmin admin() { throw new UnsupportedOperationException(); }
                @Override public Map<String, TopicOptions> workerTopics() { return Map.of(); }
                @Override public void wakeTopic(String topic) {}
                @Override public void announceReady(String topic) {}
            };
            highRankLimiter.applyClusterNodes(nodes, node5Ctx);
            assertThat(highRankLimiter.snapshot(node5Ctx).effectiveCeiling()).isZero();
            assertThat(highRankLimiter.currentLimit()).isZero();
            assertThat(highRankLimiter.beforeClaim("webhooks", 5, false, h.now(), null))
                .isInstanceOf(ClaimGate.ClaimPermit.Defer.class);
        }

        // Low 2: Producer-only node (no matching worker topics) never calls admin().cluster().nodes()
        AtomicInteger adminCalls = new AtomicInteger();
        AdaptiveConcurrency producerOnly = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .globalMaxConcurrency(10)
            .nodeRefreshInterval(Duration.ofMillis(50))
            .build();
        ExtensionContext producerCtx = new ExtensionContext() {
            @Override public javax.sql.DataSource dataSource() { throw new UnsupportedOperationException(); }
            @Override public long nodeId() { return 1L; }
            @Override public java.time.InstantSource clock() { return java.time.InstantSource.system(); }
            @Override public Duration clockOffset() { return Duration.ZERO; }
            @Override public VardeAdmin admin() {
                adminCalls.incrementAndGet();
                throw new AssertionError("producer-only node must not query cluster nodes");
            }
            @Override public Map<String, TopicOptions> workerTopics() { return Map.of(); }
            @Override public void wakeTopic(String topic) {}
            @Override public void announceReady(String topic) {}
        };
        producerOnly.onStart(producerCtx);
        producerOnly.onClose();
        assertThat(adminCalls).hasValue(0);
    }

    @Test
    void theClusterIsAskedAgainAfterAnyFailure() throws Exception {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder().topics(WEBHOOKS).globalMaxConcurrency(10)
            .nodeRefreshInterval(Duration.ofMillis(5)).build();
        CountDownLatch asked = new CountDownLatch(3);
        adaptive.onStart(new ExtensionContext() {
            @Override public javax.sql.DataSource dataSource() { throw new UnsupportedOperationException(); }
            @Override public long nodeId() { return 1L; }
            @Override public java.time.InstantSource clock() { return java.time.InstantSource.system(); }
            @Override public Duration clockOffset() { return Duration.ZERO; }
            @Override public VardeAdmin admin() {
                asked.countDown();
                if (asked.getCount() == 2) { // while the node starts
                    throw new IllegalStateException("simulated");
                }
                throw new NoClassDefFoundError("simulated");
            }
            @Override public Map<String, TopicOptions> workerTopics() { return Map.of("webhooks", TopicOptions.defaults()); }
            @Override public void wakeTopic(String topic) {}
            @Override public void announceReady(String topic) {}
        });
        try {
            assertThat(asked.await(10, TimeUnit.SECONDS)).isTrue();
        } finally {
            adaptive.onClose();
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

            // Recovery via beforeClaim on webhooks wakes BOTH webhooks and emails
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
            assertThatIllegalStateException().isThrownBy(() ->
                ExtensionHarness.of(adaptive).topic("webhooks").start());

            assertThat(h1.claim("webhooks", 4, 4).claimed()).isEqualTo(4);
            h1.run("webhooks", TestTask.of(WEBHOOKS, "k1", "p"), _ -> Decision.retry(new ConnectException("429")));
            assertThat(adaptive.limit(WEBHOOKS)).isEqualTo(2);
        }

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
                                    h.run("webhooks", task, _ -> Decision.retry(new ConnectException("transient")));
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

    @Test
    void runtimeDatabaseOverridesDynamicallyUpdatePerNodeAndGlobalCeilingsAndRevertOnClear() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .topics(WEBHOOKS)
            .minConcurrency(2)
            .initialConcurrency(4)
            .maxConcurrency(6)
            .minUtilizationToGrow(0.0)
            .additiveIncrease(2.0)
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(6).build())
                .liveNodes(3)
                .start()) {
            // Bind the topic gate via an initial empty claim
            assertThat(h.claim("webhooks", 1, 0).claimed()).isZero();
            assertThat(adaptive.snapshot("webhooks").maxConcurrency()).isEqualTo(6);
            assertThat(adaptive.snapshot("webhooks").effectiveCeiling()).isEqualTo(6);

            // Runtime perNode override raises ceiling above startup maxConcurrency (6 -> 12)
            h.concurrencyOverride("webhooks", ConcurrencyOverride.builder("webhooks", h.now())
                .perNode(12).build());
            assertThat(adaptive.snapshot("webhooks").maxConcurrency()).isEqualTo(12);
            assertThat(adaptive.snapshot("webhooks").effectiveCeiling()).isEqualTo(12);

            // Ramps above the original startup maxConcurrency=6
            for (int i = 0; i < 40; i++) {
                runHealthy(h, "webhooks", 1);
            }
            assertThat(adaptive.limit("webhooks")).isGreaterThan(6).isLessThanOrEqualTo(12);

            // Lowering perNode even below minConcurrency clamps immediately
            h.concurrencyOverride("webhooks", ConcurrencyOverride.builder("webhooks", h.now())
                .perNode(1).build());
            assertThat(adaptive.snapshot("webhooks").maxConcurrency()).isEqualTo(1);
            assertThat(adaptive.snapshot("webhooks").effectiveCeiling()).isEqualTo(1);
            assertThat(adaptive.limit("webhooks")).isEqualTo(1);

            // Runtime globalMax override activates cluster fair-share even without startup globalMaxConcurrency
            // 3 live nodes, node id=1 (rank 0): 10 / 3 + 1 = 4, capped by startup maxConcurrency=6 -> 4
            assertThat(adaptive.isClusterRefreshRunning()).isFalse();
            h.concurrencyOverride("webhooks", ConcurrencyOverride.builder("webhooks", h.now())
                .globalMax(10).build());
            assertThat(adaptive.isClusterRefreshRunning()).isTrue();
            ConcurrencySnapshot withGlobal = adaptive.snapshot("webhooks");
            assertThat(withGlobal).isNotNull();
            assertThat(withGlobal.maxConcurrency()).isEqualTo(6);
            assertThat(withGlobal.liveNodes()).isEqualTo(3);
            assertThat(withGlobal.effectiveCeiling()).isEqualTo(4);
            assertThat(adaptive.diagnostics().get("webhooks")).contains("global=10, nodes=3");

            // Combined perNode + globalMax takes min(perNode, fairShare)
            h.concurrencyOverride("webhooks", ConcurrencyOverride.builder("webhooks", h.now())
                .perNode(2).globalMax(10).build());
            assertThat(adaptive.snapshot("webhooks").effectiveCeiling()).isEqualTo(2);

            // Clearing override reverts back to startup maxConcurrency=6 and stops the cluster-refresh executor
            h.concurrencyOverride("webhooks", null);
            assertThat(adaptive.isClusterRefreshRunning()).isFalse();
            ConcurrencySnapshot cleared = adaptive.snapshot("webhooks");
            assertThat(cleared).isNotNull();
            assertThat(cleared.maxConcurrency()).isEqualTo(6);
            assertThat(cleared.effectiveCeiling()).isEqualTo(6);
            assertThat(cleared.liveNodes()).isEqualTo(1);
            assertThat(adaptive.diagnostics().get("webhooks")).doesNotContain("global=");
        }
    }

    @Test
    void defaultBackpressureClassifierRecognizesTransientPostgresSqlStates() {
        for (String state : List.of("08001", "08006", "40001", "40P01", "53200", "53300", "53400", "55P03", "57014", "57P01", "57P02", "57P03")) {
            assertThat(AdaptiveConcurrency.isDefaultBackpressureCause(
                new RuntimeException(new java.sql.SQLException("pg overload", state))))
                .as("SQLState %s", state).isTrue();
        }
        for (String nonTransient : List.of("23505", "22P02", "42601", "42P01")) {
            assertThat(AdaptiveConcurrency.isDefaultBackpressureCause(
                new java.sql.SQLException("permanent sql error", nonTransient)))
                .as("SQLState %s", nonTransient).isFalse();
        }
    }

    private static void runHealthy(ExtensionHarness h, String topic, int count) {
        TopicRef<String> ref = TopicRef.of(topic, String.class);
        for (int i = 0; i < count; i++) {
            Task<String> task = TestTask.of(ref, "k-" + i, "payload");
            Decision result = h.run(topic, task, _ -> Decision.success());
            assertThat(result).isEqualTo(Decision.success());
        }
    }
}
