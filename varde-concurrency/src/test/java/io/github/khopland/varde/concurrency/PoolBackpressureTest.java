package io.github.khopland.varde.concurrency;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.PoolUsage;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.junit.ExtensionHarness;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

class PoolBackpressureTest {

    private static final TopicRef<String> REPORTS = TopicRef.of("reports", String.class);
    private static final TopicRef<String> URGENT = TopicRef.of("urgent", String.class);

    @Test
    void validatesHeadroomAndBuilderArguments() {
        assertThatIllegalArgumentException().isThrownBy(() -> PoolHeadroom.builder().maxUtilization(0.0).build());
        assertThatIllegalArgumentException().isThrownBy(() -> PoolHeadroom.builder().maxUtilization(1.1).build());
        assertThatIllegalArgumentException().isThrownBy(() -> PoolHeadroom.builder().maxUtilization(Double.NaN).build());
        assertThatIllegalArgumentException().isThrownBy(() ->
            PoolHeadroom.builder().maxUtilization(0.75).resumeUtilization(0.75).build());
        assertThatIllegalArgumentException().isThrownBy(() -> PoolHeadroom.builder().maxWait(Duration.ZERO).build());
        assertThatIllegalArgumentException().isThrownBy(() -> PoolHeadroom.builder().maxWait(Duration.ofMillis(49)).build());
        assertThatIllegalArgumentException().isThrownBy(() -> PoolHeadroom.builder().floorConcurrency(-1).build());
        assertThatIllegalArgumentException().isThrownBy(() -> PoolHeadroom.builder().deferDelay(Duration.ZERO).build());
        assertThatIllegalArgumentException().isThrownBy(() -> PoolHeadroom.builder().maxShedDuration(Duration.ofMillis(-1)).build());
        assertThatIllegalArgumentException().isThrownBy(() -> PoolBackpressure.builder().name(" "));
        assertThatIllegalArgumentException().isThrownBy(() -> PoolBackpressure.builder().probeInterval(Duration.ZERO));
    }

    @Test
    void shedsAboveThresholdHoldsHysteresisAndWakesImmediatelyOnRecovery() {
        PoolBackpressure guard = PoolBackpressure.builder()
            .excludeTopics(URGENT)
            .maxUtilization(0.75)
            .resumeUtilization(0.65)
            .deferDelay(Duration.ofMillis(300))
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(guard)
                .topic("reports")
                .topic("urgent")
                .poolUsage(PoolUsage.of(20, 20, 14, 0, Duration.ZERO)) // 70% < 75%
                .start()) {
            assertThat(h.claim("reports", 8, 8).claimed()).isEqualTo(8);
            assertThat(h.claim("urgent", 8, 8).claimed()).isEqualTo(8);
            h.finishBatch("reports", 8);
            h.finishBatch("urgent", 8);
            assertThat(guard.snapshot().shedding()).isFalse();
            assertThat(guard.shedTransitions()).isZero();

            // Pool hits 75% (15/20) -> reports defers, urgent is excluded and still claims
            h.poolUsage(PoolUsage.of(20, 20, 15, 0, Duration.ZERO));
            ExtensionHarness.Claim deferred = h.claim("reports", 8, 8);
            assertThat(deferred.deferred()).isTrue();
            assertThat(deferred.deferredFor()).isEqualTo(Duration.ofMillis(300));
            assertThat(h.claim("urgent", 8, 8).claimed()).isEqualTo(8);
            h.finishBatch("urgent", 8);
            assertThat(guard.snapshot().shedding()).isTrue();
            assertThat(guard.shedTransitions()).isEqualTo(1L);
            assertThat(guard.snapshot().deferredClaims()).isEqualTo(1L);

            // Hysteresis: pool drops to 70% (14/20) -> still > 65% resume threshold, stays shedding
            h.poolUsage(PoolUsage.of(20, 20, 14, 0, Duration.ZERO));
            assertThat(h.claim("reports", 8, 8).deferred()).isTrue();
            assertThat(guard.snapshot().shedding()).isTrue();

            // Pool drops to 65%: pure diagnostics() must not mutate state or wake
            h.clearWoken();
            h.poolUsage(PoolUsage.of(20, 20, 13, 0, Duration.ZERO));
            assertThat(guard.diagnostics().get("state")).startsWith("SHEDDING");
            assertThat(h.woken()).isEmpty();

            // refresh() clears shedding and immediately wakes deferred topic
            assertThat(guard.refresh()).isFalse();
            assertThat(h.woken()).containsExactly("reports");
            assertThat(h.claim("reports", 8, 8).claimed()).isEqualTo(8);
            h.finishBatch("reports", 8);
            assertThat(guard.inFlight(REPORTS)).isZero();
        }
    }

    @Test
    void ignoresColdPoolWaitingThreadsAndTriggersOnlyOnFullPoolOrWaitSpikes() {
        PoolBackpressure guard = PoolBackpressure.builder()
            .topics(REPORTS)
            .maxUtilization(0.80)
            .resumeUtilization(0.60)
            .maxWait(Duration.ofMillis(100))
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(guard)
                .topic("reports")
                // Cold pool: only 2 of 20 connections open, 1 caller waiting for HikariCP to open a new connection
                .poolUsage(PoolUsage.of(20, 2, 1, 1, Duration.ZERO))
                .start()) {
            assertThat(h.claim("reports", 5, 5).claimed()).isEqualTo(5);
            h.finishBatch("reports", 5);
            assertThat(guard.snapshot().shedding()).isFalse();

            // Full pool (open=20 == max=20) with 1 thread awaiting -> sheds immediately
            h.poolUsage(PoolUsage.of(20, 20, 10, 1, Duration.ZERO));
            assertThat(h.claim("reports", 5, 5).deferred()).isTrue();
            assertThat(guard.snapshot().shedding()).isTrue();
            assertThat(guard.diagnostics().get("state")).contains("SHEDDING").contains("awaiting");

            // Threads waiting clears, but recent wait spike >= 100ms keeps shedding active
            h.poolUsage(PoolUsage.of(20, 20, 10, 0, Duration.ofMillis(150)));
            assertThat(h.claim("reports", 5, 5).deferred()).isTrue();
            assertThat(guard.diagnostics().get("state")).contains("wait 150ms");

            // Wait spike clears -> recovers immediately
            h.clearWoken();
            h.poolUsage(PoolUsage.of(20, 20, 10, 0, Duration.ZERO));
            assertThat(guard.refresh()).isFalse();
            assertThat(h.woken()).containsExactly("reports");
            assertThat(h.claim("reports", 5, 5).claimed()).isEqualTo(5);
            h.finishBatch("reports", 5);
        }
    }

    @Test
    void maxShedDurationSafetyValvePreventsIndefiniteStarvationWhenNoThreadsAwait() {
        PoolBackpressure guard = PoolBackpressure.builder()
            .topics(REPORTS)
            .maxUtilization(0.75)
            .resumeUtilization(0.60)
            .floorConcurrency(0)
            .maxShedDuration(Duration.ofSeconds(10))
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(guard)
                .topic("reports")
                .poolUsage(PoolUsage.of(20, 20, 16, 0, Duration.ZERO)) // 80%, 0 threads awaiting
                .start()) {
            // Initially defers completely
            assertThat(h.claim("reports", 5, 5).deferred()).isTrue();

            // After maxShedDuration (10s) with 0 threads awaiting -> trickle allows 1 task at a time
            h.advanceClock(Duration.ofSeconds(10));
            ExtensionHarness.Claim trickle = h.claim("reports", 5, 5);
            assertThat(trickle.allowed()).isEqualTo(1);
            assertThat(trickle.claimed()).isEqualTo(1);
            assertThat(h.claim("reports", 5, 5).deferred()).isTrue();
            h.finishBatch("reports", 1);

            // If a thread IS actively awaiting on a full pool, trickle pauses immediately
            h.poolUsage(PoolUsage.of(20, 20, 16, 2, Duration.ZERO));
            assertThat(h.claim("reports", 5, 5).deferred()).isTrue();
        }
    }

    @Test
    void throttlesToPerTopicFloorWithoutLeakingInFlightPermitsAndRejectsDoubleStart() {
        PoolBackpressure guard = PoolBackpressure.builder()
            .maxUtilization(0.75)
            .resumeUtilization(0.60)
            .floorFor((topic, _) -> topic.equals("urgent") ? 2 : 0)
            .build();

        AtomicBoolean deferNext = new AtomicBoolean();
        TopicExtension downstreamDefer = new TopicExtension() {
            @Override
            public String name() {
                return "downstream";
            }

            @Override
            public ClaimGate claimGate(String topic, TopicOptions options) {
                return max -> deferNext.get()
                    ? ClaimGate.ClaimPermit.defer(Duration.ofSeconds(1))
                    : ClaimGate.ClaimPermit.allow(max);
            }
        };

        try (ExtensionHarness h = ExtensionHarness.of(guard, downstreamDefer)
                .topic("reports", TopicOptions.builder().concurrency(10).build())
                .topic("urgent", TopicOptions.builder().concurrency(10).build())
                .poolUsage(PoolUsage.of(20, 20, 16, 0, Duration.ZERO)) // 80% -> shedding
                .start()) {
            assertThatIllegalStateException().isThrownBy(() ->
                ExtensionHarness.of(guard).topic("reports").start());

            deferNext.set(true);
            assertThat(h.claim("urgent", 5, 5).deferred()).isTrue();
            assertThat(guard.inFlight(URGENT)).isZero();
            deferNext.set(false);

            assertThat(h.claim("reports", 5, 5).deferred()).isTrue();

            ExtensionHarness.Claim c1 = h.claim("urgent", 5, 1);
            assertThat(c1.allowed()).isEqualTo(2);
            assertThat(c1.claimed()).isEqualTo(1);
            assertThat(guard.inFlight(URGENT)).isEqualTo(1);
            assertThat(guard.snapshot().throttledClaims()).isEqualTo(2L);

            ExtensionHarness.Claim c2 = h.claim("urgent", 5, 5);
            assertThat(c2.allowed()).isEqualTo(1);
            assertThat(c2.claimed()).isEqualTo(1);
            assertThat(guard.inFlight(URGENT)).isEqualTo(2);

            assertThat(h.claim("urgent", 5, 5).deferred()).isTrue();

            h.clearWoken();
            h.finishBatch("urgent", 1);
            assertThat(guard.inFlight(URGENT)).isEqualTo(1);
            assertThat(h.woken()).containsExactly("urgent");

            h.finishBatch("urgent", 1);
            assertThat(guard.inFlight(URGENT)).isZero();
        }
    }

    @Test
    void batchTopicFloorCountsBatchesNotTasksEvenOnPartialBatches() {
        PoolBackpressure guard = PoolBackpressure.builder()
            .topics(REPORTS)
            .maxUtilization(0.75)
            .resumeUtilization(0.60)
            .floorConcurrency(2)
            .build();

        TopicOptions batchOpts = TopicOptions.builder().concurrency(8).batchSize(50).build();
        try (ExtensionHarness h = ExtensionHarness.of(guard)
                .batchTopic("reports", batchOpts)
                .poolUsage(PoolUsage.of(20, 20, 16, 0, Duration.ZERO)) // 80% -> shedding to floor=2 batches
                .start()) {
            // Partial batch of 3 tasks still consumes 1 full batch permit (allowing up to 50)
            ExtensionHarness.Claim b1 = h.claim("reports", 50, 3);
            assertThat(b1.allowed()).isEqualTo(50);
            assertThat(b1.claimed()).isEqualTo(3);
            assertThat(guard.inFlight(REPORTS)).isEqualTo(1);

            ExtensionHarness.Claim b2 = h.claim("reports", 50, 1);
            assertThat(b2.allowed()).isEqualTo(50);
            assertThat(b2.claimed()).isEqualTo(1);
            assertThat(guard.inFlight(REPORTS)).isEqualTo(2);

            // Third partial batch MUST defer even though only 4 tasks are running
            assertThat(h.claim("reports", 50, 1).deferred()).isTrue();

            h.finishBatch("reports", 3);
            assertThat(guard.inFlight(REPORTS)).isEqualTo(1);
            // Empty claim refunds its 1 batch permit immediately
            assertThat(h.claim("reports", 50, 0).claimed()).isZero();
            assertThat(guard.inFlight(REPORTS)).isEqualTo(1);

            h.finishBatch("reports", 1);
            assertThat(guard.inFlight(REPORTS)).isZero();
        }
    }

    @Test
    void allowsClaimsGracefullyWhenPoolMetricsAreUnavailable() {
        PoolBackpressure guard = PoolBackpressure.builder().topics(REPORTS).build();

        try (ExtensionHarness h = ExtensionHarness.of(guard).topic("reports").start()) {
            assertThat(h.claim("reports", 5, 5).claimed()).isEqualTo(5);
            h.finishBatch("reports", 5);
            assertThat(guard.snapshot().shedding()).isFalse();
            assertThat(guard.diagnostics()).containsEntry("pool", "unavailable");
        }
    }

    /** Topics that were held back would otherwise wait for a claim that nobody makes. */
    @Test
    void theProbeGoesOnAfterAnyFailure() throws Exception {
        PoolBackpressure guard = PoolBackpressure.builder().maxUtilization(0.75).resumeUtilization(0.65)
            .probeInterval(Duration.ofMillis(5)).build();
        try (ExtensionHarness h = ExtensionHarness.of(guard).topic("reports").poolUsage(PoolUsage.of(20, 20, 20, 0, Duration.ZERO)).start()) {
            assertThat(h.claim("reports", 8, 8).deferred()).isTrue();
            CountDownLatch failed = new CountDownLatch(1);
            CountDownLatch recovered = new CountDownLatch(1);
            h.poolUsage(() -> {
                if (failed.getCount() > 0) {
                    failed.countDown();
                    throw new NoClassDefFoundError("simulated");
                }
                recovered.countDown();
                return Optional.of(PoolUsage.of(20, 20, 0, 0, Duration.ZERO));
            });
            assertThat(failed.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(recovered.await(10, TimeUnit.SECONDS)).as("it looks again").isTrue();
        }
    }
}
