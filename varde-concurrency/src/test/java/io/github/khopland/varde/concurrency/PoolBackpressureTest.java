package io.github.khopland.varde.concurrency;

import java.time.Duration;

import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.PoolUsage;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.junit.ExtensionHarness;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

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
        assertThatIllegalArgumentException().isThrownBy(() -> PoolHeadroom.builder().floorConcurrency(-1).build());
        assertThatIllegalArgumentException().isThrownBy(() -> PoolHeadroom.builder().deferDelay(Duration.ZERO).build());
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
            // Below 75% -> both topics claim normally
            assertThat(h.claim("reports", 8, 8).claimed()).isEqualTo(8);
            assertThat(h.claim("urgent", 8, 8).claimed()).isEqualTo(8);
            h.finishBatch("reports", 8);
            h.finishBatch("urgent", 8);
            assertThat(guard.snapshot().shedding()).isFalse();

            // Pool hits 75% (15/20) -> reports defers, urgent is excluded and still claims
            h.poolUsage(PoolUsage.of(20, 20, 15, 0, Duration.ZERO));
            ExtensionHarness.Claim deferred = h.claim("reports", 8, 8);
            assertThat(deferred.deferred()).isTrue();
            assertThat(deferred.deferredFor()).isEqualTo(Duration.ofMillis(300));
            assertThat(h.claim("urgent", 8, 8).claimed()).isEqualTo(8);
            h.finishBatch("urgent", 8);
            assertThat(guard.snapshot().shedding()).isTrue();
            assertThat(guard.snapshot().deferredClaims()).isEqualTo(1L);

            // Hysteresis: pool drops to 70% (14/20) -> still > 65% resume threshold, stays shedding
            h.poolUsage(PoolUsage.of(20, 20, 14, 0, Duration.ZERO));
            assertThat(h.claim("reports", 8, 8).deferred()).isTrue();
            assertThat(guard.snapshot().shedding()).isTrue();

            // Pool drops to 65% (13/20) -> refresh() clears shedding and immediately wakes deferred topic
            h.clearWoken();
            h.poolUsage(PoolUsage.of(20, 20, 13, 0, Duration.ZERO));
            assertThat(guard.refresh()).isFalse();
            assertThat(h.woken()).containsExactly("reports");
            assertThat(h.claim("reports", 8, 8).claimed()).isEqualTo(8);
            h.finishBatch("reports", 8);
            assertThat(guard.inFlight(REPORTS)).isZero();
        }
    }

    @Test
    void triggersOnConnectionWaitSpikesEvenWhenUtilizationIsLow() {
        PoolBackpressure guard = PoolBackpressure.builder()
            .topics(REPORTS)
            .maxUtilization(0.80)
            .resumeUtilization(0.60)
            .maxWait(Duration.ofMillis(100))
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(guard)
                .topic("reports")
                .poolUsage(PoolUsage.of(20, 20, 10, 1, Duration.ZERO)) // 50% active, but 1 thread awaiting!
                .start()) {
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
    void throttlesToPerTopicFloorWithoutLeakingInFlightPermits() {
        PoolBackpressure guard = PoolBackpressure.builder()
            .maxUtilization(0.75)
            .resumeUtilization(0.60)
            .floorFor((topic, _) -> topic.equals("urgent") ? 2 : 0)
            .build();

        var deferNext = new java.util.concurrent.atomic.AtomicBoolean();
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
            // Downstream deferral unwinds permits cleanly
            deferNext.set(true);
            assertThat(h.claim("urgent", 5, 5).deferred()).isTrue();
            assertThat(guard.inFlight(URGENT)).isZero();
            deferNext.set(false);

            // Bulk topic has floor 0 -> defers
            assertThat(h.claim("reports", 5, 5).deferred()).isTrue();

            // Urgent topic has floor 2 -> partial claim of 1 leaves 1 slot remaining
            ExtensionHarness.Claim c1 = h.claim("urgent", 5, 1);
            assertThat(c1.allowed()).isEqualTo(2);
            assertThat(c1.claimed()).isEqualTo(1);
            assertThat(guard.inFlight(URGENT)).isEqualTo(1);
            assertThat(guard.snapshot().throttledClaims()).isEqualTo(2L);

            // Second claim can only take 1 more
            ExtensionHarness.Claim c2 = h.claim("urgent", 5, 5);
            assertThat(c2.allowed()).isEqualTo(1);
            assertThat(c2.claimed()).isEqualTo(1);
            assertThat(guard.inFlight(URGENT)).isEqualTo(2);

            // At floor 2 -> further claims defer until a batch finishes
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
    void allowsClaimsGracefullyWhenPoolMetricsAreUnavailable() {
        PoolBackpressure guard = PoolBackpressure.builder().topics(REPORTS).build();

        try (ExtensionHarness h = ExtensionHarness.of(guard).topic("reports").start()) {
            assertThat(h.claim("reports", 5, 5).claimed()).isEqualTo(5);
            h.finishBatch("reports", 5);
            assertThat(guard.snapshot().shedding()).isFalse();
            assertThat(guard.diagnostics()).containsEntry("pool", "unavailable");
        }
    }
}
