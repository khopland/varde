package io.github.khopland.varde.resilience;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.ExtensionHarness;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.resilience.CanaryAutoRevive.Outcome;
import io.github.khopland.varde.resilience.PostgresLoadShedder.PressureLevel;
import io.github.khopland.varde.resilience.PostgresLoadShedder.PressureSnapshot;

import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Tests the Wave 4 Immune System extensions: PostgresLoadShedder, CoordinatedBackoff, and CanaryAutoRevive. */
class ImmuneSystemTest {

    @VardeName("immune-stripe")
    interface StripeTopic extends TopicSpec<String> {}

    @VardeName("immune-canary")
    interface CanaryTopic extends TopicSpec<String> {}

    static final class RateLimitedException extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final Duration retryAfter;

        RateLimitedException(Duration retryAfter) {
            super("HTTP 429 Too Many Requests");
            this.retryAfter = retryAfter;
        }

        Duration retryAfter() {
            return retryAfter;
        }
    }

    /** In a schema of another name, Varde has the pool inside a wrapper. */
    @Test
    void loadShedderSeesThePoolInAnotherSchemaToo() throws SQLException {
        PostgresLoadShedder shedder = PostgresLoadShedder.builder().pollInterval(Duration.ofHours(1)).build();
        try (EmbeddedVardePostgres.TestDatabase database = EmbeddedVardePostgres.createDatabase();
             Varde varde = Varde.builder(database.dataSource()).schema("elsewhere").extension(shedder).build();
             Connection used = database.dataSource().getConnection()) {
            varde.start();
            shedder.probeOnce();
            assertThat(used.isValid(1)).isTrue();
            assertThat(shedder.lastSnapshot()).isNotNull().extracting(PressureSnapshot::poolUtilization, InstanceOfAssertFactories.DOUBLE)
                .isPositive();
        }
    }

    @Test
    void loadShedderEscalatesWithHysteresisAndShedsFifoWhileProtectingSingular() {
        AtomicReference<PressureSnapshot> currentSnap = new AtomicReference<>(
            new PressureSnapshot(Instant.now(), 1_000, 10_000, 2, 0, 10, 100, 0, 0.1, 0, true));
        List<PressureLevel> transitions = new CopyOnWriteArrayList<>();

        PostgresLoadShedder shedder = PostgresLoadShedder.builder()
            .pollInterval(Duration.ofHours(1)) // manual probeOnce() for deterministic test
            .deadTuples(50_000, 200_000)
            .hysteresis(2, 3)
            .deferDurations(Duration.ofMillis(250), Duration.ofSeconds(2))
            .probe(now -> currentSnap.get())
            .onLevelChange((from, to, snap) -> transitions.add(to))
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(shedder)
                .topic("immune-fifo", TopicOptions.builder().ordering(Ordering.FIFO).build())
                .topic("immune-singular", TopicOptions.builder().ordering(Ordering.SINGULAR).build())
                .start()) {

            // SINGULAR gets no ClaimGate at all -> always full batch
            assertThat(shedder.claimGate("immune-singular", TopicOptions.builder().ordering(Ordering.SINGULAR).build())).isNull();
            assertThat(h.claim("immune-fifo", 10, 10).claimed()).isEqualTo(10);

            // 1 critical sample is not enough (hysteresis = 2)
            currentSnap.set(new PressureSnapshot(Instant.now(), 250_000, 10_000, 20, 2, 95, 100, 0, 0.96, 3, true));
            assertThat(shedder.probeOnce()).isEqualTo(PressureLevel.NORMAL);
            // 2nd critical sample escalates to CRITICAL
            assertThat(shedder.probeOnce()).isEqualTo(PressureLevel.CRITICAL);
            assertThat(transitions).containsExactly(PressureLevel.CRITICAL);

            // FIFO is deferred; SINGULAR is untouched
            assertThat(h.claim("immune-fifo", 10, 10).deferred()).isTrue();
            assertThat(h.claim("immune-singular", 10, 10).claimed()).isEqualTo(10);

            // De-escalation requires 3 samples below 70% threshold
            currentSnap.set(new PressureSnapshot(Instant.now(), 5_000, 10_000, 2, 0, 10, 100, 0, 0.1, 0, true));
            assertThat(shedder.probeOnce()).isEqualTo(PressureLevel.CRITICAL);
            assertThat(shedder.probeOnce()).isEqualTo(PressureLevel.CRITICAL);
            assertThat(shedder.probeOnce()).isEqualTo(PressureLevel.NORMAL);
            assertThat(transitions).containsExactly(PressureLevel.CRITICAL, PressureLevel.NORMAL);
            assertThat(h.claim("immune-fifo", 10, 10).claimed()).isEqualTo(10);
        }
    }

    @Nested
    class CoordinatedBackoffOnEngine {

        private final AtomicBoolean hit429 = new AtomicBoolean(true);
        private final CoordinatedBackoff node1Backoff = CoordinatedBackoff.builder()
            .topics(StripeTopic.class)
            .sharedScope("stripe-api")
            .retryAfter(ex -> ex instanceof RateLimitedException r ? r.retryAfter() : null)
            .syncInterval(Duration.ofMillis(100))
            .resumeJitter(Duration.ZERO)
            .uncountedRetry(true)
            .build();

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create().configure(b -> b
            .extension(node1Backoff)
            .handler(TopicHandler.forTopic(StripeTopic.class)
                .configure(o -> o.retryPolicy(RetryPolicy.none())) // would dead-letter if counted!
                .handle(task -> {
                    if (hit429.compareAndSet(true, false)) {
                        throw new RateLimitedException(Duration.ofSeconds(10));
                    }
                    return Decision.success();
                })));

        @Test
        void propagates429AcrossClusterNodesAndRetriesUncounted() {
            CoordinatedBackoff node2Backoff = CoordinatedBackoff.builder()
                .topics(StripeTopic.class)
                .sharedScope("stripe-api")
                .retryAfter(ex -> ex instanceof RateLimitedException r ? r.retryAfter() : null)
                .syncInterval(Duration.ofMillis(100))
                .resumeJitter(Duration.ZERO)
                .uncountedRetry(true)
                .build();

            ext.varde().push(StripeTopic.class, "charge-1", "payload");

            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (!node1Backoff.isPaused("immune-stripe") && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertThat(node1Backoff.isPaused("immune-stripe")).isTrue();
            // Because uncountedRetry=true, task was NOT dead-lettered even though RetryPolicy.none()!
            assertThat(ext.varde().admin().topic(StripeTopic.class).stats().deadLetter()).isZero();

            // Peer node starts, polls Postgres, and pauses on the shared scope too
            try (Varde peer = Varde.builder(ext.dataSource())
                    .nodeName("peer-node")
                    .extension(node2Backoff)
                    .handler(TopicHandler.forTopic(StripeTopic.class)
                        .configure(o -> o.retryPolicy(RetryPolicy.none()).succeededRetentionDays(7))
                        .handle(_ -> Decision.success()))
                    .build()) {
                peer.start();
                node2Backoff.pollOnce();
                assertThat(node2Backoff.isPaused("immune-stripe")).isTrue();
                assertThat(node2Backoff.pausedUntil("immune-stripe")).isNotNull();
            }
        }
    }

    @Nested
    class CanaryAutoReviveOnEngine {

        private final AtomicBoolean downstreamHealthy = new AtomicBoolean(false);
        private final AtomicInteger succeeded = new AtomicInteger();
        private final List<Outcome> outcomes = new CopyOnWriteArrayList<>();

        private final CanaryAutoRevive canary = CanaryAutoRevive.builder()
            .topics(CanaryTopic.class)
            .periodicAfter(Duration.ofHours(1)) // triggered explicitly for determinism
            .rampRate(20.0, 100.0)
            .waveSize(2)
            .probeTimeout(Duration.ofSeconds(10))
            .probePollInterval(Duration.ofMillis(50))
            .cooldown(Duration.ofSeconds(30), Duration.ofMinutes(5))
            .listener((topic, outcome, revived, detail) -> outcomes.add(outcome))
            .build();

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create().configure(b -> b
            .extension(canary)
            .handler(TopicHandler.forTopic(CanaryTopic.class)
                .configure(o -> o.retryPolicy(RetryPolicy.none()).pollInterval(Duration.ofMillis(20)))
                .handle(task -> {
                    if (!downstreamHealthy.get()) {
                        return Decision.deadLetter(new IllegalStateException("downstream still down"));
                    }
                    succeeded.incrementAndGet();
                    return Decision.success();
                })));

        @Test
        void abortsOnFailedProbeAndRampsOnPassingProbe() {
            for (int i = 0; i < 5; i++) {
                ext.varde().push(CanaryTopic.class, "k-" + i, "v-" + i);
            }
            ext.tester().awaitIdle(Duration.ofSeconds(10));
            assertThat(ext.varde().admin().topic(CanaryTopic.class).stats().deadLetter()).isEqualTo(5);

            // 1) Downstream still down -> canary revives 1, sees it fail, enters COOLDOWN, leaves remaining 4 dead letters untouched
            canary.runCycle("immune-canary");
            assertThat(outcomes).containsExactly(Outcome.CANARY_FAILED);
            assertThat(canary.state("immune-canary")).isEqualTo(CanaryAutoRevive.State.COOLDOWN);
            assertThat(ext.varde().admin().topic(CanaryTopic.class).stats().deadLetter()).isEqualTo(5);

            // 2) Advance virtual clock past 30s cooldown and mark downstream healthy -> canary passes and ramps remaining 4!
            ext.tester().advanceClock(Duration.ofSeconds(35));
            downstreamHealthy.set(true);
            canary.runCycle("immune-canary");

            assertThat(outcomes).containsExactly(Outcome.CANARY_FAILED, Outcome.CANARY_PASSED, Outcome.RAMP_COMPLETED);
            assertThat(canary.state("immune-canary")).isEqualTo(CanaryAutoRevive.State.IDLE);
            assertThat(ext.varde().admin().topic(CanaryTopic.class).stats().deadLetter()).isZero();

            // Advance clock slightly so paced ramp tasks become due and drain
            ext.tester().advanceClock(Duration.ofSeconds(5));
            ext.tester().drain(CanaryTopic.class, Duration.ofSeconds(10));
            assertThat(succeeded.get()).isEqualTo(5);
        }
    }
}
