package io.github.khopland.varde.resilience;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.ExtensionHarness;
import io.github.khopland.varde.junit.TestTask;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.resilience.CanaryAutoRevive.Outcome;
import io.github.khopland.varde.resilience.PostgresLoadShedder.PressureLevel;
import io.github.khopland.varde.resilience.PostgresLoadShedder.PressureSnapshot;

import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Tests PostgresLoadShedder, CoordinatedBackoff and CanaryAutoRevive. */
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

    /** A topic that runs one task at a time has only one free slot, ever. */
    @Test
    void loadShedderSlowsDownATopicWithOneSlotButDoesNotStopIt() {
        AtomicReference<PressureSnapshot> snap = new AtomicReference<>(
            new PressureSnapshot(Instant.now(), 60_000, 10_000, 2, 0, 10, 100, 0, 0.1, 0, true));
        PostgresLoadShedder shedder = PostgresLoadShedder.builder().pollInterval(Duration.ofHours(1))
            .hysteresis(1, 1).deferDurations(Duration.ofSeconds(1), Duration.ofSeconds(2)).probe(_ -> snap.get()).build();
        try (ExtensionHarness h = ExtensionHarness.of(shedder).topic("immune-one").topic("immune-many")
                .at(Instant.parse("2026-12-27T10:00:00Z")).start()) {
            assertThat(shedder.probeOnce()).isEqualTo(PressureLevel.ELEVATED);

            assertThat(h.claim("immune-one", 1, 5).claimed()).isEqualTo(1);
            h.advanceClock(Duration.ofMillis(400));
            assertThat(h.claim("immune-one", 1, 5).deferredFor()).isEqualTo(Duration.ofMillis(600));
            h.advanceClock(Duration.ofMillis(600));
            assertThat(h.claim("immune-one", 1, 5).claimed()).isEqualTo(1);

            // With more slots free, it takes one at a time without waiting
            assertThat(h.claim("immune-many", 10, 10).claimed()).isEqualTo(1);
            assertThat(h.claim("immune-many", 9, 9).claimed()).isEqualTo(1);

            snap.set(new PressureSnapshot(Instant.now(), 250_000, 10_000, 2, 0, 10, 100, 0, 0.1, 0, true));
            assertThat(shedder.probeOnce()).isEqualTo(PressureLevel.CRITICAL);
            h.advanceClock(Duration.ofMinutes(1));
            assertThat(h.claim("immune-one", 1, 5).deferred()).isTrue();
        }
    }

    @Test
    void loadShedderSeesReplicationLagAgainAfterADatabaseThatWasGone() throws SQLException {
        PostgresLoadShedder shedder = PostgresLoadShedder.builder().pollInterval(Duration.ofHours(1)).build();
        AtomicReference<SQLException> failure = new AtomicReference<>();
        try (EmbeddedVardePostgres.TestDatabase database = EmbeddedVardePostgres.createDatabase();
             Varde varde = Varde.builder(database.dataSource()).migrateSchema(true).build()) {
            varde.start();
            DataSource flaky = (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {DataSource.class},
                (_, method, args) -> {
                    SQLException e = failure.get();
                    if (e != null) {
                        throw e;
                    }
                    return method.invoke(database.dataSource(), args);
                });
            try (ExtensionHarness h = ExtensionHarness.of(shedder).topic("immune-fifo").dataSource(flaky).start()) {
                for (SQLException e : List.of(new SQLTransientConnectionException("Connection is not available"),
                        new SQLException("terminating connection due to administrator command", "57P01"))) {
                    failure.set(e);
                    shedder.probeOnce();
                    failure.set(null);
                    shedder.probeOnce();
                    assertThat(shedder.lastSnapshot()).isNotNull().extracting(PressureSnapshot::walLagAvailable).isEqualTo(true);
                }
                assertThat(h.diagnostics().toString()).contains("walLagAvailable=true");
            }
        }
    }

    @Test
    void backoffPausesTheTopicButLeavesADeadLetterDead() {
        CoordinatedBackoff backoff = CoordinatedBackoff.builder()
            .retryAfter(ex -> ex instanceof RateLimitedException r ? r.retryAfter() : null).build();
        Decision dead = Decision.deadLetter(new RateLimitedException(Duration.ofSeconds(10)));
        Decision retry = Decision.retry(new RateLimitedException(Duration.ofSeconds(10)));
        Decision uncounted = Decision.retryUncounted(Duration.ofSeconds(10), ((Decision.Retry) retry).cause());
        AtomicReference<Decision> decision = new AtomicReference<>(dead);
        try (EmbeddedVardePostgres.TestDatabase database = EmbeddedVardePostgres.createDatabase();
             Varde varde = Varde.builder(database.dataSource()).migrateSchema(true).build()) {
            varde.start();
            try (ExtensionHarness h = ExtensionHarness.of(backoff).topic("immune-fifo").dataSource(database.dataSource()).start()) {
                Task<String> one = TestTask.of("a", "x");
                Task<String> two = TestTask.of("b", "x");
                assertThat(h.run("immune-fifo", one, _ -> decision.get())).isEqualTo(dead);
                assertThat(backoff.isPaused("immune-fifo")).isTrue();
                decision.set(retry);
                assertThat(h.run("immune-fifo", one, _ -> decision.get())).isEqualTo(uncounted);
                assertThat(h.runBatch("immune-fifo", List.of(one, two), _ -> Map.of(one.id(), dead, two.id(), retry)))
                    .containsEntry(one.id(), dead).containsEntry(two.id(), uncounted);
            }
        }
    }

    @Nested
    class CanaryAutoReviveOnEngine {

        /** Whether the handler can do a task, by its payload. */
        private volatile Predicate<String> works = _ -> false;
        private volatile Consumer<Outcome> onOutcome = _ -> {};
        private final AtomicInteger ran = new AtomicInteger();
        private final List<Outcome> outcomes = new CopyOnWriteArrayList<>();

        private final CanaryAutoRevive canary = CanaryAutoRevive.builder()
            .topics(CanaryTopic.class)
            .periodicAfter(Duration.ofDays(1)) // triggered explicitly for determinism
            .rampRate(200.0, 400.0)
            .waveSize(8)
            .probeTimeout(Duration.ofSeconds(20))
            .probePollInterval(Duration.ofMillis(20))
            .cooldown(Duration.ofMinutes(5), Duration.ofHours(1))
            .listener((_, outcome, _, _) -> {
                outcomes.add(outcome);
                onOutcome.accept(outcome);
            })
            .build();

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create().configure(b -> b
            .extension(canary)
            .handler(TopicHandler.forTopic(CanaryTopic.class)
                .configure(o -> o.retryPolicy(RetryPolicy.none()).pollInterval(Duration.ofMillis(20)))
                .handle(task -> {
                    ran.incrementAndGet();
                    return works.test(String.valueOf(task.payload())) ? Decision.success()
                        : Decision.deadLetter(new IllegalStateException("downstream still down"));
                })));

        private void deadLetters(int count) {
            Predicate<String> before = works;
            works = _ -> false;
            for (int i = 0; i < count; i++) {
                ext.varde().push(CanaryTopic.class, "k-" + i, "v-" + i);
            }
            ext.tester().awaitIdle(Duration.ofSeconds(20));
            assertThat(dead()).isEqualTo(count);
            ran.set(0);
            works = before;
        }

        private long dead() {
            return ext.varde().admin().topic(CanaryTopic.class).stats().deadLetter();
        }

        @Test
        void leavesTheTopicAloneWhileItCoolsDownAndThenTriesAgain() {
            deadLetters(5);
            canary.runCycle("immune-canary");
            assertThat(outcomes).containsExactly(Outcome.CANARY_FAILED);
            assertThat(canary.state("immune-canary")).isEqualTo(CanaryAutoRevive.State.COOLDOWN);

            canary.runCycle("immune-canary");
            assertThat(outcomes).containsExactly(Outcome.CANARY_FAILED);
            assertThat(ran).hasValue(1);
            assertThat(dead()).isEqualTo(5);

            // Nothing triggers it but the end of the cooldown
            works = _ -> true;
            ext.tester().advanceClock(Duration.ofMinutes(5).plusSeconds(1));
            await(() -> outcomes.size() == 3);
            assertThat(outcomes).containsExactly(Outcome.CANARY_FAILED, Outcome.CANARY_PASSED, Outcome.RAMP_COMPLETED);
            assertThat(canary.state("immune-canary")).isEqualTo(CanaryAutoRevive.State.IDLE);
            assertThat(dead()).isZero();
            assertThat(ran).hasValue(6);
        }

        @Test
        void revivesNoMoreThanAWaveWhenTheTasksFailAgain() {
            deadLetters(30);
            works = _ -> ran.get() == 1;
            canary.runCycle("immune-canary");

            assertThat(outcomes).containsExactly(Outcome.CANARY_PASSED, Outcome.RAMP_ABORTED);
            assertThat(canary.state("immune-canary")).isEqualTo(CanaryAutoRevive.State.COOLDOWN);
            ext.tester().awaitIdle(Duration.ofSeconds(20));
            assertThat(ran).hasValue(9);
            assertThat(dead()).isEqualTo(29);
        }

        @Test
        void stopsBetweenWavesWhenAGuardTrips() {
            deadLetters(30);
            works = _ -> {
                if (ran.get() == 9) {
                    ext.varde().admin().topic(CanaryTopic.class).pause("the ERP is down", "kari");
                }
                return true;
            };
            canary.runCycle("immune-canary");

            assertThat(outcomes).containsExactly(Outcome.CANARY_PASSED, Outcome.RAMP_ABORTED);
            assertThat(ran).hasValue(9);
            assertThat(dead()).isEqualTo(21);
        }

        @Test
        void goesOnWhenAFewFailAndDoesNotReviveThoseAgain() {
            deadLetters(20);
            works = payload -> !payload.endsWith("5"); // v-5 and v-15
            canary.runCycle("immune-canary");

            assertThat(outcomes).containsExactly(Outcome.CANARY_PASSED, Outcome.RAMP_COMPLETED);
            assertThat(ran).hasValue(20);
            assertThat(dead()).isEqualTo(2);
        }

        @Test
        void stopsWhenAnotherNodeHasTakenTheLease() {
            deadLetters(30);
            works = _ -> true;
            onOutcome = _ -> {
                try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
                    st.execute("UPDATE varde.canary_revive SET owner_node_id = -1");
                } catch (SQLException e) {
                    throw new IllegalStateException(e);
                }
            };
            canary.runCycle("immune-canary");

            assertThat(outcomes).containsExactly(Outcome.CANARY_PASSED);
            assertThat(dead()).isEqualTo(29);
        }

        private static void await(BooleanSupplier condition) {
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
        }
    }
}
