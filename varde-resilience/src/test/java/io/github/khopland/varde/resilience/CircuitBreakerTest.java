package io.github.khopland.varde.resilience;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskTimeoutException;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ClaimGate.ClaimPermit;
import io.github.khopland.varde.junit.ExtensionHarness;
import io.github.khopland.varde.junit.TestTask;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.resilience.CircuitBreaker.State;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CircuitBreakerTest {

    private static final String API = "cb-api";

    @VardeName(API)
    interface ApiTopic extends TopicSpec<String> {}

    @VardeName("cb-payments")
    interface PaymentsTopic extends TopicSpec<String> {}

    private static CircuitBreaker breaker() {
        return CircuitBreaker.builder()
            .failureThreshold(3)
            .openDuration(Duration.ofSeconds(30))
            .failureWhen(e -> e instanceof IOException)
            .build();
    }

    private static Decision fail(Task<String> task) {
        return Decision.retry(new IOException("503"));
    }

    private static Decision ok(Task<String> task) {
        return Decision.success();
    }

    @Test
    void opensAfterConsecutiveFailuresAndDefersClaimsUntilTheOpenPeriodEnds() {
        CircuitBreaker cb = breaker();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            assertThat(h.claim(API, 10, 10).claimed()).isEqualTo(10);

            h.run(API, TestTask.of("a", "x"), CircuitBreakerTest::fail);
            h.run(API, TestTask.of("b", "x"), CircuitBreakerTest::fail);
            assertThat(cb.state(API)).isEqualTo(State.CLOSED);
            assertThat(h.diagnostics().get("circuit-breaker")).containsEntry(API, "CLOSED (2/3 failures)");
            h.run(API, TestTask.of("c", "x"), CircuitBreakerTest::fail);

            assertThat(cb.state(API)).isEqualTo(State.OPEN);
            ExtensionHarness.Claim claim = h.claim(API, 10, 10);
            assertThat(claim.deferred()).isTrue();
            assertThat(claim.deferredFor()).isEqualTo(Duration.ofSeconds(30));
            assertThat(h.diagnostics().get("circuit-breaker")).containsEntry(API, "OPEN (probe in 30s)");

            h.advanceClock(Duration.ofSeconds(10));
            assertThat(h.claim(API, 10, 10).deferredFor()).isEqualTo(Duration.ofSeconds(20));
        }
    }

    @Test
    void aSuccessResetsTheCountAndUncountedErrorsAreIgnored() {
        CircuitBreaker cb = breaker();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            h.run(API, TestTask.of("a", "x"), CircuitBreakerTest::fail);
            h.run(API, TestTask.of("b", "x"), CircuitBreakerTest::fail);
            h.run(API, TestTask.of("c", "x"), CircuitBreakerTest::ok);
            h.run(API, TestTask.of("d", "x"), CircuitBreakerTest::fail);
            h.run(API, TestTask.of("e", "x"), CircuitBreakerTest::fail);
            // bad input is the task's fault, not the downstream's: it neither counts nor resets
            h.run(API, TestTask.of("f", "x"), t -> Decision.deadLetter(new IllegalArgumentException("bad")));
            h.run(API, TestTask.of("g", "x"), t -> {
                throw new IllegalStateException("bug");
            });
            h.run(API, TestTask.of("h", "x"), t -> Decision.filtered("skip"));

            assertThat(cb.state(API)).isEqualTo(State.CLOSED);
            // a thrown IOException counts
            h.run(API, TestTask.of("i", "x"), t -> {
                throw new IOException("timeout");
            });
            assertThat(cb.state(API)).isEqualTo(State.OPEN);
        }
    }

    @Test
    void halfOpenLetsOneProbeThroughAndClosesAndWakesOnSuccess() {
        CircuitBreaker cb = breaker();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            for (int i = 0; i < 3; i++) {
                h.run(API, TestTask.of("f" + i, "x"), CircuitBreakerTest::fail);
            }
            h.advanceClock(Duration.ofSeconds(30));

            ExtensionHarness.Claim probe = h.claim(API, 10, 10);
            assertThat(probe.claimed()).isEqualTo(1);
            assertThat(cb.state(API)).isEqualTo(State.HALF_OPEN);
            // a second worker waits for the probe
            assertThat(h.claim(API, 10, 10).deferred()).isTrue();

            h.run(API, TestTask.of("probe", "x"), CircuitBreakerTest::ok);

            assertThat(cb.state(API)).isEqualTo(State.CLOSED);
            assertThat(h.woken()).containsExactly(API);
            assertThat(h.claim(API, 10, 10).claimed()).isEqualTo(10);
        }
    }

    @Test
    void aFailedProbeOpensAgainAndAnEmptyProbeClaimTriesAgain() {
        CircuitBreaker cb = breaker();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            for (int i = 0; i < 3; i++) {
                h.run(API, TestTask.of("f" + i, "x"), CircuitBreakerTest::fail);
            }
            h.advanceClock(Duration.ofSeconds(30));

            // nothing was ready for the probe: the next claim may probe
            assertThat(h.claim(API, 10, 0).claimed()).isZero();
            assertThat(h.claim(API, 10, 5).claimed()).isEqualTo(1);

            h.run(API, TestTask.of("probe", "x"), CircuitBreakerTest::fail);

            assertThat(cb.state(API)).isEqualTo(State.OPEN);
            assertThat(h.claim(API, 10, 10).deferredFor()).isEqualTo(Duration.ofSeconds(30));
            assertThat(h.woken()).isEmpty();
        }
    }

    @Test
    void batchOutcomesCountPerTask() {
        CircuitBreaker cb = breaker();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            List<Task<String>> batch = List.of(TestTask.of("a", "x"), TestTask.of("b", "x"), TestTask.of("c", "x"));

            h.runBatch(API, batch, tasks -> {
                Map<Long, Decision> out = new LinkedHashMap<>();
                for (Task<String> t : tasks) {
                    out.put(t.id(), Decision.retry(new IOException("down")));
                }
                return out;
            });

            assertThat(cb.state(API)).isEqualTo(State.OPEN);
        }
    }

    @Test
    void eachTopicHasItsOwnCircuitAndTopicsLimitsWhereItApplies() {
        CircuitBreaker cb = CircuitBreaker.builder().failureThreshold(1).topics(ApiTopic.class).build();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).topic("other").start()) {
            h.run(API, TestTask.of("a", "x"), CircuitBreakerTest::fail);
            h.run("other", TestTask.of("b", "x"), CircuitBreakerTest::fail);

            assertThat(cb.state(API)).isEqualTo(State.OPEN);
            assertThat(cb.state("other")).isEqualTo(State.CLOSED);
            assertThat(h.claim("other", 4, 4).claimed()).isEqualTo(4);
        }
    }

    /** A probe that never reaches an interceptor, or ends without an outcome, must not hold the only probe slot. */
    @Test
    void aProbeThatEndsWithoutAnOutcomeGivesItsSlotBackAndWakesTheTopic() {
        CircuitBreaker cb = breaker();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            ClaimGate gate = Objects.requireNonNull(cb.claimGate(API, TopicOptions.builder().build()));
            open(h);
            h.advanceClock(Duration.ofSeconds(30));
            assertThat(gate.beforeClaim(10)).isEqualTo(ClaimPermit.allow(1));
            gate.afterClaim(1, 1);
            assertThat(gate.beforeClaim(10)).isInstanceOf(ClaimPermit.Defer.class);

            gate.onBatchFinished(1);

            assertThat(h.woken()).containsExactly(API);
            assertThat(cb.state(API)).isEqualTo(State.HALF_OPEN);
            assertThat(gate.beforeClaim(10)).isEqualTo(ClaimPermit.allow(1));

            // A probe that did record an outcome has already settled the circuit.
            h.run(API, TestTask.of("probe", "x"), CircuitBreakerTest::fail);
            h.clearWoken();
            gate.onBatchFinished(1);
            assertThat(cb.state(API)).isEqualTo(State.OPEN);
            assertThat(h.woken()).isEmpty();
        }
    }

    @Test
    void anErrorFromTheProbeIsRecordedAndRethrown() {
        CircuitBreaker cb = breaker();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            open(h);
            h.advanceClock(Duration.ofSeconds(30));
            assertThat(h.claim(API, 10, 10).claimed()).isEqualTo(1);
            // breaker() only counts IOException, so this says nothing about the downstream
            assertThatThrownBy(() -> h.run(API, TestTask.of("p", "x"), t -> {
                throw new AssertionError("bug");
            })).isInstanceOf(AssertionError.class);
            assertThat(h.claim(API, 10, 10).claimed()).isEqualTo(1);
            assertThatThrownBy(() -> h.runBatch(API, List.of(TestTask.of("p", "x")), t -> {
                throw new AssertionError("bug");
            })).isInstanceOf(AssertionError.class);
            assertThat(h.claim(API, 10, 10).claimed()).isEqualTo(1);
        }

        CircuitBreaker countsAll = CircuitBreaker.builder().failureThreshold(1).build();
        try (ExtensionHarness h = ExtensionHarness.of(countsAll).topic(API).start()) {
            assertThatThrownBy(() -> h.run(API, TestTask.of("p", "x"), t -> {
                throw new AssertionError("bug");
            })).isInstanceOf(AssertionError.class);
            assertThat(countsAll.state(API)).isEqualTo(State.OPEN);
        }
    }

    @Test
    @SuppressWarnings("NullAway")
    void aBatchHandlerThatReturnsNullCountsAsAFailure() {
        CircuitBreaker cb = CircuitBreaker.builder().failureThreshold(1).build();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            h.runBatch(API, List.of(TestTask.of("a", "x")), t -> null);
            assertThat(cb.state(API)).isEqualTo(State.OPEN);
        }
    }

    /** A success after the failures that opened the circuit, in the same batch, must neither close it nor wake workers. */
    @Test
    void aBatchThatOpensTheCircuitWakesNobody() {
        CircuitBreaker cb = breaker();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            List<Task<String>> batch = new ArrayList<>();
            for (int i = 1; i <= 4; i++) {
                batch.add(TestTask.of("t" + i, "x").withId(i));
            }
            h.runBatch(API, batch, tasks -> Map.of(1L, fail(batch.get(0)), 2L, fail(batch.get(1)), 3L, fail(batch.get(2))));

            assertThat(cb.state(API)).isEqualTo(State.OPEN);
            assertThat(h.woken()).isEmpty();
        }
    }

    /** A call that was made before the outage, or before an operator stepped in, says nothing about whether it is over. */
    @Test
    void aTaskFromBeforeTheCircuitOpenedDoesNotCloseIt() {
        CircuitBreaker cb = breaker();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            h.run(API, TestTask.of("slow", "x"), task -> {
                cb.forceOpen(API, Duration.ofHours(1));
                return ok(task);
            });
            assertThat(cb.state(API)).isEqualTo(State.OPEN);
            assertThat(h.woken()).isEmpty();
        }
    }

    @Test
    void aTaskFromBeforeTheProbeNeitherSettlesTheCircuitNorFreesTheProbesSlot() {
        CircuitBreaker cb = breaker();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            h.run(API, TestTask.of("slow", "x"), slow -> {
                open(h);
                h.advanceClock(Duration.ofSeconds(30));
                assertThat(h.claim(API, 10, 10).claimed()).isEqualTo(1);
                return fail(slow);
            });
            assertThat(cb.state(API)).isEqualTo(State.HALF_OPEN);

            h.run(API, TestTask.of("probe", "x"), probe -> {
                h.finishBatch(API, 1); // the slow task's
                assertThat(h.claim(API, 10, 10).deferred()).isTrue();
                return ok(probe);
            });
            assertThat(cb.state(API)).isEqualTo(State.CLOSED);
        }
    }

    @Test
    void onlyTheWorkerThatProbesGivesTheSlotBack() throws Exception {
        CircuitBreaker cb = breaker();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            open(h);
            h.advanceClock(Duration.ofSeconds(30));
            assertThat(h.claim(API, 10, 10).claimed()).isEqualTo(1);

            Thread.ofVirtual().start(() -> h.finishBatch(API, 1)).join();
            assertThat(h.claim(API, 10, 10).deferred()).isTrue();
        }
    }

    /** A forced stop may leave the probe behind, and the node may start again. */
    @Test
    void aNodeThatStartsAgainForgetsTheProbe() {
        CircuitBreaker cb = breaker();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            open(h);
            h.advanceClock(Duration.ofSeconds(30));
            assertThat(h.claim(API, 10, 10).claimed()).isEqualTo(1);
        }
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            assertThat(h.claim(API, 10, 10).claimed()).isEqualTo(10);
        }
    }

    @Test
    void aTaskThatWasAskedToStopIsNotAFailure() {
        CircuitBreaker cb = CircuitBreaker.builder().failureThreshold(1).build();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            TestTask<String> cancelled = TestTask.of("c", "x");
            cancelled.requestCancel();
            h.run(API, cancelled, _ -> {
                throw new InterruptedException();
            });
            assertThat(cb.state(API)).isEqualTo(State.CLOSED);
        }
    }

    @Test
    void aHandlerThatRanForTooLongFailsWithATimeout() {
        CircuitBreaker cb = CircuitBreaker.builder().failureThreshold(1).failureWhen(e -> e instanceof TaskTimeoutException).build();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            h.run(API, TestTask.of("interrupted", "x"), _ -> {
                throw new InterruptedException();
            });
            assertThat(cb.state(API)).isEqualTo(State.CLOSED);

            h.run(API, TestTask.of("late", "x").withDeadline(Instant.now().minusSeconds(1)), _ -> {
                throw new InterruptedException();
            });
            assertThat(cb.state(API)).isEqualTo(State.OPEN);
        }
    }

    @Test
    void forcingItOpenForLessTimeWakesTheWorkersThatSleepForLonger() {
        CircuitBreaker cb = breaker();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(API).start()) {
            assertThat(cb.forceOpen(API, Duration.ofHours(1))).isTrue();
            assertThat(h.woken()).isEmpty();
            assertThat(cb.forceOpen(API, Duration.ofSeconds(1))).isFalse();
            assertThat(h.woken()).containsExactly(API);
            assertThat(h.claim(API, 1, 1).deferredFor()).isEqualTo(Duration.ofSeconds(1));
        }
    }

    private static void open(ExtensionHarness h) {
        for (int i = 0; i < 3; i++) {
            h.run(API, TestTask.of("f" + i, "x"), CircuitBreakerTest::fail);
        }
        h.clearWoken();
    }

    /** The breaker on a real engine: workers stop claiming while open, probe on the virtual clock, and recover. */
    @Nested
    class OnTheEngine {

        private final AtomicBoolean down = new AtomicBoolean(true);
        private final List<String> paid = new CopyOnWriteArrayList<>();
        private final CircuitBreaker cb = CircuitBreaker.builder()
            .failureThreshold(2)
            .openDuration(Duration.ofSeconds(30))
            .failureWhen(e -> e instanceof IOException)
            .build();

        private final class PaymentsHandler implements PaymentsTopic, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.concurrency(1)
                    .batchSize(1)
                    .pollInterval(Duration.ofMillis(20))
                    .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(5), Duration.ofSeconds(5)).attempts(10).withJitter(0.0));
            }

            @Override
            public Decision handle(Task<String> task) {
                if (down.get()) {
                    return Decision.retry(new IOException("503"));
                }
                paid.add(task.identifier());
                return Decision.success();
            }
        }

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create().configure(b -> b
            .extension(cb)
            .handler(new PaymentsHandler()));

        @Test
        void stopsClaimingWhileOpenAndDrainsOnceTheDownstreamRecovers() {
            for (int i = 1; i <= 5; i++) {
                ext.varde().push(TaskDraft.of(PaymentsTopic.class, "pay-" + i, "x"));
            }

            ext.tester().awaitIdle(Duration.ofSeconds(10));

            assertThat(cb.state(PaymentsTopic.class)).isEqualTo(State.OPEN);
            VardeAdmin.TopicStats open = ext.varde().admin().topic(PaymentsTopic.class).stats();
            assertThat(open.active()).isZero();
            assertThat(open.ready()).isGreaterThanOrEqualTo(3);
            assertThat(ext.varde().health().status()).isEqualTo(VardeHealth.Status.UP);
            assertThat(ext.varde().health().extensionDiagnostics().get("circuit-breaker"))
                .containsKey("cb-payments");

            down.set(false);
            VardeAdmin.TopicStats done = ext.tester().drain(PaymentsTopic.class, Duration.ofSeconds(20));

            assertThat(done).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));
            assertThat(cb.state(PaymentsTopic.class)).isEqualTo(State.CLOSED);
            assertThat(paid).hasSize(5);
        }
    }

    /** A probe whose payload does not decode is dead-lettered without reaching an interceptor. */
    @Nested
    class UndecodableProbeOnTheEngine {

        private final AtomicBoolean down = new AtomicBoolean(true);
        private final List<String> handled = new CopyOnWriteArrayList<>();
        private final CircuitBreaker cb = CircuitBreaker.builder()
            .failureThreshold(1).openDuration(Duration.ofSeconds(30)).build();

        private final class NumbersHandler implements NumbersTopic, TopicHandler<Picky> {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).retryPolicy(RetryPolicy.none());
            }

            @Override
            public Decision handle(Task<Picky> task) {
                handled.add(task.identifier());
                return down.get() ? Decision.deadLetter(new IOException("503")) : Decision.success();
            }
        }

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create().configure(b -> b
            .codecs(new PickyCodecs())
            .extension(cb)
            .handler(new NumbersHandler()));

        @Test
        void theNextTaskProbesInstead() {
            ext.varde().push(TaskDraft.of(NumbersTopic.class, "opens-the-circuit", new Picky("ok")));
            ext.tester().awaitIdle(Duration.ofSeconds(10));
            assertThat(cb.state(NumbersTopic.class)).isEqualTo(State.OPEN);

            down.set(false);
            ext.varde().push(TaskDraft.of(NumbersTopic.class, "undecodable", new Picky("bad")));
            ext.varde().push(TaskDraft.of(NumbersTopic.class, "recovers", new Picky("ok")));
            ext.tester().drain(NumbersTopic.class, Duration.ofSeconds(20));

            assertThat(handled).containsExactly("opens-the-circuit", "recovers");
            assertThat(cb.state(NumbersTopic.class)).isEqualTo(State.CLOSED);
        }
    }

    record Picky(String value) {}

    @VardeName("cb-numbers")
    interface NumbersTopic extends TopicSpec<Picky> {}

    private static final class PickyCodecs implements PayloadCodecs {
        @Override
        public @Nullable PayloadCodec<?> codecFor(TypeRef<?> type) {
            if (!type.equals(TypeRef.of(Picky.class))) {
                return null;
            }
            return new PayloadCodec<Picky>() {
                @Override
                public String contentType() {
                    return "text/plain";
                }

                @Override
                public byte[] encode(Picky payload) {
                    return payload.value().getBytes(StandardCharsets.UTF_8);
                }

                @Override
                public Picky decode(byte[] bytes) {
                    String value = new String(bytes, StandardCharsets.UTF_8);
                    if (value.equals("bad")) {
                        throw new IllegalArgumentException("cannot decode");
                    }
                    return new Picky(value);
                }
            };
        }
    }

    @Test
    @SuppressWarnings("NullAway")
    void rejectsABlankNameAndANullTopic() {
        assertThatThrownBy(() -> CircuitBreaker.builder().name(""))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("blank");
        CircuitBreaker breaker = CircuitBreaker.builder().build();
        assertThatThrownBy(() -> breaker.state((String) null)).isInstanceOf(NullPointerException.class);
    }
}
