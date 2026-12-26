package io.github.khopland.varde.resilience;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskTimeoutException;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.junit.ExtensionHarness;
import io.github.khopland.varde.junit.TestTask;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AdaptiveConcurrencyTest {

    private static final String API = "ac-api";

    private final AtomicLong nanos = new AtomicLong();

    private static AdaptiveConcurrency.Builder onIoErrors() {
        return AdaptiveConcurrency.builder().overloadWhen(e -> e instanceof IOException);
    }

    private static Decision overloaded(Task<String> task) {
        return Decision.retry(new IOException("429"));
    }

    private static Decision ok(Task<String> task) {
        return Decision.success();
    }

    private static void succeed(ExtensionHarness h, int times) {
        for (int i = 0; i < times; i++) {
            h.run(API, TestTask.of("ok", "x"), AdaptiveConcurrencyTest::ok);
        }
    }

    private void take(ExtensionHarness h, Duration duration, int times) {
        for (int i = 0; i < times; i++) {
            h.run(API, TestTask.of("timed", "x"), _ -> {
                nanos.addAndGet(duration.toNanos());
                return Decision.success();
            });
        }
    }

    @Test
    void limitsNothingUntilAnOverloadAndThenHalvesWhatRan() {
        AdaptiveConcurrency adaptive = onIoErrors().build();
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic(API).start()) {
            assertThat(h.claim(API, 16, 16).claimed()).isEqualTo(16);
            succeed(h, 50);
            assertThat(adaptive.limit(API)).isEmpty();
            assertThat(h.diagnostics().get("adaptive-concurrency")).containsEntry(API, "not limited, 16 running");

            h.run(API, TestTask.of("a", "x"), AdaptiveConcurrencyTest::overloaded);

            assertThat(adaptive.limit(API)).hasValue(8);
            assertThat(adaptive.cutCount()).isEqualTo(1);
            assertThat(h.diagnostics().get("adaptive-concurrency")).containsEntry(API, "at most 8 at once, 16 running");
            assertThat(h.claim(API, 16, 16).deferred()).isTrue();
            h.finishBatch(API, 10);
            assertThat(h.claim(API, 16, 16).claimed()).isEqualTo(2);
        }
    }

    @Test
    void tasksThatStartedBeforeACutDoNotCutAgain() {
        AdaptiveConcurrency adaptive = onIoErrors().build();
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic(API).start()) {
            h.claim(API, 16, 16);
            h.run(API, TestTask.of("started-first", "x"), _ -> {
                h.run(API, TestTask.of("fails-first", "x"), AdaptiveConcurrencyTest::overloaded);
                throw new IOException("429");
            });
            assertThat(adaptive.limit(API)).hasValue(8);

            h.run(API, TestTask.of("started-after", "x"), AdaptiveConcurrencyTest::overloaded);
            assertThat(adaptive.limit(API)).hasValue(4);
        }
    }

    @Test
    void neverGoesBelowTheLeast() {
        AdaptiveConcurrency adaptive = onIoErrors().min(3).build();
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic(API).start()) {
            h.claim(API, 4, 4);
            h.run(API, TestTask.of("a", "x"), AdaptiveConcurrencyTest::overloaded);
            h.run(API, TestTask.of("b", "x"), AdaptiveConcurrencyTest::overloaded);
            assertThat(adaptive.limit(API)).hasValue(3);
            assertThat(adaptive.cutCount()).isEqualTo(1);
        }
    }

    @Test
    void raisesTheLimitByOneOnceAsManyAsTheLimitSucceededWhileItWasReached() {
        AdaptiveConcurrency adaptive = onIoErrors().build();
        List<String> changes = new ArrayList<>();
        adaptive.addLimitListener((name, topic, limit) -> {
            throw new IllegalStateException("must not matter");
        });
        adaptive.addLimitListener((name, topic, limit) -> changes.add(name + " " + topic + " " + limit));
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic(API).start()) {
            h.claim(API, 8, 8);
            h.run(API, TestTask.of("a", "x"), AdaptiveConcurrencyTest::overloaded);
            h.finishBatch(API, 4);
            assertThat(h.claim(API, 1, 1).deferred()).isTrue();
            h.clearWoken();

            succeed(h, 3);
            assertThat(adaptive.limit(API)).hasValue(4);
            succeed(h, 1);
            assertThat(adaptive.limit(API)).hasValue(5);
            assertThat(h.woken()).containsExactly(API);

            // only 4 of 5 run now, so more would not have run without the limit either
            succeed(h, 50);
            assertThat(adaptive.limit(API)).hasValue(5);

            assertThat(h.claim(API, 8, 8).claimed()).isEqualTo(1);
            succeed(h, 5);
            assertThat(adaptive.limit(API)).hasValue(6);
        }
        assertThat(changes).containsExactly("adaptive-concurrency ac-api 4", "adaptive-concurrency ac-api 5", "adaptive-concurrency ac-api 6");
    }

    @Test
    void otherOutcomesSayNothing() {
        AdaptiveConcurrency adaptive = onIoErrors().build();
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic(API).start()) {
            h.claim(API, 2, 2);
            h.run(API, TestTask.of("bug", "x"), _ -> {
                throw new IllegalStateException("bug");
            });
            assertThat(adaptive.limit(API)).isEmpty();
            h.run(API, TestTask.of("a", "x"), AdaptiveConcurrencyTest::overloaded);
            assertThat(adaptive.limit(API)).hasValue(1);

            h.run(API, TestTask.of("bug", "x"), _ -> Decision.deadLetter(new IllegalArgumentException("bad")));
            h.run(API, TestTask.of("filtered", "x"), _ -> Decision.filtered("skip"));
            h.run(API, TestTask.of("cancelled", "x"), task -> {
                ((TestTask<String>) task).requestCancel();
                throw new InterruptedException();
            });
            assertThat(adaptive.limit(API)).hasValue(1);
            succeed(h, 1);
            assertThat(adaptive.limit(API)).hasValue(2);
        }
    }

    @Test
    void aTaskThatRanForTooLongFailsWithATimeout() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder().overloadWhen(e -> e instanceof TaskTimeoutException).build();
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic(API).start()) {
            h.claim(API, 4, 4);
            h.run(API, TestTask.of("slow", "x").withDeadline(Instant.now().minusSeconds(1)), _ -> {
                throw new InterruptedException();
            });
            assertThat(adaptive.limit(API)).hasValue(2);
        }
    }

    @Test
    void cutsByAFifthWhenMostTasksAreSlow() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder().targetLatency(Duration.ofSeconds(1)).build(nanos::get);
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic(API).start()) {
            h.claim(API, 10, 10);
            take(h, Duration.ofSeconds(2), 5);
            take(h, Duration.ofSeconds(1), 5); // half were slow, and the target itself is not
            assertThat(adaptive.limit(API)).isEmpty();

            take(h, Duration.ofMillis(10), 4);
            take(h, Duration.ofSeconds(2), 5);
            assertThat(adaptive.limit(API)).isEmpty();
            take(h, Duration.ofSeconds(2), 1);
            assertThat(adaptive.limit(API)).hasValue(8);

            // tasks that succeed too late don't raise it
            take(h, Duration.ofSeconds(2), 10);
            assertThat(adaptive.limit(API)).hasValue(6);
        }
    }

    @Test
    void aTopicThatIsSlowWithOneTaskIsNotCutFurther() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder().targetLatency(Duration.ofSeconds(1)).build(nanos::get);
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic(API).start()) {
            h.claim(API, 1, 1);
            take(h, Duration.ofSeconds(2), 40);
            assertThat(adaptive.limit(API)).isEmpty();
            assertThat(adaptive.cutCount()).isZero();
        }
    }

    @Test
    void aBatchCountsItsTasksAndIsOverloadedIfOneIs() {
        AdaptiveConcurrency adaptive = onIoErrors().build();
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic(API).start()) {
            List<Task<String>> batch = List.of(TestTask.of("a", "x").withId(1), TestTask.of("b", "x").withId(2),
                TestTask.of("c", "x").withId(3), TestTask.of("d", "x").withId(4));
            h.claim(API, 8, 8);
            h.runBatch(API, batch, _ -> Map.of(1L, Decision.success(), 2L, Decision.retry(new IOException("429")),
                3L, Decision.retry(new IOException("429"))));
            assertThat(adaptive.limit(API)).hasValue(4);

            h.runBatch(API, batch, _ -> Map.of(1L, Decision.success(), 2L, Decision.filtered("skip"), 3L, Decision.success()));
            assertThat(adaptive.limit(API)).hasValue(4); // 3 succeeded, of which one was left out of the map
            h.runBatch(API, batch, _ -> Map.of());
            assertThat(adaptive.limit(API)).hasValue(5);

            h.runBatch(API, batch, _ -> {
                throw new IOException("429");
            });
            assertThat(adaptive.limit(API)).hasValue(2);
        }
    }

    @Test
    void claimsUnderWayCountAndGiveBackWhatTheyDidNotGet() {
        AdaptiveConcurrency adaptive = onIoErrors().build();
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic(API).start()) {
            h.claim(API, 8, 8);
            h.run(API, TestTask.of("a", "x"), AdaptiveConcurrencyTest::overloaded);
            h.finishBatch(API, 8);

            ExtensionHarness.Claim claim = h.claim(API, 10, 1);
            assertThat(claim.allowed()).isEqualTo(4);
            assertThat(h.claim(API, 10, 10).claimed()).isEqualTo(3);
            assertThat(h.claim(API, 10, 10).deferred()).isTrue();

            h.clearWoken();
            h.finishBatch(API, 1);
            assertThat(h.woken()).containsExactly(API);
            h.finishBatch(API, 3);
            assertThat(h.woken()).containsExactly(API); // nobody waits any more
        }
    }

    @Test
    void aClaimThatGotNothingWakesNobody() {
        AdaptiveConcurrency adaptive = onIoErrors().build();
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic(API).start()) {
            h.claim(API, 2, 2);
            h.run(API, TestTask.of("a", "x"), AdaptiveConcurrencyTest::overloaded);
            assertThat(h.claim(API, 1, 1).deferred()).isTrue();
            ClaimGate gate = adaptive.claimGate(API, TopicOptions.defaults());
            gate.onBatchFinished(2);
            h.clearWoken();

            assertThat(gate.beforeClaim(1)).isEqualTo(ClaimGate.ClaimPermit.allow(1));
            assertThat(gate.beforeClaim(1)).isInstanceOf(ClaimGate.ClaimPermit.Defer.class);
            gate.afterClaim(1, 0);
            assertThat(h.woken()).isEmpty();
        }
    }

    @Test
    void eachTopicHasItsOwnLimitAndAStoppedNodeForgetsThem() {
        AdaptiveConcurrency adaptive = onIoErrors().build();
        try (ExtensionHarness h = ExtensionHarness.of(adaptive).topic(API).topic("other").start()) {
            h.claim(API, 8, 8);
            h.run(API, TestTask.of("a", "x"), AdaptiveConcurrencyTest::overloaded);
            assertThat(adaptive.limit(API)).hasValue(4);
            assertThat(adaptive.limit("other")).isEmpty();
        }
        assertThat(adaptive.limit(API)).isEmpty();
    }

    @Test
    void theBuilderWantsToKnowWhatAnOverloadIs() {
        assertThatThrownBy(() -> AdaptiveConcurrency.builder().build())
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("overloadWhen");
        assertThatThrownBy(() -> onIoErrors().min(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> onIoErrors().targetLatency(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
    }

    @VardeName("ac-payments")
    interface PaymentsTopic extends TopicSpec<String> {}

    @Nested
    class OnTheEngine {

        private final AtomicBoolean overloaded = new AtomicBoolean(true);
        private final CyclicBarrier allEight = new CyclicBarrier(8);
        private final CyclicBarrier four = new CyclicBarrier(4);
        private final AtomicInteger inside = new AtomicInteger();
        private final AtomicInteger most = new AtomicInteger();
        private final Map<String, Integer> paid = new ConcurrentHashMap<>();
        private final AdaptiveConcurrency adaptive = onIoErrors().build();

        private final class PaymentsHandler implements PaymentsTopic, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.concurrency(8)
                    .batchSize(1)
                    .pollInterval(Duration.ofMillis(20))
                    .retryPolicy(RetryPolicy.exponential(Duration.ofHours(1), Duration.ofHours(1)).attempts(10).withJitter(0.0));
            }

            @Override
            public Decision handle(Task<String> task) throws Exception {
                if (overloaded.get()) {
                    allEight.await(20, TimeUnit.SECONDS);
                    return Decision.retry(new IOException("429"));
                }
                most.accumulateAndGet(inside.incrementAndGet(), Math::max);
                try {
                    four.await(20, TimeUnit.SECONDS);
                } finally {
                    inside.decrementAndGet();
                }
                paid.merge(task.identifier(), 1, Integer::sum);
                return Decision.success();
            }
        }

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create().configure(b -> b.extension(adaptive).handler(new PaymentsHandler()));

        @Test
        void eightTasksThatFailTogetherHalveTheLimitOnceAndTheRestIsDoneAtThatPace() {
            for (int i = 0; i < 8; i++) {
                ext.varde().push(TaskDraft.of(PaymentsTopic.class, "pay-" + i, "x"));
            }
            ext.tester().awaitIdle(Duration.ofSeconds(20));
            assertThat(adaptive.limit(PaymentsTopic.class)).isEqualTo(OptionalInt.of(4));

            overloaded.set(false);
            VardeAdmin.TopicStats done = ext.tester().drain(PaymentsTopic.class, Duration.ofSeconds(30));

            assertThat(done).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));
            assertThat(paid).hasSize(8).allSatisfy((_, times) -> assertThat(times).isEqualTo(1));
            assertThat(most).hasValue(4);
        }
    }
}
