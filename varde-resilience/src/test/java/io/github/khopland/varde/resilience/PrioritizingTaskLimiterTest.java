package io.github.khopland.varde.resilience;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.junit.ExtensionHarness;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PrioritizingTaskLimiterTest {

    @VardeName("soknad")
    interface SoknadTopic extends TopicSpec<String> {}

    @VardeName("hovedkjoring")
    interface HovedkjoringTopic extends TopicSpec<String> {}

    @VardeName("rapporter")
    interface RapporterTopic extends TopicSpec<String> {}

    @Test
    void capsSharedPermitsRefundsUnusedAndReleasesSplitBatches() {
        PrioritizingTaskLimiter limiter = PrioritizingTaskLimiter.builder(6)
            .priority(SoknadTopic.class, 10)
            .priority(HovedkjoringTopic.class, 0)
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(limiter)
            .topic("soknad")
            .topic("hovedkjoring")
            .start()) {

            // Partial claim refunds unused permits immediately (requested 5, only 2 ready -> 2 held)
            ExtensionHarness.Claim c1 = h.claim("hovedkjoring", 5, 2);
            assertThat(c1.allowed()).isEqualTo(5);
            assertThat(c1.claimed()).isEqualTo(2);
            assertThat(limiter.inUsePermits()).isEqualTo(2);
            assertThat(limiter.inUsePermits(HovedkjoringTopic.class)).isEqualTo(2);
            assertThat(limiter.availablePermits()).isEqualTo(4);

            // Second topic gets remaining 4 permits
            ExtensionHarness.Claim c2 = h.claim("soknad", 10, 10);
            assertThat(c2.claimed()).isEqualTo(4);
            assertThat(limiter.inUsePermits()).isEqualTo(6);
            assertThat(limiter.availablePermits()).isZero();

            // Pool full -> defers
            ExtensionHarness.Claim c3 = h.claim("hovedkjoring", 2, 2);
            assertThat(c3.deferred()).isTrue();

            // Split batch finishes (1 + 3 = 4); each release wakes waiting hovedkjoring
            h.finishBatch("soknad", 1);
            assertThat(limiter.inUsePermits(SoknadTopic.class)).isEqualTo(3);
            assertThat(h.woken()).containsExactly("hovedkjoring");
            h.finishBatch("soknad", 3);
            assertThat(limiter.inUsePermits(SoknadTopic.class)).isZero();
            assertThat(limiter.availablePermits()).isEqualTo(4);
            assertThat(h.woken()).containsExactly("hovedkjoring", "hovedkjoring");

            h.finishBatch("hovedkjoring", 2);
            assertThat(limiter.inUsePermits()).isZero();
        }
    }

    @Test
    void handsFreedPermitsToHigherPriorityWaiterAndBlocksLowPriorityPrefetchStealing() {
        PrioritizingTaskLimiter limiter = PrioritizingTaskLimiter.builder(4)
            .priority("soknad", 10)
            .priority("hovedkjoring", 0)
            .deferDelay(Duration.ofMillis(100))
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(limiter)
            .topic("soknad")
            .topic("hovedkjoring")
            .start()) {

            // Batch topic fills the pool
            assertThat(h.claim("hovedkjoring", 4, 4).claimed()).isEqualTo(4);

            // Interactive topic arrives and defers
            assertThat(h.claim("soknad", 2, 2).deferred()).isTrue();

            // Batch topic finishes 2 tasks -> wakes soknad
            h.finishBatch("hovedkjoring", 2);
            assertThat(h.woken()).containsExactly("soknad");

            // Batch topic immediately tries to prefetch before soknad runs -> blocked!
            assertThat(h.claim("hovedkjoring", 2, 2).deferred()).isTrue();

            // Interactive topic claims the 2 freed permits
            assertThat(h.claim("soknad", 2, 2).claimed()).isEqualTo(2);
            assertThat(limiter.inUsePermits("soknad")).isEqualTo(2);
            assertThat(limiter.inUsePermits("hovedkjoring")).isEqualTo(2);
        }
    }

    @Test
    void wakesWaitersInPriorityOrderAndFallsThroughOnEmptyHighPriorityClaim() {
        PrioritizingTaskLimiter limiter = PrioritizingTaskLimiter.builder(4)
            .priority("high", 10)
            .priority("med", 5)
            .priority("low", 0)
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(limiter)
            .topic("high")
            .topic("med")
            .topic("low")
            .start()) {

            assertThat(h.claim("low", 4, 4).claimed()).isEqualTo(4);

            // Waiters register out of priority order
            assertThat(h.claim("med", 2, 2).deferred()).isTrue();
            assertThat(h.claim("high", 2, 2).deferred()).isTrue();

            // Free 2 permits -> only high is woken (its demand covers both freed permits)
            h.finishBatch("low", 2);
            assertThat(h.woken()).containsExactly("high");
            h.clearWoken();

            // Suppose high's queue is actually empty when it queries Postgres -> refunds 2 and wakes med!
            ExtensionHarness.Claim emptyHigh = h.claim("high", 2, 0);
            assertThat(emptyHigh.claimed()).isZero();
            assertThat(limiter.availablePermits()).isEqualTo(2);
            assertThat(h.woken()).containsExactly("med");

            assertThat(h.claim("med", 2, 2).claimed()).isEqualTo(2);
        }
    }

    @Test
    void reservationsKeepCapacityFreeForInteractiveTopicsEvenUnderBackfillSaturation() {
        PrioritizingTaskLimiter limiter = PrioritizingTaskLimiter.builder(10)
            .priority(SoknadTopic.class, 10)
            .priority(RapporterTopic.class, 5)
            .priority(HovedkjoringTopic.class, 0)
            .reserve(10, 4) // 4 permits always available for priority >= 10 (prio < 10 capped at 6)
            .reserve(5, 6)  // 6 permits always available for priority >= 5 (prio < 5 capped at 4)
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(limiter)
            .topic("soknad")
            .topic("rapporter")
            .topic("hovedkjoring")
            .start()) {

            // Batch topic (prio 0) can take at most 4 (capped by reserve(5, 6))
            assertThat(h.claim("hovedkjoring", 10, 10).claimed()).isEqualTo(4);
            assertThat(h.claim("hovedkjoring", 1, 1).deferred()).isTrue();

            // Mid-priority topic (prio 5) can take 2 more (combined prio < 10 capped at 6)
            assertThat(h.claim("rapporter", 10, 10).claimed()).isEqualTo(2);
            assertThat(h.claim("rapporter", 1, 1).deferred()).isTrue();

            // Interactive topic (prio 10) still gets its 4 reserved slots immediately with zero wait
            assertThat(h.claim("soknad", 10, 10).claimed()).isEqualTo(4);
            assertThat(limiter.inUsePermits()).isEqualTo(10);

            // When interactive topic holds 3 slots and batch holds 0, batch can still use its full 4 slots
            h.finishBatch("hovedkjoring", 4);
            h.finishBatch("rapporter", 2);
            h.finishBatch("soknad", 1);
            assertThat(limiter.inUsePermits("soknad")).isEqualTo(3);
            assertThat(h.claim("hovedkjoring", 10, 10).claimed()).isEqualTo(4);
        }
    }

    @Test
    void expiredWaiterDemandDoesNotStarveLowerPriorityTopics() {
        PrioritizingTaskLimiter limiter = PrioritizingTaskLimiter.builder(2)
            .priority("high", 10)
            .priority("low", 0)
            .deferDelay(Duration.ofMillis(100))
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(limiter)
            .topic("high")
            .topic("low")
            .start()) {

            assertThat(h.claim("low", 2, 2).claimed()).isEqualTo(2);
            assertThat(h.claim("high", 2, 2).deferred()).isTrue();

            h.finishBatch("low", 2);
            // Immediately after release, low defers to waiting high
            assertThat(h.claim("low", 2, 2).deferred()).isTrue();

            // High never returns (e.g. paused); after waiter TTL (2 * deferDelay = 200ms), low claims freely
            h.advanceClock(Duration.ofMillis(200));
            assertThat(h.claim("low", 2, 2).claimed()).isEqualTo(2);
        }
    }

    @Test
    void topicsWithTheSamePriorityTakeTurns() {
        PrioritizingTaskLimiter limiter = PrioritizingTaskLimiter.builder(4).build();
        try (ExtensionHarness h = ExtensionHarness.of(limiter).topic("a").topic("b").start()) {
            assertThat(h.claim("a", 4, 4).claimed()).isEqualTo(4);
            assertThat(h.claim("b", 4, 4).deferred()).isTrue();

            // Whoever holds the fewest goes first, so a topic can't take back at once what it let go of
            h.finishBatch("a", 1);
            assertThat(h.woken()).containsExactly("b");
            assertThat(h.claim("a", 1, 1).deferred()).isTrue();
            assertThat(h.claim("b", 4, 4).claimed()).isEqualTo(1);

            // With as many each, the one that has waited the longest
            h.finishBatch("a", 3);
            h.finishBatch("b", 1);
            assertThat(h.claim("b", 4, 4).claimed()).as("all but the one that a waits for").isEqualTo(3);
            assertThat(h.claim("a", 1, 1).claimed()).isEqualTo(1);
        }
    }

    @Test
    void aWorkerThatGetsPermitsLeavesTheOthersOfItsTopicWaiting() throws Exception {
        PrioritizingTaskLimiter limiter = PrioritizingTaskLimiter.builder(2).priority("high", 10).build();
        try (ExtensionHarness h = ExtensionHarness.of(limiter).topic("high").topic("low").start()) {
            assertThat(h.claim("low", 2, 2).claimed()).isEqualTo(2);
            assertThat(h.claim("high", 1, 1).deferred()).isTrue();
            Thread.ofVirtual().start(() -> h.claim("high", 1, 1)).join();
            assertThat(limiter.waitingTopicCount()).isEqualTo(1);
            assertThat(h.diagnostics().get("prioritizing-task-limiter")).containsEntry("waiting", "high(p=10, demand=2)");

            h.finishBatch("low", 1);
            assertThat(h.claim("high", 1, 1).claimed()).isEqualTo(1);
            h.finishBatch("low", 1);
            assertThat(h.claim("low", 1, 1).deferred()).as("the other worker's turn").isTrue();
        }
    }

    @Test
    void wakesTheNextTopicWhenTheFirstTakesLessThanIsFree() {
        PrioritizingTaskLimiter limiter = PrioritizingTaskLimiter.builder(4).priority("high", 10).build();
        try (ExtensionHarness h = ExtensionHarness.of(limiter).topic("high").topic("low").topic("other").start()) {
            assertThat(h.claim("other", 4, 4).claimed()).isEqualTo(4);
            assertThat(h.claim("high", 4, 4).deferred()).isTrue();
            assertThat(h.claim("low", 4, 4).deferred()).isTrue();
            h.finishBatch("other", 4);
            assertThat(h.woken()).containsExactly("high");
            h.clearWoken();

            assertThat(h.claim("high", 1, 1).claimed()).isEqualTo(1);
            assertThat(h.woken()).containsExactly("low");
            assertThat(h.claim("low", 4, 4).claimed()).isEqualTo(3);
        }
    }

    @Test
    void scopesTopicsExposesDiagnosticsAndValidatesBuilderArguments() {
        PrioritizingTaskLimiter scoped = PrioritizingTaskLimiter.builder(4)
            .name("worker-pool")
            .topics(SoknadTopic.class, HovedkjoringTopic.class)
            .priority(SoknadTopic.class, 10)
            .reserve(10, 1)
            .build();

        TopicOptions opts = TopicOptions.builder().build();
        assertThat(scoped.appliesTo("soknad", opts)).isTrue();
        assertThat(scoped.appliesTo("hovedkjoring", opts)).isTrue();
        assertThat(scoped.appliesTo("rapporter", opts)).isFalse();
        assertThat(scoped.priority(SoknadTopic.class)).isEqualTo(10);
        assertThat(scoped.priority(HovedkjoringTopic.class)).isZero();

        try (ExtensionHarness h = ExtensionHarness.of(scoped)
            .topic("soknad")
            .topic("hovedkjoring")
            .start()) {
            h.claim("hovedkjoring", 3, 3);
            h.claim("hovedkjoring", 1, 1); // deferred by reserve
            assertThat(h.diagnostics().get("worker-pool"))
                .containsEntry("permits", "3/4 in use (1 available)")
                .containsEntry("reservations", "priority>=10:1")
                .containsEntry("topic.hovedkjoring", "3 in use (priority=0)")
                .containsKey("waiting");
        }

        assertThatThrownBy(() -> PrioritizingTaskLimiter.builder(0))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PrioritizingTaskLimiter.builder(4).reserve(10, 0))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PrioritizingTaskLimiter.builder(4).reserve(10, 4))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PrioritizingTaskLimiter.builder(4).deferDelay(Duration.ZERO))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PrioritizingTaskLimiter.builder(4).name("  "))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PrioritizingTaskLimiter.builder(4).topicNames())
            .isInstanceOf(IllegalArgumentException.class);
    }

    /** Two topics with the default priority and more work than the pool has room for: neither may keep the other out. */
    @Nested
    class EqualTopicsOnTheEngine {

        private final AtomicInteger first = new AtomicInteger();
        private final AtomicInteger second = new AtomicInteger();

        @VardeName("lim-first")
        final class FirstHandler implements TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.concurrency(4).batchSize(4);
            }

            @Override
            public Decision handle(Task<String> task) {
                first.incrementAndGet();
                return Decision.success();
            }
        }

        @VardeName("lim-second")
        final class SecondHandler implements TopicHandler<String> {
            private final CountDownLatch done = new CountDownLatch(20);

            @Override
            public void configure(TopicOptions.Builder options) {
                options.concurrency(4).batchSize(4);
            }

            @Override
            public Decision handle(Task<String> task) {
                second.incrementAndGet();
                done.countDown();
                return Decision.success();
            }
        }

        private final SecondHandler secondHandler = new SecondHandler();

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create()
            .configure(b -> b
                .extension(PrioritizingTaskLimiter.builder(4).build())
                .handler(new FirstHandler())
                .handler(secondHandler));

        @Test
        void bothMakeProgress() throws InterruptedException {
            int backlog = 4_000;
            ext.varde().pushAll(IntStream.range(0, backlog).mapToObj(i -> TaskDraft.of(FirstHandler.class, "a" + i, "x")).toList());
            ext.varde().pushAll(IntStream.range(0, 20).mapToObj(i -> TaskDraft.of(SecondHandler.class, "b" + i, "x")).toList());

            assertThat(secondHandler.done.await(20, TimeUnit.SECONDS)).isTrue();
            assertThat(second.get()).isEqualTo(20);
            assertThat(first.get()).as("the second topic did not have to wait for the whole backlog").isLessThan(backlog);
        }
    }

    @Nested
    class EngineIntegration {

        private final AtomicInteger activeTotal = new AtomicInteger();
        private final AtomicInteger maxObservedActive = new AtomicInteger();
        private final CountDownLatch backfillRunning = new CountDownLatch(2);
        private final CountDownLatch releaseBackfill = new CountDownLatch(1);
        private final CountDownLatch interactiveDone = new CountDownLatch(4);
        private final List<String> interactiveCompleted = new CopyOnWriteArrayList<>();

        private final PrioritizingTaskLimiter limiter = PrioritizingTaskLimiter.builder(4)
            .priority(InteractiveHandler.class, 10)
            .priority(BackfillHandler.class, 0)
            .reserve(10, 2)
            .build();

        @VardeName("soknad-live")
        final class InteractiveHandler implements TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.concurrency(4).batchSize(1).pollInterval(Duration.ofSeconds(10));
            }

            @Override
            public Decision handle(Task<String> task) {
                int current = activeTotal.incrementAndGet();
                maxObservedActive.accumulateAndGet(current, Math::max);
                try {
                    interactiveCompleted.add(task.payload());
                    interactiveDone.countDown();
                    return Decision.success();
                } finally {
                    activeTotal.decrementAndGet();
                }
            }
        }

        @VardeName("hovedkjoring-live")
        final class BackfillHandler implements TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.concurrency(4).batchSize(1).pollInterval(Duration.ofSeconds(10));
            }

            @Override
            public Decision handle(Task<String> task) throws InterruptedException {
                int current = activeTotal.incrementAndGet();
                maxObservedActive.accumulateAndGet(current, Math::max);
                try {
                    backfillRunning.countDown();
                    assertThat(releaseBackfill.await(15, TimeUnit.SECONDS)).isTrue();
                    return Decision.success();
                } finally {
                    activeTotal.decrementAndGet();
                }
            }
        }

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create()
            .configure(b -> b
                .extension(limiter)
                .handler(new InteractiveHandler())
                .handler(new BackfillHandler()));

        @Test
        void interactiveTopicCompletesWhileBackfillSaturatesItsShareAndTotalNeverExceedsMaxPermits()
            throws InterruptedException {
            // Flood backfill with 6 tasks; reserve(10, 2) caps it to 2 concurrent tasks
            for (int i = 0; i < 6; i++) {
                ext.varde().push(TaskDraft.of(BackfillHandler.class, "bf-" + i, "bf-" + i));
            }
            assertThat(backfillRunning.await(10, TimeUnit.SECONDS)).isTrue();

            // Push 4 interactive tasks while backfill is stuck; they finish immediately using reserved permits
            for (int i = 0; i < 4; i++) {
                ext.varde().push(TaskDraft.of(InteractiveHandler.class, "req-" + i, "req-" + i));
            }
            assertThat(interactiveDone.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(interactiveCompleted).hasSize(4);

            // Release backfill and wait for all remaining backfill tasks to drain cleanly
            releaseBackfill.countDown();
            ext.tester().awaitIdle(Duration.ofSeconds(15));

            assertThat(ext.varde().admin().topic(BackfillHandler.class).stats().ready()).isZero();
            assertThat(ext.varde().admin().topic(BackfillHandler.class).stats().active()).isZero();
            assertThat(maxObservedActive.get()).isLessThanOrEqualTo(4);
            assertThat(ext.varde().health().extensionDiagnostics()).containsKey("prioritizing-task-limiter");

            // Stop all worker slots so no idle claim attempt is mid-flight, then assert zero leaked permits
            ext.varde().close();
            assertThat(limiter.inUsePermits()).isZero();
        }
    }
}
