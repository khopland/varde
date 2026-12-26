package io.github.khopland.varde.junit;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Outcome and lineage assertions, {@code step}, {@code failNext}, {@code onClockMove} and lease loss. */
class VardeTesterAssertionsTest {

    @VardeName("assert-orders")
    interface OrdersTopic extends TopicHandler<String> {}

    @VardeName("assert-ship")
    interface ShipTopic extends TopicHandler<String> {}

    @VardeName("assert-flaky")
    interface FlakyTopic extends TopicHandler<String> {}

    private final List<String> handled = new CopyOnWriteArrayList<>();
    private final AtomicInteger flakyRuns = new AtomicInteger();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .handler(new OrdersTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.batchSize(2).concurrency(2).pollInterval(Duration.ofMillis(20))
                    .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(5)).attempts(1));
            }

            @Override
            public Decision handle(Task<String> task) {
                handled.add("orders:" + task.identifier());
                return switch (String.valueOf(task.payload())) {
                    case "skip" -> Decision.filtered("not shippable");
                    case "boom" -> throw new IllegalArgumentException("bad order " + task.identifier());
                    default -> {
                        task.push(ShipTopic.class, task.identifier(), task.payload());
                        yield Decision.success();
                    }
                };
            }
        })
        .handler(new ShipTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.batchSize(10).concurrency(10).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                handled.add("ship:" + task.identifier());
                return Decision.success();
            }
        })
        .handler(new FlakyTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.batchSize(1).pollInterval(Duration.ofMillis(20))
                    .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(10), Duration.ofSeconds(10)).attempts(3));
            }

            @Override
            public Decision handle(Task<String> task) {
                flakyRuns.incrementAndGet();
                return Decision.success();
            }
        }));

    private VardeTester tester() {
        return ext.tester();
    }

    @Test
    void outcomeAssertionsFindWhereEachTaskEndedUp() {
        ext.varde().pushAll(List.of(
            TaskDraft.of(OrdersTopic.class, "ok", "fine"),
            TaskDraft.of(OrdersTopic.class, "skipped", "skip"),
            TaskDraft.of(OrdersTopic.class, "broken", "boom")));

        tester().drain(OrdersTopic.class);

        tester().assertSucceeded(OrdersTopic.class, "ok");
        tester().assertFiltered(OrdersTopic.class, "skipped", "not shippable");
        tester().assertDeadLettered(OrdersTopic.class, "broken", e -> e.contains("IllegalArgumentException") && e.contains("bad order broken"));
        assertThat(tester().task(ShipTopic.class, "ok").state()).isEqualTo("ready");
        assertThat(tester().findTask(ShipTopic.class, "skipped")).isEmpty();

        assertThatThrownBy(() -> tester().assertSucceeded(OrdersTopic.class, "broken"))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("to be succeeded but it is dead_letter")
            .hasMessageContaining("bad order broken");
        assertThatThrownBy(() -> tester().assertFiltered(OrdersTopic.class, "skipped", "other reason"))
            .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> tester().assertDeadLettered(OrdersTopic.class, "broken", e -> e.contains("timeout")))
            .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> tester().task(OrdersTopic.class, "missing"))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("No task 'missing'");

        tester().assertNoDeadLetters(ShipTopic.class);
        assertThatThrownBy(() -> tester().assertNoDeadLetters())
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("assert-orders/broken");
    }

    @Test
    void lineageFollowsATaskTreeAcrossTopics() {
        PushResult root = ext.varde().push(TaskDraft.of(OrdersTopic.class, "o1", "fine"));
        tester().drain(OrdersTopic.class);

        List<VardeAdmin.TaskSummary> beforeShipping = tester().lineage(root.taskId());
        assertThat(beforeShipping).extracting(VardeAdmin.TaskSummary::topic, VardeAdmin.TaskSummary::state)
            .containsExactly(
                org.assertj.core.groups.Tuple.tuple(SpecResolver.topicName(OrdersTopic.class), "succeeded"),
                org.assertj.core.groups.Tuple.tuple(SpecResolver.topicName(ShipTopic.class), "ready"));
        assertThat(beforeShipping.get(1).parentId()).isEqualTo(root.taskId());
        assertThat(beforeShipping.get(1).rootId()).isEqualTo(root.taskId());

        tester().drain(ShipTopic.class);
        assertThat(tester().lineage(root.taskId())).extracting(VardeAdmin.TaskSummary::state)
            .containsExactly("succeeded", "succeeded");
    }

    @Test
    void stepRunsExactlyOneBatchAndLeavesTheRestQueued() {
        for (int i = 1; i <= 5; i++) {
            ext.varde().push(TaskDraft.of(OrdersTopic.class, "o" + i, "fine"));
        }

        assertThat(tester().step(OrdersTopic.class)).isEqualTo(2);
        assertThat(ext.varde().admin().topic(OrdersTopic.class).stats().ready()).isEqualTo(3);
        assertThat(ext.varde().admin().topic(ShipTopic.class).stats().ready()).isEqualTo(2);
        assertThat(handled).hasSize(2);

        assertThat(tester().step(OrdersTopic.class)).isEqualTo(2);
        assertThat(tester().step(OrdersTopic.class)).isEqualTo(1);
        assertThat(tester().step(OrdersTopic.class)).isZero();
        assertThat(handled).hasSize(5).allMatch(h -> h.startsWith("orders:"));

        assertThat(tester().step(ShipTopic.class)).isEqualTo(5);
        tester().assertSucceeded(ShipTopic.class, "o3");
    }

    @Test
    void failNextFailsExecutionsWithoutRunningTheHandler() {
        tester().failNext(FlakyTopic.class, 2, new IllegalStateException("downstream down"));
        ext.varde().push(TaskDraft.of(FlakyTopic.class, "f1", "x"));

        assertThat(tester().step(FlakyTopic.class)).isEqualTo(1);
        assertThat(flakyRuns).hasValue(0);
        assertThat(tester().task(FlakyTopic.class, "f1").state()).isEqualTo("scheduled");
        assertThat(tester().pendingInjectedFailures(FlakyTopic.class)).isEqualTo(1);

        tester().drain(FlakyTopic.class);

        VardeAdmin.TaskSummary done = tester().assertSucceeded(FlakyTopic.class, "f1");
        assertThat(done.failures()).isEqualTo(2);
        assertThat(flakyRuns).hasValue(1);
        assertThat(ext.varde().admin().attemptErrors(done.taskId()))
            .extracting(VardeAdmin.AttemptError::error)
            .allMatch(e -> e != null && e.contains("downstream down"));
    }

    @Test
    void failNextBeyondTheRetryBudgetDeadLetters() {
        tester().failNext(FlakyTopic.class, 5);
        ext.varde().push(TaskDraft.of(FlakyTopic.class, "f2", "x"));

        tester().drain(FlakyTopic.class);

        tester().assertDeadLettered(FlakyTopic.class, "f2", e -> e.contains("failNext"));
        assertThat(flakyRuns).hasValue(0);
        assertThat(tester().pendingInjectedFailures(FlakyTopic.class)).isEqualTo(2);

        tester().reset();
        assertThat(tester().pendingInjectedFailures(FlakyTopic.class)).isZero();
    }

    @Test
    void clockListenersRunOnEveryClockMove() {
        AtomicInteger moves = new AtomicInteger();
        tester().onClockMove(moves::incrementAndGet);

        tester().advanceClock(Duration.ofMinutes(5));
        assertThat(moves).hasValue(1);

        // drain jumps the clock past the retry backoff, which also notifies listeners
        tester().failNext(FlakyTopic.class, 1);
        ext.varde().push(TaskDraft.of(FlakyTopic.class, "f3", "x"));
        tester().drain(FlakyTopic.class);
        tester().assertSucceeded(FlakyTopic.class, "f3");
        assertThat(moves.get()).isGreaterThan(1);
    }

    @Test
    void simulateLeaseLossMakesTheNodeGoOnAsANewOne() {
        long node = ext.varde().health().nodeId();

        ext.simulateLeaseLoss();

        assertThat(ext.varde().isHealthy()).isTrue();
        assertThat(ext.varde().health().nodeId()).isPositive().isNotEqualTo(node);
    }

    @Test
    void testTaskExtendsDeadlinesFromItsOwnClock() {
        Instant fixed = Instant.parse("2030-01-01T00:00:00Z");
        TestTask<String> task = TestTask.of("t", "p")
            .withDeadline(fixed)
            .withClock(InstantSource.fixed(fixed));

        assertThat(task.extendDeadline(Duration.ofMinutes(5))).isEqualTo(fixed.plusSeconds(300));
        assertThat(task.extendDeadline(Duration.ofMinutes(1))).isEqualTo(fixed.plusSeconds(300));
        // copies keep the clock
        assertThat(task.withFailures(1).extendDeadline(Duration.ofMinutes(10))).isEqualTo(fixed.plusSeconds(600));
    }

    @Test
    void testTaskBindsBatchContextsAcrossCopies() {
        TestTask<String> task = TestTask.of(OrdersTopic.class, "o-1", "fine")
            .withContext(CharSequence.class, "bound")
            .withFailures(1);

        assertThat(task.context(CharSequence.class)).isEqualTo("bound");
        assertThat(task.findContext(Integer.class)).isEmpty();
        assertThatThrownBy(() -> task.context(Integer.class))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("BatchContext");
    }

    @VardeName("assert-nobody")
    interface NobodyTopic extends TopicSpec<String> {}

    @Test
    void drainSaysAtOnceThatNoNodeRunsTheTopic() {
        ext.varde().push(NobodyTopic.class, "n-1", "x");

        assertThatThrownBy(() -> ext.tester().drain(NobodyTopic.class, Duration.ofSeconds(5)))
            .isInstanceOf(AssertionError.class).hasMessageContaining("No running node handles topic assert-nobody");
    }
}
