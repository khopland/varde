package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Outcome and lineage assertions, {@code step}, {@code failNext}, {@code onClockMove} and lease loss. */
class VardeTesterAssertionsTest {

    static final TopicRef<String> ORDERS_TOPIC = TopicRef.of("assert-orders", String.class);
    interface OrdersTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return ORDERS_TOPIC; }
    }

    static final TopicRef<String> SHIP_TOPIC = TopicRef.of("assert-ship", String.class);
    interface ShipTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return SHIP_TOPIC; }
    }

    static final TopicRef<String> FLAKY_TOPIC = TopicRef.of("assert-flaky", String.class);
    interface FlakyTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return FLAKY_TOPIC; }
    }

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
                        task.push(SHIP_TOPIC, task.identifier(), task.payload());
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
            TaskDraft.of(ORDERS_TOPIC, "ok", "fine"),
            TaskDraft.of(ORDERS_TOPIC, "skipped", "skip"),
            TaskDraft.of(ORDERS_TOPIC, "broken", "boom")));

        tester().drain(ORDERS_TOPIC);

        tester().assertSucceeded(ORDERS_TOPIC, "ok");
        tester().assertFiltered(ORDERS_TOPIC, "skipped", "not shippable");
        tester().assertDeadLettered(ORDERS_TOPIC, "broken", e -> e.contains("IllegalArgumentException") && e.contains("bad order broken"));
        assertThat(tester().task(SHIP_TOPIC, "ok").state()).isEqualTo("ready");
        assertThat(tester().findTask(SHIP_TOPIC, "skipped")).isEmpty();

        assertThatThrownBy(() -> tester().assertSucceeded(ORDERS_TOPIC, "broken"))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("to be succeeded but it is dead_letter")
            .hasMessageContaining("bad order broken");
        assertThatThrownBy(() -> tester().assertFiltered(ORDERS_TOPIC, "skipped", "other reason"))
            .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> tester().assertDeadLettered(ORDERS_TOPIC, "broken", e -> e.contains("timeout")))
            .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> tester().task(ORDERS_TOPIC, "missing"))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("No task 'missing'");

        tester().assertNoDeadLetters(SHIP_TOPIC);
        assertThatThrownBy(() -> tester().assertNoDeadLetters())
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("assert-orders/broken");
    }

    @Test
    void lineageFollowsATaskTreeAcrossTopics() {
        PushResult root = ext.varde().push(TaskDraft.of(ORDERS_TOPIC, "o1", "fine"));
        tester().drain(ORDERS_TOPIC);

        List<VardeAdmin.TaskSummary> beforeShipping = tester().lineage(root.taskId());
        assertThat(beforeShipping).extracting(VardeAdmin.TaskSummary::topic, VardeAdmin.TaskSummary::state)
            .containsExactly(
                org.assertj.core.groups.Tuple.tuple(ORDERS_TOPIC.name(), "succeeded"),
                org.assertj.core.groups.Tuple.tuple(SHIP_TOPIC.name(), "ready"));
        assertThat(beforeShipping.get(1).parentId()).isEqualTo(root.taskId());
        assertThat(beforeShipping.get(1).rootId()).isEqualTo(root.taskId());

        tester().drain(SHIP_TOPIC);
        assertThat(tester().lineage(root.taskId())).extracting(VardeAdmin.TaskSummary::state)
            .containsExactly("succeeded", "succeeded");
    }

    @Test
    void stepRunsExactlyOneBatchAndLeavesTheRestQueued() {
        for (int i = 1; i <= 5; i++) {
            ext.varde().push(TaskDraft.of(ORDERS_TOPIC, "o" + i, "fine"));
        }

        assertThat(tester().step(ORDERS_TOPIC)).isEqualTo(2);
        assertThat(ext.varde().admin().topic(ORDERS_TOPIC).stats().ready()).isEqualTo(3);
        assertThat(ext.varde().admin().topic(SHIP_TOPIC).stats().ready()).isEqualTo(2);
        assertThat(handled).hasSize(2);

        assertThat(tester().step(ORDERS_TOPIC)).isEqualTo(2);
        assertThat(tester().step(ORDERS_TOPIC)).isEqualTo(1);
        assertThat(tester().step(ORDERS_TOPIC)).isZero();
        assertThat(handled).hasSize(5).allMatch(h -> h.startsWith("orders:"));

        assertThat(tester().step(SHIP_TOPIC)).isEqualTo(5);
        tester().assertSucceeded(SHIP_TOPIC, "o3");
    }

    @Test
    void failNextFailsExecutionsWithoutRunningTheHandler() {
        tester().failNext(FLAKY_TOPIC, 2, new IllegalStateException("downstream down"));
        ext.varde().push(TaskDraft.of(FLAKY_TOPIC, "f1", "x"));

        assertThat(tester().step(FLAKY_TOPIC)).isEqualTo(1);
        assertThat(flakyRuns).hasValue(0);
        assertThat(tester().task(FLAKY_TOPIC, "f1").state()).isEqualTo("scheduled");
        assertThat(tester().pendingInjectedFailures(FLAKY_TOPIC)).isEqualTo(1);

        tester().drain(FLAKY_TOPIC);

        VardeAdmin.TaskSummary done = tester().assertSucceeded(FLAKY_TOPIC, "f1");
        assertThat(done.failures()).isEqualTo(2);
        assertThat(flakyRuns).hasValue(1);
        assertThat(ext.varde().admin().attemptErrors(done.taskId()))
            .extracting(VardeAdmin.AttemptError::error)
            .allMatch(e -> e != null && e.contains("downstream down"));
    }

    @Test
    void failNextBeyondTheRetryBudgetDeadLetters() {
        tester().failNext(FLAKY_TOPIC, 5);
        ext.varde().push(TaskDraft.of(FLAKY_TOPIC, "f2", "x"));

        tester().drain(FLAKY_TOPIC);

        tester().assertDeadLettered(FLAKY_TOPIC, "f2", e -> e.contains("failNext"));
        assertThat(flakyRuns).hasValue(0);
        assertThat(tester().pendingInjectedFailures(FLAKY_TOPIC)).isEqualTo(2);

        tester().reset();
        assertThat(tester().pendingInjectedFailures(FLAKY_TOPIC)).isZero();
    }

    @Test
    void clockListenersRunOnEveryClockMove() {
        AtomicInteger moves = new AtomicInteger();
        tester().onClockMove(moves::incrementAndGet);

        tester().advanceClock(Duration.ofMinutes(5));
        assertThat(moves).hasValue(1);

        // drain jumps the clock past the retry backoff, which also notifies listeners
        tester().failNext(FLAKY_TOPIC, 1);
        ext.varde().push(TaskDraft.of(FLAKY_TOPIC, "f3", "x"));
        tester().drain(FLAKY_TOPIC);
        tester().assertSucceeded(FLAKY_TOPIC, "f3");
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
        TestTask<String> task = TestTask.of(ORDERS_TOPIC, "o-1", "fine")
            .withContext(CharSequence.class, "bound")
            .withFailures(1);

        assertThat(task.context(CharSequence.class)).isEqualTo("bound");
        assertThat(task.findContext(Integer.class)).isEmpty();
        assertThatThrownBy(() -> task.context(Integer.class))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("ClaimContext");
    }

    static final TopicRef<String> NOBODY_TOPIC = TopicRef.of("assert-nobody", String.class);

    @Test
    void drainSaysAtOnceThatNoNodeRunsTheTopic() {
        ext.varde().push(NOBODY_TOPIC, "n-1", "x");

        assertThatThrownBy(() -> ext.tester().drain(NOBODY_TOPIC, Duration.ofSeconds(5)))
            .isInstanceOf(AssertionError.class).hasMessageContaining("No running node handles topic assert-nobody");
    }
}
