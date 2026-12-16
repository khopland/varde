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
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Outcome and lineage assertions, {@code step}, {@code failNext}, {@code onClockMove} and lease loss. */
class VardeTesterAssertionsTest {

    private static final TopicRef<String> ORDERS = TopicRef.of("assert-orders", String.class);
    private static final TopicRef<String> SHIP = TopicRef.of("assert-ship", String.class);
    private static final TopicRef<String> FLAKY = TopicRef.of("assert-flaky", String.class);

    private final List<String> handled = new CopyOnWriteArrayList<>();
    private final AtomicInteger flakyRuns = new AtomicInteger();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .topic(ORDERS, TopicOptions.builder().batchSize(2).concurrency(2).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(5)).attempts(1))
            .build(), task -> {
                handled.add("orders:" + task.identifier());
                return switch (String.valueOf(task.payload())) {
                    case "skip" -> Decision.filtered("not shippable");
                    case "boom" -> throw new IllegalArgumentException("bad order " + task.identifier());
                    default -> {
                        task.push(SHIP, task.identifier(), task.payload());
                        yield Decision.success();
                    }
                };
            })
        .topic(SHIP, TopicOptions.builder().batchSize(10).concurrency(10).pollInterval(Duration.ofMillis(20)).build(), task -> {
            handled.add("ship:" + task.identifier());
            return Decision.success();
        })
        .topic(FLAKY, TopicOptions.builder().batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(10), Duration.ofSeconds(10)).attempts(3))
            .build(), task -> {
                flakyRuns.incrementAndGet();
                return Decision.success();
            }));

    private VardeTester tester() {
        return ext.tester();
    }

    @Test
    void outcomeAssertionsFindWhereEachTaskEndedUp() {
        ext.varde().pushAll(List.of(
            TaskDraft.of(ORDERS, "ok", "fine"),
            TaskDraft.of(ORDERS, "skipped", "skip"),
            TaskDraft.of(ORDERS, "broken", "boom")));

        tester().drain(ORDERS);

        tester().assertSucceeded(ORDERS, "ok");
        tester().assertFiltered(ORDERS, "skipped", "not shippable");
        tester().assertDeadLettered(ORDERS, "broken", e -> e.contains("IllegalArgumentException") && e.contains("bad order broken"));
        assertThat(tester().task(SHIP, "ok").state()).isEqualTo("ready");
        assertThat(tester().findTask(SHIP, "skipped")).isEmpty();

        assertThatThrownBy(() -> tester().assertSucceeded(ORDERS, "broken"))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("to be succeeded but it is dead_letter")
            .hasMessageContaining("bad order broken");
        assertThatThrownBy(() -> tester().assertFiltered(ORDERS, "skipped", "other reason"))
            .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> tester().assertDeadLettered(ORDERS, "broken", e -> e.contains("timeout")))
            .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> tester().task(ORDERS, "missing"))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("No task 'missing'");

        tester().assertNoDeadLetters(SHIP);
        assertThatThrownBy(() -> tester().assertNoDeadLetters())
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("assert-orders/broken");
    }

    @Test
    void lineageFollowsATaskTreeAcrossTopics() {
        PushResult root = ext.varde().push(TaskDraft.of(ORDERS, "o1", "fine"));
        tester().drain(ORDERS);

        List<VardeAdmin.TaskSummary> beforeShipping = tester().lineage(root.taskId());
        assertThat(beforeShipping).extracting(VardeAdmin.TaskSummary::topic, VardeAdmin.TaskSummary::state)
            .containsExactly(
                org.assertj.core.groups.Tuple.tuple(ORDERS.name(), "succeeded"),
                org.assertj.core.groups.Tuple.tuple(SHIP.name(), "ready"));
        assertThat(beforeShipping.get(1).parentId()).isEqualTo(root.taskId());
        assertThat(beforeShipping.get(1).rootId()).isEqualTo(root.taskId());

        tester().drain(SHIP);
        assertThat(tester().lineage(root.taskId())).extracting(VardeAdmin.TaskSummary::state)
            .containsExactly("succeeded", "succeeded");
    }

    @Test
    void stepRunsExactlyOneBatchAndLeavesTheRestQueued() {
        for (int i = 1; i <= 5; i++) {
            ext.varde().push(TaskDraft.of(ORDERS, "o" + i, "fine"));
        }

        assertThat(tester().step(ORDERS)).isEqualTo(2);
        assertThat(ext.varde().admin().stats(ORDERS).ready()).isEqualTo(3);
        assertThat(ext.varde().admin().stats(SHIP).ready()).isEqualTo(2);
        assertThat(handled).hasSize(2);

        assertThat(tester().step(ORDERS)).isEqualTo(2);
        assertThat(tester().step(ORDERS)).isEqualTo(1);
        assertThat(tester().step(ORDERS)).isZero();
        assertThat(handled).hasSize(5).allMatch(h -> h.startsWith("orders:"));

        assertThat(tester().step(SHIP)).isEqualTo(5);
        tester().assertSucceeded(SHIP, "o3");
    }

    @Test
    void failNextFailsExecutionsWithoutRunningTheHandler() {
        tester().failNext(FLAKY, 2, new IllegalStateException("downstream down"));
        ext.varde().push(TaskDraft.of(FLAKY, "f1", "x"));

        assertThat(tester().step(FLAKY)).isEqualTo(1);
        assertThat(flakyRuns).hasValue(0);
        assertThat(tester().task(FLAKY, "f1").state()).isEqualTo("scheduled");
        assertThat(tester().pendingInjectedFailures(FLAKY)).isEqualTo(1);

        tester().drain(FLAKY);

        VardeAdmin.TaskSummary done = tester().assertSucceeded(FLAKY, "f1");
        assertThat(done.failures()).isEqualTo(2);
        assertThat(flakyRuns).hasValue(1);
        assertThat(ext.varde().admin().attemptErrors(done.taskId()))
            .extracting(VardeAdmin.AttemptError::error)
            .allMatch(e -> e != null && e.contains("downstream down"));
    }

    @Test
    void failNextBeyondTheRetryBudgetDeadLetters() {
        tester().failNext(FLAKY, 5);
        ext.varde().push(TaskDraft.of(FLAKY, "f2", "x"));

        tester().drain(FLAKY);

        tester().assertDeadLettered(FLAKY, "f2", e -> e.contains("failNext"));
        assertThat(flakyRuns).hasValue(0);
        assertThat(tester().pendingInjectedFailures(FLAKY)).isEqualTo(2);

        tester().reset();
        assertThat(tester().pendingInjectedFailures(FLAKY)).isZero();
    }

    @Test
    void clockListenersRunOnEveryClockMove() {
        AtomicInteger moves = new AtomicInteger();
        tester().onClockMove(moves::incrementAndGet);

        tester().advanceClock(Duration.ofMinutes(5));
        assertThat(moves).hasValue(1);

        // drain jumps the clock past the retry backoff, which also notifies listeners
        tester().failNext(FLAKY, 1);
        ext.varde().push(TaskDraft.of(FLAKY, "f3", "x"));
        tester().drain(FLAKY);
        tester().assertSucceeded(FLAKY, "f3");
        assertThat(moves.get()).isGreaterThan(1);
    }

    @Test
    void simulateLeaseLossFencesTheNode() {
        assertThat(ext.varde().isHealthy()).isTrue();

        ext.simulateLeaseLoss();

        assertThat(ext.varde().isHealthy()).isFalse();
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
        TestTask<String> task = TestTask.of(ORDERS, "o-1", "fine")
            .withContext(CharSequence.class, "bound")
            .withFailures(1);

        assertThat(task.context(CharSequence.class)).isEqualTo("bound");
        assertThat(task.findContext(Integer.class)).isEmpty();
        assertThatThrownBy(() -> task.context(Integer.class))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("BatchContext");
    }
}
