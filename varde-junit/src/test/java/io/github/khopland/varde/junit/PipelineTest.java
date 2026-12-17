package io.github.khopland.varde.junit;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.BatchContext;
import io.github.khopland.varde.BatchSender;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Pipeline;
import io.github.khopland.varde.PipelineHandler;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.Stage;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicScope;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link Pipeline} steps on {@link TestTask}s, without a database. */
class PipelineTest {

    record Order(String customer, int cents) {}
    record Priced(Order order, String name) {}
    record Scored(Priced priced, int a, int b) {}

    private static final class Sender extends BatchSender<String> {
        final List<List<String>> sent = new ArrayList<>();

        @Override
        protected void send(List<String> messages) {
            sent.add(messages);
        }
    }

    private static TestTask<Order> task(long id, String customer, int cents) {
        return TestTask.of("order-" + id, new Order(customer, cents)).withId(id);
    }

    private static <T> Map<Long, Decision> run(PipelineHandler<T> handler, List<? extends Task<T>> tasks) {
        return Pipeline.of(handler).handle(new ArrayList<>(tasks));
    }

    private static Throwable retryCause(Decision decision) {
        assertThat(decision).isInstanceOf(Decision.Retry.class);
        return ((Decision.Retry) decision).cause();
    }

    @Test
    void valuesFlowThroughEveryStepAndStoppedTasksLeave() throws Exception {
        List<Set<String>> lookups = new ArrayList<>();
        List<String> finished = new ArrayList<>();
        Sender sender = new Sender();

        PipelineHandler<Order> handler = start -> start
            .check((_, order) -> order.cents() > 0 ? Decision.success() : Decision.filtered("empty order"))
            .fetchAll(Order::customer, keys -> {
                lookups.add(Set.copyOf(keys));
                return Map.of("ada", "Ada", "bo", "Bo");
            }, Priced::new, Decision.filtered("no customer"))
            .parallel((_, p) -> p.order().cents(), (_, p) -> p.name().length(), Scored::new)
            .batch(items -> items.stream().map(i -> i.value().priced().name() + ":" + (i.value().a() + i.value().b())).toList())
            .sendAtEnd(Sender.class, (task, text) -> task.id() == 5 ? null : task.id() + "=" + text)
            .then((_, text) -> text.toUpperCase(Locale.ROOT))
            .finish((task, text) -> {
                finished.add(text);
                return task.id() == 4 ? Decision.later(Duration.ofMinutes(1)) : Decision.success("done");
            });
        List<TestTask<Order>> tasks = List.of(
            task(1, "ada", 10).withContext(Sender.class, sender), task(2, "ada", 0), task(3, "nobody", 10),
            task(4, "bo", 20).withContext(Sender.class, sender), task(5, "ada", 30));

        Map<Long, Decision> decisions = run(handler, tasks);

        assertThat(decisions).containsExactly(
            Map.entry(1L, Decision.success("done")),
            Map.entry(2L, Decision.filtered("empty order")),
            Map.entry(3L, Decision.filtered("no customer")),
            Map.entry(4L, Decision.later(Duration.ofMinutes(1))),
            Map.entry(5L, Decision.success("done")));
        assertThat(lookups).containsExactly(Set.of("ada", "nobody", "bo"));
        assertThat(finished).containsExactly("ADA:13", "BO:22", "ADA:33");
        assertThat(sender.sent).isEmpty();
        // Task 4 staged a message but ended as "later", so only task 1's goes out
        assertThat(sender.apply(tasks, decisions)).isEmpty();
        assertThat(sender.sent).containsExactly(List.of("1=Ada:13"));
    }

    @Test
    void aFailureInATaskStepRetriesOnlyThatTask() {
        IllegalStateException boom = new IllegalStateException("boom");
        AssertionError error = new AssertionError("not fatal");
        Map<Long, Decision> decisions = run(start -> start
            .then((task, order) -> {
                if (task.id() == 1) {
                    throw boom;
                }
                if (task.id() == 2) {
                    throw error;
                }
                return order.cents();
            })
            .<Integer, Integer, Integer>parallel((task, cents) -> {
                if (task.id() == 3) {
                    throw boom;
                }
                return cents;
            }, (_, cents) -> cents, (_, a, b) -> a + b)
            .finish((_, _) -> Decision.success()),
            List.of(task(1, "a", 1), task(2, "a", 1), task(3, "a", 1), task(4, "a", 1)));

        assertThat(retryCause(decisions.get(1L))).isSameAs(boom);
        assertThat(retryCause(decisions.get(2L))).isSameAs(error);
        assertThat(retryCause(decisions.get(3L))).isSameAs(boom);
        assertThat(decisions.get(4L)).isEqualTo(Decision.success());
    }

    @Test
    void aFailureInABatchStepRetriesEveryActiveTaskButKeepsEarlierDecisions() {
        IllegalStateException down = new IllegalStateException("down");
        List<TestTask<Order>> tasks = List.of(task(1, "a", 0), task(2, "a", 1), task(3, "b", 1));

        Map<Long, Decision> lookup = run(start -> start
            .check((_, o) -> o.cents() > 0 ? Decision.success() : Decision.filtered("empty"))
            .<String, String, Priced>fetchAll(Order::customer, _ -> {
                throw down;
            }, Priced::new, Decision.filtered("missing"))
            .finish((_, _) -> Decision.success()), tasks);
        assertThat(lookup.get(1L)).isEqualTo(Decision.filtered("empty"));
        assertThat(retryCause(lookup.get(2L))).isSameAs(down);
        assertThat(retryCause(lookup.get(3L))).isSameAs(down);

        Map<Long, Decision> shortResult = run(start -> start
            .batch(_ -> List.of("only one"))
            .finish((_, _) -> Decision.success()), tasks);
        assertThat(shortResult.values()).allSatisfy(d ->
            assertThat(retryCause(d)).hasMessageContaining("1 results for 3 tasks"));
    }

    @Test
    void batchAndLookupAreNotCalledWhenNoTaskIsLeft() {
        AtomicBoolean called = new AtomicBoolean();
        Map<Long, Decision> decisions = run(start -> start
            .check((_, _) -> Decision.filtered("no"))
            .<String, String, Priced>fetchAll(Order::customer, _ -> {
                called.set(true);
                return Map.of();
            }, Priced::new, Decision.filtered("missing"))
            .batch(items -> {
                called.set(true);
                return items;
            })
            .finish((_, _) -> Decision.success()), List.of(task(1, "a", 1)));
        assertThat(decisions).containsExactly(Map.entry(1L, Decision.filtered("no")));
        assertThat(called).isFalse();
    }

    @Test
    void parallelRunsBothCallsAtOnceInsideTheTasksScope() {
        CountDownLatch both = new CountDownLatch(2);
        List<Long> scoped = new CopyOnWriteArrayList<>();
        Stage.Step<Order, Order, Boolean> call = (_, _) -> {
            scoped.add(TopicScope.requireCurrent().id());
            both.countDown();
            return both.await(10, TimeUnit.SECONDS);
        };
        Map<Long, Decision> decisions = run(start -> start
            .parallel(call, call, (_, a, b) -> a && b)
            .finish((_, ok) -> ok ? Decision.success() : Decision.filtered("not parallel")),
            List.of(task(7, "a", 1)));
        assertThat(decisions).containsExactly(Map.entry(7L, Decision.success()));
        assertThat(scoped).containsExactly(7L, 7L);
    }

    @Test
    void aCancelledTaskLeavesBeforeItsNextStep() {
        List<Long> finished = new ArrayList<>();
        List<TestTask<Order>> tasks = List.of(task(1, "a", 1), task(2, "a", 1));
        Map<Long, Decision> decisions = run(start -> start
            .then((_, order) -> {
                tasks.getFirst().requestCancel();
                return order;
            })
            .finish((task, _) -> {
                finished.add(task.id());
                return Decision.success();
            }), tasks);
        assertThat(decisions.get(1L)).isEqualTo(Decision.cancelled());
        assertThat(decisions.get(2L)).isEqualTo(Decision.success());
        assertThat(finished).containsExactly(2L);
    }

    @Test
    void anInterruptKeepsFinishedDecisionsAndRetriesTheRest() {
        try {
            Map<Long, Decision> decisions = run(start -> start.finish((task, _) -> {
                if (task.id() == 2) {
                    Thread.currentThread().interrupt();
                    throw new UncheckedIOException(new IOException("closed by interrupt"));
                }
                return Decision.success();
            }), List.of(task(1, "a", 1), task(2, "a", 1), task(3, "a", 1)));
            assertThat(decisions.get(1L)).isEqualTo(Decision.success());
            assertThat(retryCause(decisions.get(2L))).isInstanceOf(InterruptedException.class).hasRootCauseMessage("closed by interrupt");
            assertThat(retryCause(decisions.get(3L))).isInstanceOf(InterruptedException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void senderSendsOnlyWhatSuccessfulTasksStagedAndRetriesThemWhenItFails() throws Exception {
        List<TestTask<Order>> tasks = List.of(task(1, "a", 1), task(2, "a", 1), task(3, "a", 1));
        Map<Long, Decision> decisions = new HashMap<>(Map.of(
            1L, Decision.success(), 2L, Decision.filtered("no"), 3L, Decision.success()));

        Sender sender = new Sender();
        sender.add(tasks.get(1), "two");
        assertThat(sender.apply(tasks, decisions)).isEmpty();
        assertThat(sender.sent).isEmpty();
        sender.add(tasks.get(0), "one");
        sender.add(tasks.get(0), "one again");
        assertThat(sender.apply(tasks, decisions)).isEmpty();
        assertThat(sender.sent).containsExactly(List.of("one", "one again"));

        IllegalStateException down = new IllegalStateException("down");
        BatchSender<String> failing = new BatchSender<>() {
            @Override
            protected void send(List<String> messages) {
                throw down;
            }
        };
        failing.add(tasks.get(0), "one");
        // Task 3 sent nothing, so a failed send is not its problem
        assertThat(((BatchContext) failing).apply(tasks, decisions))
            .containsExactly(Map.entry(1L, Decision.retry(down)));
    }

    static class NightlyOrdersPipelineHandler implements PipelineHandler<Order> {
        @Override
        public Pipeline<Order> pipeline(Stage<Order, Order> start) {
            return start.finish((_, _) -> Decision.success());
        }
    }

    @Test
    void nameAndPayloadTypeComeFromTheHandlerClass() {
        assertThat(SpecResolver.topicName(NightlyOrdersPipelineHandler.class)).isEqualTo("nightly-orders");
        assertThat(SpecResolver.resolveTopic(NightlyOrdersPipelineHandler.class).payloadType().type()).isEqualTo(Order.class);
        assertThatThrownBy(() -> SpecResolver.resolveTopicRaw(PipelineHandler.class))
            .hasMessageContaining("SPI base interface PipelineHandler");
    }
}
