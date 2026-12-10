package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.steps.BatchStep;
import io.github.khopland.varde.steps.EachStep;
import io.github.khopland.varde.steps.Mode;
import io.github.khopland.varde.steps.Pipeline;
import io.github.khopland.varde.steps.Supplement;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link Pipeline} and {@link Supplement} on {@link TestTask}s: no database. */
class PipelineTest {

    record Order(String customerId) {}

    record Customer(String id, boolean active) {}

    /** One fetch for the whole batch; each task's customer goes in the supplement. */
    private static BatchStep<Order> fetchCustomers(Map<String, Customer> directory, AtomicInteger fetches) {
        return (tasks, s) -> {
            fetches.incrementAndGet();
            for (Task<Order> task : tasks) {
                Customer customer = directory.get(task.payload().customerId());
                if (customer != null) {
                    s.register(Customer.class, task, customer);
                }
            }
            return Map.of();
        };
    }

    private static final EachStep<Order> REQUIRE_ACTIVE = (task, s) -> s.probe(Customer.class, task)
        .map(c -> c.active() ? Decision.success() : Decision.filtered("customer inactive"))
        .orElseGet(() -> Decision.filtered("no customer"));

    @Test
    void batchStepFetchesOnceAndEachStepReadsWhatItFetched() throws Exception {
        AtomicInteger fetches = new AtomicInteger();
        List<String> shipped = new CopyOnWriteArrayList<>();
        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .withBatch(fetchCustomers(Map.of("c1", new Customer("c1", true), "c2", new Customer("c2", false)), fetches))
            .withEach(REQUIRE_ACTIVE)
            .withEach((task, s) -> {
                shipped.add(s.require(Customer.class, task).id());
                return Decision.success();
            })
            .build();

        var active = TestTask.of("o1", new Order("c1"));
        var inactive = TestTask.of("o2", new Order("c2"));
        var unknown = TestTask.of("o3", new Order("c3"));
        Pipeline.Result result = pipeline.run(List.of(active, inactive, unknown));

        assertThat(fetches).hasValue(1);
        assertThat(result.decision(active)).isEqualTo(Decision.success());
        assertThat(result.decision(inactive)).isEqualTo(Decision.filtered("customer inactive"));
        assertThat(result.decision(unknown)).isEqualTo(Decision.filtered("no customer"));
        assertThat(shipped).containsExactly("c1");
        assertThat(result.decisions().keySet()).containsExactly(active.id(), inactive.id(), unknown.id());
    }

    @Test
    void aStepIsTestedOnItsOwnWithASeededSupplement() throws Exception {
        var task = TestTask.of("o1", new Order("c1"));
        Supplement s = new Supplement();
        s.register(Customer.class, task, new Customer("c1", false));

        assertThat(REQUIRE_ACTIVE.apply(task, s)).isEqualTo(Decision.filtered("customer inactive"));
    }

    @Test
    void parallelBranchesSeeTheSameTasksAndTheMostSevereDecisionWins() throws Exception {
        var a = TestTask.of("a", new Order("c1"));
        var b = TestTask.of("b", new Order("c1"));
        var c = TestTask.of("c", new Order("c1"));
        List<String> afterFork = new CopyOnWriteArrayList<>();
        CountDownLatch bothBranchesStarted = new CountDownLatch(2);

        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .parallel(p -> p
                .withBatch((tasks, s) -> {
                    bothBranchesStarted.countDown();
                    assertThat(bothBranchesStarted.await(5, TimeUnit.SECONDS)).isTrue();
                    return Map.of(b.id(), Decision.filtered("skip b"));
                })
                .branch(chain -> chain
                    .withBatch((tasks, s) -> {
                        bothBranchesStarted.countDown();
                        assertThat(bothBranchesStarted.await(5, TimeUnit.SECONDS)).isTrue();
                        return Map.of();
                    })
                    .withEach((task, s) -> task.identifier().equals("b") || task.identifier().equals("c")
                        ? Decision.retry(new IllegalStateException("boom " + task.identifier()))
                        : Decision.success())))
            .withEach((task, s) -> {
                afterFork.add(task.identifier());
                return Decision.success();
            })
            .build();

        Pipeline.Result result = pipeline.run(List.of(a, b, c));

        assertThat(result.decision(a)).isEqualTo(Decision.success());
        // filtered in one branch, retry in the other: retry is more severe
        assertThat(result.decision(b)).isInstanceOf(Decision.Retry.class);
        assertThat(result.decision(c)).isInstanceOf(Decision.Retry.class);
        assertThat(afterFork).containsExactly("a");
    }

    @Test
    void exceptionsRetryOnlyTheTasksTheyBelongTo() throws Exception {
        var ok = TestTask.of("ok", new Order("c1"));
        var bad = TestTask.of("bad", new Order("c1"));

        Pipeline<Order> perTask = Pipeline.<Order>builder()
            .withEach((task, s) -> {
                if (task == bad) {
                    throw new IllegalArgumentException("bad payload");
                }
                return Decision.success();
            })
            .build();
        Pipeline.Result each = perTask.run(List.of(ok, bad));
        assertThat(each.decision(ok)).isEqualTo(Decision.success());
        assertThat(each.decision(bad)).isInstanceOfSatisfying(Decision.Retry.class,
            r -> assertThat(r.cause()).hasMessage("bad payload"));

        Pipeline<Order> perBatch = Pipeline.<Order>builder()
            .withEach((task, s) -> task == bad ? Decision.filtered("not this one") : Decision.success())
            .withBatch((tasks, s) -> {
                throw new IllegalStateException("bulk insert failed");
            })
            .build();
        Pipeline.Result batch = perBatch.run(List.of(ok, bad));
        assertThat(batch.decision(ok)).isInstanceOfSatisfying(Decision.Retry.class,
            r -> assertThat(r.cause()).hasMessage("bulk insert failed"));
        assertThat(batch.decision(bad)).isEqualTo(Decision.filtered("not this one"));
    }

    @Test
    void batchStepDecidingATaskItWasNotGivenFailsTheStep() throws Exception {
        var given = TestTask.of("given", new Order("c1"));
        var stopped = TestTask.of("stopped", new Order("c1"));
        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .withEach((task, s) -> task == stopped ? Decision.later(Duration.ofMinutes(1)) : Decision.success())
            .withBatch((tasks, s) -> Map.of(stopped.id(), Decision.success()))
            .build();

        Pipeline.Result result = pipeline.run(List.of(given, stopped));

        assertThat(result.decision(given)).isInstanceOfSatisfying(Decision.Retry.class,
            r -> assertThat(r.cause()).hasMessageContaining("not given"));
        assertThat(result.decision(stopped)).isEqualTo(Decision.later(Duration.ofMinutes(1)));
    }

    @Test
    void sequentialModeKeepsBatchOrderAndParallelModeRunsTasksTogether() throws Exception {
        List<TestTask<Order>> tasks = List.of(
            TestTask.of("1", new Order("c")), TestTask.of("2", new Order("c")), TestTask.of("3", new Order("c")));

        List<String> order = new CopyOnWriteArrayList<>();
        Pipeline.<Order>builder()
            .withEach(Mode.SEQUENTIAL, (task, s) -> {
                order.add(task.identifier());
                return Decision.success();
            })
            .build()
            .run(List.copyOf(tasks));
        assertThat(order).containsExactly("1", "2", "3");

        CountDownLatch allStarted = new CountDownLatch(3);
        Pipeline.Result parallel = Pipeline.<Order>builder()
            .withEach((task, s) -> {
                allStarted.countDown();
                return allStarted.await(5, TimeUnit.SECONDS) ? Decision.success() : Decision.filtered("ran alone");
            })
            .build()
            .run(List.copyOf(tasks));
        assertThat(parallel.decisions().values()).containsOnly(Decision.success());
    }

    @Test
    void aPipelineIsSharedAsAStepOfAnother() throws Exception {
        AtomicInteger fetches = new AtomicInteger();
        Pipeline<Order> customerChecks = Pipeline.<Order>builder()
            .withBatch(fetchCustomers(Map.of("c1", new Customer("c1", true)), fetches))
            .withEach(REQUIRE_ACTIVE)
            .build();
        Pipeline<Order> ship = Pipeline.<Order>builder()
            .withPipeline(customerChecks)
            .withEach((task, s) -> Decision.success())
            .build();
        Pipeline<Order> invoice = Pipeline.<Order>builder()
            .withPipeline(customerChecks)
            .withEach((task, s) -> Decision.later(Duration.ofHours(1)))
            .build();

        var known = TestTask.of("o1", new Order("c1"));
        var unknown = TestTask.of("o2", new Order("nope"));
        assertThat(ship.run(List.of(known, unknown)).decisions())
            .containsEntry(known.id(), Decision.success())
            .containsEntry(unknown.id(), Decision.filtered("no customer"));
        assertThat(invoice.run(List.of(known)).decision(known)).isEqualTo(Decision.later(Duration.ofHours(1)));
        assertThat(fetches).hasValue(2);
    }

    @Test
    void handleIsWhatTheEngineCalls() throws Exception {
        var task = TestTask.of("o1", new Order("c1"));
        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .withEach((t, s) -> Decision.filtered("duplicate"))
            .build();

        assertThat(pipeline.handle(List.of(task))).containsExactly(Map.entry(task.id(), Decision.filtered("duplicate")));
    }

    @Test
    void commitHooksAreRecordedOnTestTasks() throws Exception {
        var task = TestTask.of("o1", new Order("c1"));
        Pipeline.<Order>builder()
            .withEach((t, s) -> {
                t.onCommit(conn -> {});
                t.reportProgress(50, "halfway");
                return Decision.success();
            })
            .build()
            .run(List.of(task));

        assertThat(task.commitHooks()).hasSize(1);
        assertThat(task.progress()).isEqualTo(50);
        assertThat(task.progressMessage()).isEqualTo("halfway");
    }

    @Test
    void errorsAreNotTurnedIntoDecisions() {
        var a = TestTask.of("a", new Order("c1"));
        var b = TestTask.of("b", new Order("c1"));
        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .withEach((task, s) -> {
                throw new AssertionError("broken invariant");
            })
            .build();

        assertThatThrownBy(() -> pipeline.run(List.of(a, b))).isInstanceOf(AssertionError.class).hasMessage("broken invariant");
    }

    @Test
    void builderRejectsEmptyPipelinesAndBranchesAndDuplicateTasks() {
        assertThatThrownBy(() -> Pipeline.<Order>builder().build()).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> Pipeline.<Order>builder().parallel(p -> {})).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> Pipeline.<Order>builder().parallel(p -> p.branch(b -> {})))
            .isInstanceOf(IllegalStateException.class);

        var task = TestTask.of("o1", new Order("c1"));
        Pipeline<Order> pipeline = Pipeline.<Order>builder().withEach((t, s) -> Decision.success()).build();
        assertThatThrownBy(() -> pipeline.run(List.of(task, task.withTopic("other"))))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("twice");
    }

    @Test
    void supplementKeysByTypeTaskAndQualifier() {
        var t1 = TestTask.of("t1", new Order("c1"));
        var t2 = TestTask.of("t2", new Order("c2"));
        Supplement s = new Supplement();

        s.register(String.class, "global");
        s.register(String.class, t1, "for t1");
        s.register(String.class, "label", "qualified");
        s.register(String.class, t2, "label", "t2 qualified");
        s.register(new TypeRef<List<Customer>>() {}, List.of(new Customer("c1", true)));

        assertThat(s.require(String.class)).isEqualTo("global");
        assertThat(s.require(String.class, t1)).isEqualTo("for t1");
        assertThat(s.probe(String.class, t2)).isEmpty();
        assertThat(s.require(String.class, "label")).isEqualTo("qualified");
        assertThat(s.require(String.class, t2, "label")).isEqualTo("t2 qualified");
        assertThat(s.require(new TypeRef<List<Customer>>() {})).hasSize(1);
        // TypeRef.of(X.class) and X.class are the same key
        assertThat(s.require(TypeRef.of(String.class))).isEqualTo("global");

        assertThatThrownBy(() -> s.register(String.class, "again"))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("already has java.lang.String");
        assertThatThrownBy(() -> s.require(Customer.class, t1))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("for task " + t1.id());

        AtomicInteger made = new AtomicInteger();
        assertThat(s.suggest(Integer.class, t1, made::incrementAndGet)).isEqualTo(1);
        assertThat(s.suggest(Integer.class, t1, made::incrementAndGet)).isEqualTo(1);
        assertThat(made).hasValue(1);
    }

    @Test
    void mergeRanksFilteredAboveSuccessAndBelowEverythingElse() {
        Decision filtered = Decision.filtered("x");
        Decision later = Decision.later(Duration.ofSeconds(1));
        Decision retry = Decision.retry(new RuntimeException());

        assertThat(Decision.merge(Decision.success(), filtered)).isSameAs(filtered);
        assertThat(Decision.merge(filtered, later)).isSameAs(later);
        assertThat(Decision.merge(retry, filtered)).isSameAs(retry);
    }
}
