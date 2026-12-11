package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.steps.BatchKey;
import io.github.khopland.varde.steps.BatchStep;
import io.github.khopland.varde.steps.BatchSupplement;
import io.github.khopland.varde.steps.EachStep;
import io.github.khopland.varde.steps.Mode;
import io.github.khopland.varde.steps.Pipeline;
import io.github.khopland.varde.steps.PipelineValidationException;
import io.github.khopland.varde.steps.Steps;
import io.github.khopland.varde.steps.SupplementException;
import io.github.khopland.varde.steps.TaskKey;
import io.github.khopland.varde.steps.TaskSupplement;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link Pipeline}, {@link Steps}, typed keys, and DAG validation on {@link TestTask}s: no database. */
class PipelineTest {

    record Order(String customerId) {}

    record Customer(String id, boolean active) {}

    record Score(int points) {}

    record Risk(String level) {}

    record ExchangeRates(double nokPerEur) {}

    private static final TaskKey<Customer> CUSTOMER = TaskKey.of("customer");
    private static final TaskKey<Score> SCORE = TaskKey.of("score");
    private static final TaskKey<Risk> RISK = TaskKey.of("risk");
    private static final BatchKey<ExchangeRates> RATES = BatchKey.of("exchange-rates");

    private static BatchStep<Order> fetchCustomers(Map<String, Customer> directory, AtomicInteger fetches) {
        return Steps.provideBatchBy(
            CUSTOMER,
            t -> t.payload().customerId(),
            ids -> {
                fetches.incrementAndGet();
                var found = new java.util.LinkedHashMap<String, Customer>();
                for (String id : ids) {
                    Customer customer = directory.get(id);
                    if (customer != null) {
                        found.put(id, customer);
                    }
                }
                return found;
            },
            Decision.filtered("no customer"));
    }

    private static final EachStep<Order> REQUIRE_ACTIVE = Steps.requireEach(
        CUSTOMER,
        (task, customer) -> customer.active() ? Decision.success() : Decision.filtered("customer inactive"));

    @Test
    void totalBatchProviderAndTypedConsumersWorkEndToEnd() throws Exception {
        AtomicInteger fetches = new AtomicInteger();
        List<String> shipped = new CopyOnWriteArrayList<>();

        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .withBatch(fetchCustomers(Map.of("c1", new Customer("c1", true), "c2", new Customer("c2", false)), fetches))
            .provideBatch(RATES, _ -> new ExchangeRates(11.5))
            .withEach(REQUIRE_ACTIVE)
            .parallel(p -> p
                .provideEach(SCORE, CUSTOMER, (task, c) -> new Score(c.id().length() * 10))
                .provideEach(RISK, CUSTOMER, (task, c) -> new Risk("low")))
            .requireEach(CUSTOMER, SCORE, RISK, RATES, (task, customer, score, risk, rates) -> {
                shipped.add(customer.id() + ":" + score.points() + ":" + risk.level() + ":" + rates.nokPerEur());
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
        assertThat(shipped).containsExactly("c1:20:low:11.5");
        assertThat(result.decisions().keySet()).containsExactly(active.id(), inactive.id(), unknown.id());
        assertThat(result.supplement().get(CUSTOMER, active)).isEqualTo(new Customer("c1", true));
        assertThat(result.supplement().get(RATES)).isEqualTo(new ExchangeRates(11.5));
        assertThat(result.supplement().find(CUSTOMER, unknown)).isEmpty();
    }

    @Test
    void whenRunsABatchStepOnlyForMatchingTasksAndLetsTheOthersContinue() throws Exception {
        List<List<String>> calls = new CopyOnWriteArrayList<>();
        List<String> reachedEnd = new CopyOnWriteArrayList<>();
        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .provideBatch(RATES, _ -> new ExchangeRates(11.5))
            .withBatch(Steps.when(t -> t.payload().customerId().startsWith("vip"),
                Steps.requireBatch(RATES, (tasks, rates) -> {
                    calls.add(tasks.stream().map(Task::identifier).toList());
                    return tasks.stream()
                        .filter(t -> t.payload().customerId().endsWith("-blocked"))
                        .collect(java.util.stream.Collectors.toMap(Task::id, _ -> Decision.filtered("blocked vip")));
                })))
            .withEach((task, s) -> {
                reachedEnd.add(task.identifier());
                return Decision.success();
            })
            .build();

        var vip = TestTask.of("o1", new Order("vip-1"));
        var plain = TestTask.of("o2", new Order("c2"));
        var blocked = TestTask.of("o3", new Order("vip-blocked"));
        Pipeline.Result result = pipeline.run(List.of(vip, plain, blocked));

        assertThat(calls).containsExactly(List.of("o1", "o3"));
        assertThat(result.decision(vip)).isEqualTo(Decision.success());
        assertThat(result.decision(plain)).isEqualTo(Decision.success());
        assertThat(result.decision(blocked)).isEqualTo(Decision.filtered("blocked vip"));
        assertThat(reachedEnd).containsExactlyInAnyOrder("o1", "o2");

        // No match: the wrapped step is not called at all
        calls.clear();
        pipeline.run(List.of(TestTask.of("o4", new Order("c4"))));
        assertThat(calls).isEmpty();

        // The wrapped step's requirements are validated at build time
        assertThatThrownBy(() -> Pipeline.<Order>builder()
            .withBatch(Steps.when(_ -> true, Steps.requireBatch(RATES, (tasks, rates) -> Map.of())))
            .build())
            .isInstanceOf(PipelineValidationException.class);
    }

    @Test
    void whenRetriesOnlyMatchingTasksOnFailureAndRejectsProvidingSteps() throws Exception {
        BatchStep<Order> failing = Steps.when(t -> t.identifier().startsWith("m"), (tasks, s) -> {
            throw new IllegalStateException("downstream down");
        });
        var match = TestTask.of("m1", new Order("c1"));
        var other = TestTask.of("x1", new Order("c2"));
        Map<Long, Decision> decisions = failing.apply(List.of(match, other), BatchSupplement.empty());
        assertThat(decisions).containsOnlyKeys(match.id());
        assertThat(decisions.get(match.id())).isInstanceOfSatisfying(Decision.Retry.class,
            r -> assertThat(r.cause()).hasMessage("downstream down"));

        BatchStep<Order> wrongIds = Steps.when(t -> t.identifier().startsWith("m"),
            (tasks, s) -> Map.of(other.id(), Decision.cancelled()));
        assertThat(wrongIds.apply(List.of(match, other), BatchSupplement.empty()))
            .containsOnlyKeys(match.id())
            .allSatisfy((id, d) -> assertThat(d).isInstanceOf(Decision.Retry.class));

        assertThatThrownBy(() -> Steps.when(_ -> true, Steps.<Order, ExchangeRates>provideBatch(RATES, _ -> new ExchangeRates(1))))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("provides");
    }

    @Test
    void latestPerIdentifierStopsOlderDuplicatesAndKeepsTheNewest() throws Exception {
        List<String> processed = new CopyOnWriteArrayList<>();
        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .withBatch(Steps.latestPerIdentifier((older, latest) -> Decision.filtered("superseded by " + latest.id())))
            .withEach((task, s) -> {
                processed.add(task.identifier() + "@" + task.payload().customerId());
                return Decision.success();
            })
            .build();

        // Batch order is not id order: the newest "a" (id 30) comes before an older one (id 20)
        var a1 = TestTask.of("a", new Order("v1")).withId(10);
        var b1 = TestTask.of("b", new Order("only")).withId(15);
        var a3 = TestTask.of("a", new Order("v3")).withId(30);
        var a2 = TestTask.of("a", new Order("v2")).withId(20);
        Pipeline.Result result = pipeline.run(List.of(a1, b1, a3, a2));

        assertThat(result.decision(a1)).isEqualTo(Decision.filtered("superseded by 30"));
        assertThat(result.decision(a2)).isEqualTo(Decision.filtered("superseded by 30"));
        assertThat(result.decision(a3)).isEqualTo(Decision.success());
        assertThat(result.decision(b1)).isEqualTo(Decision.success());
        assertThat(processed).containsExactlyInAnyOrder("a@v3", "b@only");

        // No duplicates: nothing is stopped
        BatchStep<Order> dedupe = Steps.latestPerIdentifier(Decision.cancelled());
        var x = TestTask.of("x", new Order("1"));
        var y = TestTask.of("y", new Order("2"));
        assertThat(dedupe.apply(List.of(x, y), BatchSupplement.empty())).isEmpty();
        assertThat(dedupe.apply(List.of(x, y, TestTask.of("x", new Order("3"))), BatchSupplement.empty()))
            .containsOnlyKeys(x.id())
            .containsValue(Decision.cancelled());
    }

    @Test
    void aStepIsTestedOnItsOwnWithDirectArgumentsOrSeededTaskSupplement() throws Exception {
        var task = TestTask.of("o1", new Order("c1"));
        var inactive = new Customer("c1", false);
        var rates = new ExchangeRates(11.2);

        // Contract step tested directly with TaskSupplement.of(...)
        assertThat(REQUIRE_ACTIVE.apply(task, TaskSupplement.of(CUSTOMER, inactive)))
            .isEqualTo(Decision.filtered("customer inactive"));

        // Multi-key step tested with TaskSupplement.of(...) mixing TaskKey & BatchKey
        EachStep<Order> multi = Steps.requireEach(CUSTOMER, RATES,
            (t, c, r) -> c.active() && r.nokPerEur() > 10 ? Decision.success() : Decision.filtered("skip"));
        assertThat(multi.apply(task, TaskSupplement.of(CUSTOMER, new Customer("c1", true), RATES, rates)))
            .isEqualTo(Decision.success());
    }

    @Test
    void buildValidatesMissingMisorderedDuplicateAndParallelConflicts() {
        // 1. Missing provider
        assertThatThrownBy(() -> Pipeline.<Order>builder()
                .requireEach(CUSTOMER, (t, c) -> Decision.success())
                .build())
            .isInstanceOf(PipelineValidationException.class)
            .hasMessageContaining("TaskKey[customer]")
            .hasMessageContaining("no earlier step provides it");

        // 2. Misordered steps (required before provided later)
        assertThatThrownBy(() -> Pipeline.<Order>builder()
                .requireEach(CUSTOMER, (t, c) -> Decision.success())
                .provideBatch(CUSTOMER, tasks -> Map.of(), Decision.filtered("missing"))
                .build())
            .isInstanceOf(PipelineValidationException.class)
            .hasMessageContaining("provided later");

        // 3. Duplicate provider
        assertThatThrownBy(() -> Pipeline.<Order>builder()
                .provideEach(SCORE, t -> new Score(1))
                .provideEach(SCORE, t -> new Score(2))
                .build())
            .isInstanceOf(PipelineValidationException.class)
            .hasMessageContaining("already provided");

        // 4. Parallel write-write conflict
        assertThatThrownBy(() -> Pipeline.<Order>builder()
                .parallel(p -> p
                    .provideEach(SCORE, t -> new Score(1))
                    .provideEach(SCORE, t -> new Score(2)))
                .build())
            .isInstanceOf(PipelineValidationException.class)
            .hasMessageContaining("write-write conflict");

        // 5. Parallel read-write race
        assertThatThrownBy(() -> Pipeline.<Order>builder()
                .parallel(p -> p
                    .provideEach(SCORE, t -> new Score(1))
                    .requireEach(SCORE, (t, score) -> Decision.success()))
                .build())
            .isInstanceOf(PipelineValidationException.class)
            .hasMessageContaining("sibling branch reads it");

        // 6. Parallel provide-vs-cache conflict
        assertThatThrownBy(() -> Pipeline.<Order>builder()
                .parallel(p -> p
                    .provideEach(SCORE, t -> new Score(1))
                    .withEach(Steps.<Order>each((t, s) -> {
                        s.computeIfAbsent(SCORE, () -> new Score(2));
                        return Decision.success();
                    }).caches(SCORE)))
                .build())
            .isInstanceOf(PipelineValidationException.class)
            .hasMessageContaining("one branch provides it while another caches it");

        // 7. Contradictory step contract
        assertThatThrownBy(() -> Pipeline.<Order>builder()
                .withEach(Steps.<Order>each((t, s) -> Decision.success()).requires(SCORE).provides(SCORE))
                .build())
            .isInstanceOf(PipelineValidationException.class)
            .hasMessageContaining("both required and provided");
    }

    @Test
    void restrictedViewsRejectUndeclaredAccessAndHandleDeadLettersInsteadOfRetrying() throws Exception {
        TaskKey<String> secret = TaskKey.of("secret");

        Pipeline<Order> undeclaredRead = Pipeline.<Order>builder()
            .provideEach(secret, t -> "val")
            // Plain lambda declares no required keys, yet tries to read `secret`
            .withEach((task, s) -> {
                s.get(secret);
                return Decision.success();
            })
            .build();

        var task = TestTask.of("o1", new Order("c1"));

        // Pipeline.run(...) fails fast for tests
        assertThatThrownBy(() -> undeclaredRead.run(List.of(task)))
            .isInstanceOf(SupplementException.class)
            .hasMessageContaining("undeclared key TaskKey[secret]");

        // Pipeline.handle(...) dead-letters immediately instead of retrying a wiring defect
        Map<Long, Decision> handled = undeclaredRead.handle(List.of(task));
        assertThat(handled.get(task.id())).isInstanceOfSatisfying(Decision.DeadLetter.class,
            dl -> assertThat(dl.cause()).isInstanceOf(SupplementException.class));

        // Undeclared write is also rejected
        Pipeline<Order> undeclaredWrite = Pipeline.<Order>builder()
            .withBatch((tasks, s) -> {
                s.put(secret, tasks.getFirst(), "sneaky");
                return Map.of();
            })
            .build();
        assertThatThrownBy(() -> undeclaredWrite.run(List.of(task)))
            .isInstanceOf(SupplementException.class)
            .hasMessageContaining("undeclared key TaskKey[secret]");
    }

    @Test
    void reusableFragmentCarriesOpenRequirementsAndValidatesWhenEmbedded() throws Exception {
        Pipeline.Fragment<Order> scoreAndCheck = Pipeline.<Order>fragment()
            .requireEach(CUSTOMER, (t, c) -> c.active() ? Decision.success() : Decision.filtered("inactive"))
            .provideEach(SCORE, CUSTOMER, (t, c) -> new Score(42))
            .build();

        assertThat(scoreAndCheck.requiredKeys()).containsExactly(CUSTOMER);
        assertThat(scoreAndCheck.providedKeys()).containsExactly(SCORE);

        // Fragment can be tested directly with a seeded BatchSupplement (and seed is reusable)
        var t1 = TestTask.of("o1", new Order("c1"));
        var t2 = TestTask.of("o2", new Order("c2"));
        BatchSupplement seed = BatchSupplement.builder()
            .put(CUSTOMER, t1, new Customer("c1", true))
            .put(CUSTOMER, t2, new Customer("c2", false))
            .build();
        Pipeline.Result fragRun1 = scoreAndCheck.run(List.of(t1, t2), seed);
        Pipeline.Result fragRun2 = scoreAndCheck.run(List.of(t1, t2), seed);
        assertThat(fragRun1.decision(t1)).isEqualTo(Decision.success());
        assertThat(fragRun1.decision(t2)).isEqualTo(Decision.filtered("inactive"));
        assertThat(fragRun1.supplement().get(SCORE, t1)).isEqualTo(new Score(42));
        assertThat(fragRun2.supplement().get(SCORE, t1)).isEqualTo(new Score(42));

        // Embedding fragment without providing CUSTOMER fails at build()
        assertThatThrownBy(() -> Pipeline.<Order>builder()
                .withFragment(scoreAndCheck)
                .build())
            .isInstanceOf(PipelineValidationException.class)
            .hasMessageContaining("TaskKey[customer]");

        // Embedding fragment after providing CUSTOMER succeeds and exposes SCORE downstream
        Pipeline<Order> full = Pipeline.<Order>builder()
            .provideBatchBy(CUSTOMER, t -> t.payload().customerId(),
                _ -> Map.of("c1", new Customer("c1", true)), Decision.filtered("no customer"))
            .withFragment(scoreAndCheck)
            .requireEach(SCORE, (t, s) -> s.points() == 42 ? Decision.success() : Decision.filtered("bad score"))
            .build();

        assertThat(full.run(List.of(t1, t2)).decisions())
            .containsEntry(t1.id(), Decision.success())
            .containsEntry(t2.id(), Decision.filtered("no customer"));
    }

    @Test
    void parallelSharedCacheUsesSingleFlightAndAllowsNestedComputation() throws Exception {
        BatchKey<String> outerKey = BatchKey.of("outer");
        BatchKey<String> innerKey = BatchKey.of("inner");
        AtomicInteger outerCalls = new AtomicInteger();
        AtomicInteger innerCalls = new AtomicInteger();
        CountDownLatch bothBranchesEntered = new CountDownLatch(2);

        EachStep<Order> branch = Steps.<Order>each((task, s) -> {
            bothBranchesEntered.countDown();
            assertThat(bothBranchesEntered.await(5, TimeUnit.SECONDS)).isTrue();
            String val = s.computeIfAbsent(outerKey, () -> {
                outerCalls.incrementAndGet();
                // Nested computeIfAbsent on another key must not throw Recursive update
                String inner = s.computeIfAbsent(innerKey, () -> {
                    innerCalls.incrementAndGet();
                    return "inner-val";
                });
                return "outer+" + inner;
            });
            return "outer+inner-val".equals(val) ? Decision.success() : Decision.filtered("wrong");
        }).caches(outerKey, innerKey);

        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .parallel(p -> p.withEach(branch).withEach(branch))
            .requireEach(outerKey, (t, v) -> "outer+inner-val".equals(v) ? Decision.success() : Decision.filtered("miss"))
            .build();

        var t1 = TestTask.of("o1", new Order("c1"));
        Pipeline.Result result = pipeline.run(List.of(t1));

        assertThat(result.decision(t1)).isEqualTo(Decision.success());
        assertThat(outerCalls).hasValue(1);
        assertThat(innerCalls).hasValue(1);

        // Self-recursive computeIfAbsent on the same key fails cleanly instead of deadlocking
        BatchKey<String> loopKey = BatchKey.of("loop");
        TaskSupplement standalone = TaskSupplement.empty();
        assertThatThrownBy(() -> standalone.computeIfAbsent(loopKey, () -> standalone.computeIfAbsent(loopKey, () -> "x")))
            .isInstanceOf(SupplementException.class)
            .hasMessageContaining("Recursive computeIfAbsent");
    }

    @Test
    void optionalValuesDistinguishKnownAbsentFromMissingProvider() throws Exception {
        TaskKey<Optional<String>> discount = TaskKey.of("discount");
        List<String> applied = new CopyOnWriteArrayList<>();

        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .provideBatch(discount, tasks -> {
                var map = new java.util.LinkedHashMap<Long, Optional<String>>();
                for (Task<Order> t : tasks) {
                    map.put(t.id(), "c1".equals(t.payload().customerId()) ? Optional.of("VIP10") : Optional.empty());
                }
                return map;
            }, Decision.filtered("unreachable"))
            .requireEach(discount, (task, maybeDiscount) -> {
                applied.add(task.identifier() + "=" + maybeDiscount.orElse("NONE"));
                return Decision.success();
            })
            .build();

        var t1 = TestTask.of("o1", new Order("c1"));
        var t2 = TestTask.of("o2", new Order("c2"));
        Pipeline.Result result = pipeline.run(List.of(t1, t2));

        assertThat(result.decision(t1)).isEqualTo(Decision.success());
        assertThat(result.decision(t2)).isEqualTo(Decision.success());
        assertThat(applied).containsExactlyInAnyOrder("o1=VIP10", "o2=NONE");
    }

    @Test
    void identityKeyedHandlesNeverCollideAndRequireNoTypeRef() {
        TaskKey<String> billing = TaskKey.of("address");
        TaskKey<String> shipping = TaskKey.of("address");
        TaskKey<List<Customer>> genericList = TaskKey.of("customers");

        var t1 = TestTask.of("t1", new Order("c1"));
        BatchSupplement s = BatchSupplement.builder()
            .put(billing, t1, "Oslo")
            .put(shipping, t1, "Bergen")
            .put(genericList, t1, List.of(new Customer("c1", true)))
            .build();

        assertThat(s.get(billing, t1)).isEqualTo("Oslo");
        assertThat(s.get(shipping, t1)).isEqualTo("Bergen");
        assertThat(s.get(genericList, t1)).hasSize(1);
        assertThat(s.forTask(t1).get(billing)).isEqualTo("Oslo");

        assertThatThrownBy(() -> s.put(billing, t1, "again"))
            .isInstanceOf(SupplementException.class)
            .hasMessageContaining("already has TaskKey[address]");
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
    void closedPipelineIsSharedAsAStepOfAnotherAndBatchConsumerReadsAll() throws Exception {
        AtomicInteger fetches = new AtomicInteger();
        List<String> bulkWritten = new CopyOnWriteArrayList<>();

        Pipeline<Order> customerChecks = Pipeline.<Order>builder()
            .withBatch(fetchCustomers(Map.of("c1", new Customer("c1", true)), fetches))
            .withEach(REQUIRE_ACTIVE)
            .build();
        Pipeline<Order> ship = Pipeline.<Order>builder()
            .withPipeline(customerChecks)
            .requireBatch(CUSTOMER, (tasks, customersByTask) -> {
                customersByTask.forEach((t, c) -> bulkWritten.add(t.identifier() + "=" + c.id()));
                return Map.of();
            })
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
        assertThat(bulkWritten).containsExactly("o1=c1");
        assertThat(invoice.run(List.of(known)).decision(known)).isEqualTo(Decision.later(Duration.ofHours(1)));
        assertThat(fetches).hasValue(2);
    }

    @Test
    void commitHooksAreRecordedOnTestTasksAndErrorsPropagate() throws Exception {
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

        Pipeline<Order> failing = Pipeline.<Order>builder()
            .withEach((t, s) -> {
                throw new AssertionError("broken invariant");
            })
            .build();
        assertThatThrownBy(() -> failing.run(List.of(task)))
            .isInstanceOf(AssertionError.class)
            .hasMessage("broken invariant");
    }

    @Test
    void builderRejectsEmptyPipelinesFragmentsBranchesAndDuplicateTasks() {
        assertThatThrownBy(() -> Pipeline.<Order>builder().build()).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> Pipeline.<Order>fragment().build()).isInstanceOf(IllegalStateException.class);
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
    void mergeRanksFilteredAboveSuccessAndBelowEverythingElse() {
        Decision filtered = Decision.filtered("x");
        Decision later = Decision.later(Duration.ofSeconds(1));
        Decision retry = Decision.retry(new RuntimeException());

        assertThat(Decision.merge(Decision.success(), filtered)).isSameAs(filtered);
        assertThat(Decision.merge(filtered, later)).isSameAs(later);
        assertThat(Decision.merge(retry, filtered)).isSameAs(retry);
    }
}
