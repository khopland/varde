package io.github.khopland.varde.pipeline;


import io.github.khopland.varde.TopicRef;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimSender;
import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.ForwardingTask;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.junit.TestTask;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeObserver;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link Pipeline} steps on {@link TestTask}s, without a database. */
class PipelineTest {

    record Order(String customer, int cents) {}
    record Customers(Map<String, String> byKey) {
        @Nullable String nameOf(String customer) {
            return byKey.get(customer);
        }
    }
    record NameLen(int value) {}
    record Cents(int value) {}

    static final TopicRef<Order> ORDERS_TOPIC = TopicRef.of("orders", Order.class);
    static final TopicRef<Void> NOTIFY_TOPIC = TopicRef.keyOnly("notify");
    static final TopicRef<String> RECEIPTS_TOPIC = TopicRef.of("receipts", String.class);

    private static final class Sender extends ClaimSender<String> {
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

    private static <T> Map<Long, Decision> run(Function<Pipeline.Builder<T>, Pipeline<T>> def, List<? extends Task<T>> tasks) {
        return def.apply(Pipeline.builder()).handle(new ArrayList<>(tasks));
    }

    private static PipelineHandler<Order> orderPipeline(Function<Pipeline.Builder<Order>, Pipeline<Order>> def) {
        return new PipelineHandler<>() {
            @Override
            public TopicRef<Order> topic() {
                return ORDERS_TOPIC;
            }

            @Override
            public Pipeline<Order> pipeline(Pipeline.Builder<Order> steps) {
                return def.apply(steps);
            }
        };
    }

    private static Throwable retryCause(Decision decision) {
        assertThat(decision).isInstanceOf(Decision.Retry.class);
        return ((Decision.Retry) decision).cause();
    }

    @Test
    void stepsPassValuesThroughContextAndStoppedTasksLeave() throws Exception {
        List<Set<String>> lookups = new ArrayList<>();
        List<String> finished = new ArrayList<>();
        Sender sender = new Sender();

        PipelineHandler<Order> handler = orderPipeline(steps -> steps
            .withEach("validate", (task, _) -> task.payload().cents() > 0
                ? Decision.success()
                : Decision.filtered("empty order"))
            .prefetch("customers", (tasks, ctx) -> {
                Set<String> keys = Set.copyOf(tasks.stream().map(t -> t.payload().customer()).toList());
                lookups.add(keys);
                ctx.register(Customers.class, new Customers(Map.of("ada", "Ada", "bo", "Bo")));
            })
            .with("check-customer", (tasks, ctx) -> {
                Customers customers = ctx.require(Customers.class);
                Map<Long, Decision> out = new LinkedHashMap<>();
                for (Task<Order> t : tasks) {
                    if (customers.nameOf(t.payload().customer()) == null) {
                        out.put(t.id(), Decision.filtered("no customer"));
                    }
                }
                return out;
            })
            .parallel(
                b -> b.doEach("name-len", (task, ctx) -> {
                    String name = ctx.require(Customers.class).nameOf(task.payload().customer());
                    ctx.register(task, NameLen.class, new NameLen(name.length()));
                }),
                b -> b.withEach("cents", (task, ctx) -> {
                    ctx.register(task, Cents.class, new Cents(task.payload().cents()));
                    return Decision.success("scored");
                }))
            .sendAtEnd(Sender.class, (task, ctx) -> {
                if (task.id() == 5) {
                    return null;
                }
                String name = ctx.require(Customers.class).nameOf(task.payload().customer());
                int score = ctx.require(task, NameLen.class).value() + ctx.require(task, Cents.class).value();
                return task.id() + "=" + name + ":" + score;
            })
            .withEach("finish", (task, ctx) -> {
                String name = ctx.require(Customers.class).nameOf(task.payload().customer());
                int score = ctx.require(task, NameLen.class).value() + ctx.require(task, Cents.class).value();
                finished.add((name + ":" + score).toUpperCase(Locale.ROOT));
                return task.id() == 4 ? Decision.later(Duration.ofMinutes(1)) : Decision.success("done");
            })
            .build());

        Pipeline<Order> pipeline = Pipeline.of(handler);
        assertThat(pipeline.stepNames()).containsExactly(
            "validate", "customers", "check-customer", "name-len", "cents", "send:Sender", "finish");
        assertThat(pipeline.requiredContexts()).containsExactly(Sender.class);

        List<TestTask<Order>> tasks = List.of(
            task(1, "ada", 10).withContext(Sender.class, sender),
            task(2, "ada", 0),
            task(3, "nobody", 10),
            task(4, "bo", 20).withContext(Sender.class, sender),
            task(5, "ada", 30).withContext(Sender.class, sender));

        Map<Long, Decision> decisions = pipeline.handle(new ArrayList<>(tasks));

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
    void stepNamesAreOptionalAndDefaultToSequentialNames() {
        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .prefetch((_, ctx) -> ctx.register(Customers.class, new Customers(Map.of("a", "Alice"))))
            .with((_, _) -> Map.of())
            .parallel(
                b -> b.withEach((_, _) -> Decision.success()),
                b -> b.withEach((_, _) -> Decision.success()))
            .withEach((task, ctx) -> ctx.probe(Customers.class).isPresent()
                ? Decision.success()
                : Decision.filtered("missing"))
            .build();

        assertThat(pipeline.stepNames()).containsExactly("step-1", "step-2", "step-3", "step-4", "step-5");
        assertThat(pipeline.handle(List.of(task(1, "a", 1)))).containsExactly(Map.entry(1L, Decision.success()));
    }

    @Test
    void contextProbeRequireAndDuplicateChecksWorkForBatchTaskAndClaimContext() {
        Sender sender = new Sender();
        TestTask<Order> foreignTask = task(99, "x", 1);

        Map<Long, Decision> probeAndRequire = run(steps -> steps
            .withEach((task, ctx) -> {
                assertThat(ctx.probe(task, NameLen.class)).isEmpty();
                assertThat(ctx.probe(Sender.class)).containsSame(sender);
                assertThat(ctx.require(Sender.class)).isSameAs(sender);
                if (task.id() == 1) {
                    assertThat(ctx.probe(Customers.class)).isEmpty();
                    ctx.register(Customers.class, new Customers(Map.of("a", "A")));
                    ctx.register(task, NameLen.class, new NameLen(42));
                } else {
                    assertThat(ctx.probe(Customers.class)).isPresent();
                }
                return Decision.success();
            })
            .withEach((task, ctx) -> {
                assertThat(ctx.probe(Customers.class)).isPresent();
                if (task.id() == 1) {
                    assertThat(ctx.require(task, NameLen.class)).isEqualTo(new NameLen(42));
                } else {
                    assertThat(ctx.probe(task, NameLen.class)).isEmpty();
                }
                return Decision.success();
            })
            .build(), List.of(task(1, "a", 1).withContext(Sender.class, sender), task(2, "b", 1).withContext(Sender.class, sender)));
        assertThat(probeAndRequire).containsExactly(
            Map.entry(1L, Decision.success()),
            Map.entry(2L, Decision.success()));

        // Duplicate batch registration, shadowing a ClaimContext, and registering on a foreign task all fail clearly
        Map<Long, Decision> dupBatch = run(steps -> steps
            .withEach((_, ctx) -> {
                ctx.register(Customers.class, new Customers(Map.of()));
                ctx.register(Customers.class, new Customers(Map.of()));
                return Decision.success();
            }).build(), List.of(task(1, "a", 1)));
        assertThat(retryCause(dupBatch.get(1L)))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("already registered");

        Map<Long, Decision> shadowClaimContext = run(steps -> steps
            .withEach((_, ctx) -> {
                ctx.register(Sender.class, new Sender());
                return Decision.success();
            }).build(), List.of(task(1, "a", 1).withContext(Sender.class, sender)));
        assertThat(retryCause(shadowClaimContext.get(1L)))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("already bound by ClaimContext");

        Map<Long, Decision> wrongTask = run(steps -> steps
            .withEach((_, ctx) -> {
                ctx.register(foreignTask, NameLen.class, new NameLen(1));
                return Decision.success();
            }).build(), List.of(task(1, "a", 1)));
        assertThat(retryCause(wrongTask.get(1L)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("does not belong to this batch");

        Map<Long, Decision> missingRequire = run(steps -> steps
            .withEach((task, ctx) -> {
                ctx.require(task, NameLen.class);
                return Decision.success();
            }).build(), List.of(task(1, "a", 1)));
        assertThat(retryCause(missingRequire.get(1L)))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("No context registered");
    }

    @Test
    void applyBundlesReusableContextAndStep() {
        List<String> recorded = new ArrayList<>();
        class Helper implements ClaimContext {
            void record(String id) { recorded.add(id); }
        }
        java.util.function.Consumer<Pipeline.Builder<Order>> helperBundle = b -> b
            .context(Helper.class, (_, _) -> new Helper())
            .withEach("helper", (task, ctx) -> {
                ctx.require(Helper.class).record(task.identifier());
                return Decision.success();
            });

        PipelineHandler<Order> handler = Pipeline.forTopic(ORDERS_TOPIC)
            .apply(helperBundle)
            .build();
        assertThat(run(handler, List.of(task(1, "a", 1)))).containsExactly(Map.entry(1L, Decision.success()));
        assertThat(recorded).containsExactly("order-1");
    }

    @Test
    void successDetailCarriesThroughLaterStepsWithoutDetail() {
        PipelineHandler<Order> handler = orderPipeline(steps -> steps
            .withEach((_, _) -> Decision.success("from-first"))
            .withEach((_, _) -> Decision.success())
            .build());
        Map<Long, Decision> decisions = run(handler, List.of(task(1, "a", 1)));
        assertThat(decisions).containsExactly(Map.entry(1L, Decision.success("from-first")));
    }

    @Test
    void aFailureInATaskStepRetriesOnlyThatTask() {
        IllegalStateException boom = new IllegalStateException("boom");
        AssertionError error = new AssertionError("not fatal");
        Map<Long, Decision> decisions = run(steps -> steps
            .withEach("first", (task, _) -> {
                if (task.id() == 1) {
                    throw boom;
                }
                if (task.id() == 2) {
                    throw error;
                }
                return Decision.success();
            })
            .parallel(
                b -> b.withEach("branch-fail", (task, _) -> {
                    if (task.id() == 3) {
                        throw boom;
                    }
                    return Decision.success();
                }),
                b -> b.withEach("branch-ok", (_, _) -> Decision.success()))
            .build(),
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

        Map<Long, Decision> lookup = run(steps -> steps
            .withEach("validate", (t, _) -> t.payload().cents() > 0 ? Decision.success() : Decision.filtered("empty"))
            .prefetch("lookup", (_, _) -> {
                throw down;
            })
            .build(), tasks);
        assertThat(lookup.get(1L)).isEqualTo(Decision.filtered("empty"));
        assertThat(retryCause(lookup.get(2L))).isSameAs(down);
        assertThat(retryCause(lookup.get(3L))).isSameAs(down);

        Map<Long, Decision> nullMap = run(steps -> steps
            .with("broken", (_, _) -> null)
            .build(), tasks);
        assertThat(nullMap.values()).allSatisfy(d ->
            assertThat(retryCause(d)).hasMessageContaining("Pipeline step 'broken' returned null"));

        Map<Long, Decision> nullEntry = run(steps -> steps
            .with("partial-null", (batch, _) -> {
                Map<Long, Decision> out = new HashMap<>();
                out.put(batch.getFirst().id(), Decision.filtered("bad"));
                out.put(batch.get(1).id(), null);
                return out;
            })
            .build(), tasks);
        // Validation rejects the bad map before mutating any slot
        assertThat(nullEntry.values()).allSatisfy(d ->
            assertThat(retryCause(d)).hasMessageContaining("Pipeline step 'partial-null' returned null for task 2"));
    }

    @Test
    void aBatchStepCantDecideTasksOutsideTheBatch() {
        List<TestTask<Order>> tasks = List.of(task(1, "a", 1), task(2, "b", 1));

        Map<Long, Decision> wrongId = run(steps -> steps
            .with("lookup", (_, _) -> Map.of(1L, Decision.filtered("known"), 77L, Decision.filtered("unknown")))
            .build(), tasks);
        assertThat(wrongId.values()).allSatisfy(d ->
            assertThat(retryCause(d)).hasMessageContaining("'lookup' returned decisions for tasks that are not in the batch: [77]"));

        Map<Long, Decision> decidedBefore = run(steps -> steps
            .withEach("first", (task, _) -> task.id() == 1 ? Decision.filtered("early") : Decision.success())
            .with("all", (_, _) -> Map.of(1L, Decision.filtered("late"), 2L, Decision.filtered("late")))
            .build(), tasks);
        assertThat(decidedBefore).containsEntry(1L, Decision.filtered("early")).containsEntry(2L, Decision.filtered("late"));
    }

    @Test
    void batchStepsAreNotCalledWhenNoTaskIsLeft() {
        AtomicBoolean called = new AtomicBoolean();
        Map<Long, Decision> decisions = run(steps -> steps
            .withEach("filter", (_, _) -> Decision.filtered("no"))
            .prefetch("prefetch", (_, _) -> called.set(true))
            .with("batch", (_, _) -> {
                called.set(true);
                return Map.of();
            })
            .build(), List.of(task(1, "a", 1)));
        assertThat(decisions).containsExactly(Map.entry(1L, Decision.filtered("no")));
        assertThat(called).isFalse();
    }

    @Test
    void parallelRunsBranchesConcurrentlyInsideStepScopesMergesDecisionsAndAttributesWinningStep() {
        CountDownLatch both = new CountDownLatch(2);
        List<Long> scoped = new CopyOnWriteArrayList<>();
        List<String> joined = new CopyOnWriteArrayList<>();
        var addressKey = Pipeline.Context.Key.of("address", String.class);
        var statusKey = Pipeline.Context.Key.of("status", String.class);

        Pipeline<Order> concurrent = Pipeline.<Order>builder()
            .parallel(
                b -> b.doEach("check-status", (task, ctx) -> {
                    scoped.add(TopicScope.requireCurrent().id());
                    both.countDown();
                    assertThat(both.await(10, TimeUnit.SECONDS)).isTrue();
                    ctx.register(task, statusKey, "active");
                }),
                b -> b
                    .prefetch("load-address", (tasks, ctx) -> {
                        both.countDown();
                        assertThat(both.await(10, TimeUnit.SECONDS)).isTrue();
                        for (Task<Order> t : tasks) {
                            ctx.register(t, addressKey, "oslo-" + t.id());
                        }
                    })
                    .withEach("validate-address", (task, ctx) -> {
                        scoped.add(TopicScope.requireCurrent().id());
                        return ctx.require(task, addressKey).startsWith("oslo-")
                            ? Decision.success()
                            : Decision.filtered("bad address");
                    }))
            .doEach("join", (task, ctx) ->
                joined.add(task.id() + ":" + ctx.require(task, statusKey) + ":" + ctx.require(task, addressKey)))
            .build();

        assertThat(concurrent.stepNames()).containsExactly(
            "check-status", "load-address", "validate-address", "join");
        assertThat(concurrent.handle(List.of(task(7, "a", 1)))).containsExactly(Map.entry(7L, Decision.success()));
        assertThat(scoped).containsExactly(7L, 7L);
        assertThat(joined).containsExactly("7:active:oslo-7");

        // TopicScope headers and owner propagate across parallel branches and concurrent per-task virtual threads
        List<String> propagated = new CopyOnWriteArrayList<>();
        io.github.khopland.varde.Varde owner = (io.github.khopland.varde.Varde) java.lang.reflect.Proxy.newProxyInstance(
            io.github.khopland.varde.Varde.class.getClassLoader(),
            new Class<?>[] { io.github.khopland.varde.Varde.class },
            (_, m, _) -> "toString".equals(m.getName()) ? "owner-varde" : null);
        Pipeline<Order> propagating = Pipeline.<Order>builder()
            .parallel(
                b -> b.doEach("p-a", (_, _) -> propagated.add(
                    "p-a:" + TopicScope.headers().get("x-tenant") + ":" + (TopicScope.currentOwner() == owner))),
                b -> b.doEach("p-b", (_, _) -> propagated.add(
                    "p-b:" + TopicScope.headers().get("x-tenant") + ":" + (TopicScope.currentOwner() == owner))))
            .doEachConcurrent("each-c", 2, (t, _) -> propagated.add(
                "e-" + t.id() + ":" + TopicScope.headers().get("x-tenant") + ":" + (TopicScope.currentOwner() == owner)))
            .build();
        TopicScope.callWithOwner(owner, () ->
            TopicScope.callWithHeaders(Map.of("x-tenant", "acme"), () ->
                propagating.handle(List.of(task(1, "a", 1), task(2, "b", 2)))));
        assertThat(propagated).containsExactlyInAnyOrder(
            "p-a:acme:true", "p-a:acme:true",
            "p-b:acme:true", "p-b:acme:true",
            "e-1:acme:true", "e-2:acme:true");

        // Merging decisions across 3 branches + nested parallel: winning severity sets outcomeStep,
        // and a failure in one branch does not abort sibling branches.
        AtomicBoolean siblingCompleted = new AtomicBoolean();
        TestTask<Order> tMerged = task(8, "a", 1);
        TestTask<Order> tRetryWins = task(9, "boom", 1);
        Pipeline<Order> merging = Pipeline.<Order>builder()
            .parallel(List.of(
                b -> b.withEach("ok-branch", (task, _) -> {
                    if (task.id() == 9) {
                        siblingCompleted.set(true);
                    }
                    return Decision.success();
                }),
                b -> b.withEach("filter-branch", (_, _) -> Decision.filtered("skip")),
                b -> b.parallel(
                    nb -> nb.withEach("later-branch", (_, _) -> Decision.later(Duration.ofSeconds(5))),
                    nb -> nb.withEach("retry-branch", (task, _) -> {
                        if ("boom".equals(task.payload().customer())) {
                            throw new IllegalStateException("downstream 503");
                        }
                        return Decision.success();
                    }))))
            .build();

        Map<Long, Decision> merged = merging.handle(List.of(tMerged, tRetryWins));
        assertThat(merged.get(8L)).isEqualTo(Decision.later(Duration.ofSeconds(5)));
        assertThat(tMerged.outcomeStep()).isEqualTo("later-branch");
        assertThat(retryCause(merged.get(9L))).hasMessage("downstream 503");
        assertThat(tRetryWins.outcomeStep()).isEqualTo("retry-branch");
        assertThat(siblingCompleted).isTrue();
    }

    @Test
    void localContextsRunApplyAndCloseInReverseOrderInStandaloneRuns() {
        List<String> events = new ArrayList<>();
        class Tracker implements ClaimContext {
            private final String name;
            private final boolean overrideSecond;

            Tracker(String name, boolean overrideSecond) {
                this.name = name;
                this.overrideSecond = overrideSecond;
                events.add("create:" + name);
            }

            void note(long id) {
                events.add("use:" + name + ":" + id);
            }

            @Override
            public Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) {
                events.add("apply:" + name);
                return overrideSecond ? Map.of(2L, Decision.filtered("overridden")) : Map.of();
            }

            @Override
            public void close() {
                events.add("close:" + name);
            }
        }
        interface First {}
        interface Second {}
        final class FirstCtx extends Tracker implements First {
            FirstCtx() { super("first", false); }
        }
        final class SecondCtx extends Tracker implements Second {
            SecondCtx() { super("second", true); }
        }

        PipelineHandler<Order> handler = orderPipeline(steps -> steps
            .context(First.class, (_, _) -> new FirstCtx())
            .context(Second.class, (_, _) -> new SecondCtx())
            .withEach("use", (task, ctx) -> {
                ((FirstCtx) ctx.require(First.class)).note(task.id());
                ((SecondCtx) ctx.require(Second.class)).note(task.id());
                return Decision.success();
            })
            .build());

        Map<Long, Decision> decisions = run(handler, List.of(task(1, "a", 1), task(2, "b", 2)));

        assertThat(decisions).containsExactly(
            Map.entry(1L, Decision.success()),
            Map.entry(2L, Decision.filtered("overridden")));
        assertThat(events).containsExactly(
            "create:first", "create:second",
            "use:first:1", "use:second:1",
            "use:first:2", "use:second:2",
            "apply:first", "apply:second",
            "close:second", "close:first");
    }

    @Test
    void forTopicBindsSpecOptionsAndSteps() {
        PipelineHandler<Order> handler = Pipeline.forTopic(ORDERS_TOPIC)
            .configure(opts -> opts
                .ordering(Ordering.SINGULAR)
                .batchSize(50)
                .concurrency(2)
                .pollInterval(Duration.ofSeconds(1)))
            .withEach("accept", (_, _) -> Decision.success("ok"))
            .build();

        assertThat(handler.topic()).isEqualTo(ORDERS_TOPIC);
        TopicOptions.Builder optionsBuilder = TopicOptions.builder();
        handler.configure(optionsBuilder);
        TopicOptions options = optionsBuilder.build();
        assertThat(options.ordering()).isEqualTo(Ordering.SINGULAR);
        assertThat(options.batchSize()).isEqualTo(50);
        assertThat(options.concurrency()).isEqualTo(2);
        assertThat(options.pollInterval()).isEqualTo(Duration.ofSeconds(1));
        assertThat(Pipeline.of(handler).stepNames()).containsExactly("accept");
        assertThat(run(handler, List.of(task(1, "a", 1)))).containsExactly(Map.entry(1L, Decision.success("ok")));
    }

    @Test
    void builderValidatesStepsNamesAndDuplicateLocalContexts() {
        assertThatThrownBy(() -> Pipeline.<Order>builder().build())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("at least one step");
        assertThatThrownBy(() -> Pipeline.<Order>builder().withEach("  ", (_, _) -> Decision.success()))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("blank");
        assertThatThrownBy(() -> Pipeline.<Order>builder().parallel(List.of(b -> b.doEach((_, _) -> {}))))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("at least 2");
        assertThatThrownBy(() -> Pipeline.<Order>builder().parallel(_ -> {}, b -> b.doEach((_, _) -> {})))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("at least one step");
        var leakedBranch = new java.util.concurrent.atomic.AtomicReference<Pipeline.Branch<Order>>();
        Pipeline.Builder<Order> atomicBuilder = Pipeline.<Order>builder().doEach("before", (_, _) -> {});
        assertThatThrownBy(() -> atomicBuilder.parallel(
            b -> {
                leakedBranch.set(b);
                b.doEach("partial", (_, _) -> {});
            },
            _ -> {}))
            .isInstanceOf(IllegalArgumentException.class);
        // Failed parallel call leaves the parent builder untouched and closes the leaked branch
        assertThat(atomicBuilder.build().stepNames()).containsExactly("before");
        assertThatThrownBy(() -> leakedBranch.get().doEach("after-close", (_, _) -> {}))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("closed");
        assertThatThrownBy(() -> Pipeline.<Order>builder()
            .context(Sender.class, (_, _) -> new Sender())
            .context(Sender.class, (_, _) -> new Sender())
            .withEach((_, _) -> Decision.success())
            .build())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Duplicate pipeline ClaimContext binding");
    }

    @Test
    void aCancelledTaskLeavesBeforeItsNextStep() {
        List<Long> finished = new ArrayList<>();
        List<TestTask<Order>> tasks = List.of(task(1, "a", 1), task(2, "a", 1));
        Map<Long, Decision> decisions = run(steps -> steps
            .withEach("first", (_, _) -> {
                tasks.getFirst().requestCancel();
                return Decision.success();
            })
            .withEach("second", (task, _) -> {
                finished.add(task.id());
                return Decision.success();
            })
            .build(), tasks);
        assertThat(decisions.get(1L)).isEqualTo(Decision.cancelled());
        assertThat(decisions.get(2L)).isEqualTo(Decision.success());
        assertThat(finished).containsExactly(2L);
    }

    @Test
    void anInterruptKeepsFinishedDecisionsAndRetriesTheRest() {
        try {
            Map<Long, Decision> decisions = run(steps -> steps
                .withEach("work", (task, _) -> {
                    if (task.id() == 2) {
                        Thread.currentThread().interrupt();
                        throw new UncheckedIOException(new IOException("closed by interrupt"));
                    }
                    return Decision.success();
                })
                .build(), List.of(task(1, "a", 1), task(2, "a", 1), task(3, "a", 1)));
            assertThat(decisions.get(1L)).isEqualTo(Decision.success());
            assertThat(retryCause(decisions.get(2L))).isInstanceOf(InterruptedException.class)
                .hasRootCauseMessage("closed by interrupt");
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
        ClaimSender<String> failing = new ClaimSender<>() {
            @Override
            protected void send(List<String> messages) {
                throw down;
            }
        };
        failing.add(tasks.get(0), "one");
        // Task 3 sent nothing, so a failed send is not its problem
        assertThat(((ClaimContext) failing).apply(tasks, decisions))
            .containsExactly(Map.entry(1L, Decision.retry(down)));
    }

    static final TopicRef<Order> NIGHTLY_ORDERS = TopicRef.of("nightly-orders", Order.class);

    static class NightlyOrdersPipelineHandler implements PipelineHandler<Order> {
        @Override
        public TopicRef<Order> topic() {
            return NIGHTLY_ORDERS;
        }

        @Override
        public Pipeline<Order> pipeline(Pipeline.Builder<Order> steps) {
            return steps.withEach((_, _) -> Decision.success()).build();
        }
    }

    @Test
    void topicRefCarriesNameAndPayloadType() {
        NightlyOrdersPipelineHandler handler = new NightlyOrdersPipelineHandler();
        assertThat(handler.topic().name()).isEqualTo("nightly-orders");
        assertThat(handler.topic().payloadType().type()).isEqualTo(Order.class);
    }

    @Test
    void deduplicateAndDeduplicateByKeepLatestAndIgnoreNullKeys() {
        List<TestTask<Order>> byId = List.of(
            TestTask.of("dup", new Order("a", 1)).withId(1),
            TestTask.of("uniq", new Order("b", 2)).withId(2),
            TestTask.of("dup", new Order("c", 3)).withId(3));

        Pipeline<Order> dedupId = Pipeline.<Order>builder().deduplicate().build();
        assertThat(dedupId.stepNames()).containsExactly("deduplicate");
        assertThat(dedupId.handle(new ArrayList<>(byId))).containsExactly(
            Map.entry(1L, Decision.filtered("duplicate in batch")),
            Map.entry(2L, Decision.success()),
            Map.entry(3L, Decision.success()));
        assertThat(byId.getFirst().outcomeStep()).isEqualTo("deduplicate");

        // Out-of-ID-order batch (e.g. priority claim): highest task.id() still wins
        List<TestTask<Order>> outOfOrder = List.of(
            TestTask.of("dup", new Order("newest", 30)).withId(30),
            TestTask.of("dup", new Order("oldest", 10)).withId(10),
            TestTask.of("dup", new Order("middle", 20)).withId(20));
        assertThat(dedupId.handle(new ArrayList<>(outOfOrder))).containsExactly(
            Map.entry(30L, Decision.success()),
            Map.entry(10L, Decision.filtered("duplicate in batch")),
            Map.entry(20L, Decision.filtered("duplicate in batch")));

        // Derived key: null keys remain distinct; duplicate non-null keys filter older tasks; per-task failure stays isolated
        Pipeline<Order> dedupCustomer = Pipeline.<Order>builder()
            .deduplicateBy("by-customer", (task, _) -> {
                if ("boom".equals(task.payload().customer())) {
                    throw new IllegalStateException("bad key");
                }
                return task.payload().customer().isEmpty() ? null : task.payload().customer();
            })
            .build();
        List<TestTask<Order>> byCustomer = List.of(
            task(1, "", 1),
            task(2, "", 2),
            task(3, "ada", 3),
            task(4, "boom", 4),
            task(5, "ada", 5));
        Map<Long, Decision> res = dedupCustomer.handle(new ArrayList<>(byCustomer));
        assertThat(res.get(1L)).isEqualTo(Decision.success());
        assertThat(res.get(2L)).isEqualTo(Decision.success());
        assertThat(res.get(3L)).isEqualTo(Decision.filtered("duplicate in batch"));
        assertThat(byCustomer.get(2).outcomeStep()).isEqualTo("by-customer");
        assertThat(retryCause(res.get(4L))).hasMessage("bad key");
        assertThat(res.get(5L)).isEqualTo(Decision.success());
    }

    @Test
    void skipIfSupportsUnnamedNamedAndExplicitReason() {
        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .skipIf((task, _) -> task.payload().cents() < 0)
            .skipIf("zero", (task, _) -> task.payload().cents() == 0)
            .skipIf("known", "unknown customer", (task, _) -> "ghost".equals(task.payload().customer()))
            .build();

        assertThat(pipeline.stepNames()).containsExactly("step-1", "zero", "known");
        Map<Long, Decision> res = pipeline.handle(List.of(
            task(1, "ada", -1),
            task(2, "ada", 0),
            task(3, "ghost", 10),
            task(4, "ada", 10)));
        assertThat(res).containsExactly(
            Map.entry(1L, Decision.filtered("step-1")),
            Map.entry(2L, Decision.filtered("zero")),
            Map.entry(3L, Decision.filtered("unknown customer")),
            Map.entry(4L, Decision.success()));
    }

    @Test
    void doEachContinuesWithoutReturningDecisionAndIsolatesFailures() {
        List<String> seen = new ArrayList<>();
        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .doEach((task, ctx) -> {
                if ("boom".equals(task.payload().customer())) {
                    throw new IllegalStateException("enrich failed");
                }
                ctx.register(task, Cents.class, new Cents(task.payload().cents() * 2));
            })
            .doEach("record", (task, ctx) -> seen.add(task.identifier() + ":" + ctx.require(task, Cents.class).value()))
            .build();

        assertThat(pipeline.stepNames()).containsExactly("step-1", "record");
        Map<Long, Decision> res = pipeline.handle(List.of(
            task(1, "ada", 10),
            task(2, "boom", 20),
            task(3, "bo", 30)));
        assertThat(res.get(1L)).isEqualTo(Decision.success());
        assertThat(retryCause(res.get(2L))).hasMessage("enrich failed");
        assertThat(res.get(3L)).isEqualTo(Decision.success());
        assertThat(seen).containsExactly("order-1:20", "order-3:60");
    }

    @Test
    void contextRequireGivesCrossScopeHintWhenRegisteredInOtherScope() {
        record BatchTag(String name) {}
        record TaskTag(String name) {}

        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .prefetch((tasks, ctx) -> {
                ctx.register(BatchTag.class, new BatchTag("b"));
                ctx.register(tasks.getFirst(), TaskTag.class, new TaskTag("t"));
            })
            .withEach((task, ctx) -> {
                assertThatThrownBy(() -> ctx.require(TaskTag.class))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("registered per-task")
                    .hasMessageContaining("require(task, TaskTag.class)");
                assertThatThrownBy(() -> ctx.require(task, BatchTag.class))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("registered batch-wide")
                    .hasMessageContaining("require(BatchTag.class)");
                return Decision.success();
            })
            .build();

        assertThat(pipeline.handle(List.of(task(1, "ada", 1)))).containsExactly(Map.entry(1L, Decision.success()));
    }

    @Test
    void stepScopesOpenAroundBatchAndPerTaskStepsAndReportErrors() {
        List<String> events = new CopyOnWriteArrayList<>();
        Task<Order> observed = new ForwardingTask<>() {
            private final TestTask<Order> delegate = task(1, "ada", 10);

            @Override
            protected Task<?> delegate() {
                return delegate;
            }

            @Override
            public VardeObserver.Scope openStepScope(String stepName) {
                events.add("open:" + stepName);
                return new VardeObserver.Scope() {
                    @Override
                    public void onError(Throwable error) {
                        events.add("error:" + stepName + ":" + error.getMessage());
                    }

                    @Override
                    public void close() {
                        events.add("close:" + stepName);
                    }
                };
            }
        };

        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .prefetch("load", (_, _) -> events.add("run:load"))
            .doEach("enrich", (_, _) -> events.add("run:enrich"))
            .parallel(
                b -> b.doEach("fanout-a", (_, _) -> events.add("run:fanout-a")),
                b -> b.doEach("fanout-b", (_, _) -> events.add("run:fanout-b")))
            .withEach("fail", (_, _) -> {
                throw new IllegalStateException("kaboom");
            })
            .build();

        Map<Long, Decision> res = pipeline.handle(List.of(observed));
        assertThat(retryCause(res.get(1L))).hasMessage("kaboom");
        assertThat(events.subList(0, 6)).containsExactly(
            "open:load", "run:load", "close:load",
            "open:enrich", "run:enrich", "close:enrich");
        assertThat(events.subList(6, 12)).containsExactlyInAnyOrder(
            "open:fanout-a", "run:fanout-a", "close:fanout-a",
            "open:fanout-b", "run:fanout-b", "close:fanout-b");
        assertThat(events.subList(12, 15)).containsExactly(
            "open:fail", "error:fail:kaboom", "close:fail");
    }

    @Test
    void sameKeyPushAndOnCommitStageForActiveTasksOnly() throws Exception {
        List<String> committed = new ArrayList<>();
        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .skipIf("empty", (task, _) -> task.payload().cents() <= 0)
            .doEach((task, ctx) -> ctx.register(task, Cents.class, new Cents(task.payload().cents())))
            .onCommit("save", (_, task, ctx) -> committed.add(task.identifier() + ":" + ctx.require(task, Cents.class).value()))
            .sameKey(NOTIFY_TOPIC)
            .sameKey(RECEIPTS_TOPIC, (task, ctx) ->
                ctx.require(task, Cents.class).value() >= 100 ? "big:" + task.payload().customer() : null)
            .push("custom-push", (task, _) ->
                "ada".equals(task.payload().customer())
                    ? TaskDraft.builder(RECEIPTS_TOPIC, "vip-" + task.identifier()).payload("vip").build()
                    : null)
            .build();

        assertThat(pipeline.stepNames()).containsExactly(
            "empty", "step-2", "save", "push:notify", "push:receipts", "custom-push");

        TestTask<Order> t1 = task(1, "ada", 150);
        TestTask<Order> t2 = task(2, "bo", 50);
        TestTask<Order> t3 = task(3, "ada", 0);
        Map<Long, Decision> res = pipeline.handle(List.of(t1, t2, t3));

        assertThat(res).containsExactly(
            Map.entry(1L, Decision.success()),
            Map.entry(2L, Decision.success()),
            Map.entry(3L, Decision.filtered("empty")));

        assertThat(t1.stagedPushes(NOTIFY_TOPIC)).extracting(TaskDraft::identifier).containsExactly("order-1");
        assertThat(t1.stagedPushes(RECEIPTS_TOPIC))
            .extracting(TaskDraft::identifier, TaskDraft::payload)
            .containsExactly(
                org.assertj.core.groups.Tuple.tuple("order-1", "big:ada"),
                org.assertj.core.groups.Tuple.tuple("vip-order-1", "vip"));
        assertThat(t2.stagedPushes(NOTIFY_TOPIC)).extracting(TaskDraft::identifier).containsExactly("order-2");
        assertThat(t2.stagedPushes(RECEIPTS_TOPIC)).isEmpty();
        assertThat(t3.stagedPushes()).isEmpty();
        assertThat(t3.commitHooks()).isEmpty();

        t1.commitHooks().getFirst().onCommit(null);
        t2.commitHooks().getFirst().onCommit(null);
        assertThat(committed).containsExactly("order-1:150", "order-2:50");
    }

    @Test
    void topicHandlerFactoriesBindRefsAndOptions() throws Exception {
        TopicHandler<Order> single = TopicHandler.of(
            ORDERS_TOPIC,
            opts -> opts.concurrency(6).batchSize(25),
            task -> Decision.success(task.payload().customer()));
        TopicHandler<Void> key = TopicHandler.of(
            NOTIFY_TOPIC,
            opts -> opts.ordering(Ordering.SINGULAR),
            task -> Decision.success("key:" + task.identifier()));
        BatchTopicHandler<String> batch = BatchTopicHandler.of(
            RECEIPTS_TOPIC,
            opts -> opts.batchSize(40),
            tasks -> Map.of(tasks.getFirst().id(), Decision.success("batch")));

        assertThat(single.topic()).isEqualTo(ORDERS_TOPIC);
        assertThat(key.topic()).isEqualTo(NOTIFY_TOPIC);
        assertThat(batch.topic()).isEqualTo(RECEIPTS_TOPIC);

        TopicOptions.Builder singleOpts = TopicOptions.builder();
        single.configure(singleOpts);
        assertThat(singleOpts.build().concurrency()).isEqualTo(6);
        assertThat(singleOpts.build().batchSize()).isEqualTo(25);

        TopicOptions.Builder keyOpts = TopicOptions.builder();
        key.configure(keyOpts);
        assertThat(keyOpts.build().ordering()).isEqualTo(Ordering.SINGULAR);

        TopicOptions.Builder batchOpts = TopicOptions.builder();
        batch.configure(batchOpts);
        assertThat(batchOpts.build().batchSize()).isEqualTo(40);

        assertThat(single.handle(task(1, "ada", 1))).isEqualTo(Decision.success("ada"));
        assertThat(key.handle(TestTask.of("k-1", (Void) null))).isEqualTo(Decision.success("key:k-1"));
        assertThat(batch.handle(List.of(TestTask.of("r-1", "x").withId(9)))).containsEntry(9L, Decision.success("batch"));
    }

    @Test
    void keysTellValuesOfOneTypeApartAndMissesSayWhereTheValueIs() {
        var payer = Pipeline.Context.Key.of("payer", String.class);
        var recipient = Pipeline.Context.Key.of("recipient", String.class);
        var source = Pipeline.Context.Key.of("source", String.class);

        assertThat(payer).isEqualTo(Pipeline.Context.Key.of("payer", String.class)).isNotEqualTo(recipient);
        assertThatThrownBy(() -> Pipeline.Context.Key.of("  ", String.class))
            .isInstanceOf(IllegalArgumentException.class);

        List<String> observed = new ArrayList<>();
        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .prefetch((tasks, ctx) -> {
                ctx.register(String.class, "no key");
                ctx.register(source, "batch-src");
                assertThatThrownBy(() -> ctx.register(source, "dup"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("key 'source'");
                for (Task<Order> t : tasks) {
                    ctx.register(t, payer, "payer-" + t.payload().customer());
                    ctx.register(t, recipient, "rcpt-" + t.payload().cents());
                    assertThatThrownBy(() -> ctx.register(t, payer, "dup"))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("key 'payer'");
                }
            })
            .withEach((task, ctx) -> {
                assertThat(ctx.require(String.class)).isEqualTo("no key");
                assertThat(ctx.require(source)).isEqualTo("batch-src");
                assertThat(ctx.probe(Pipeline.Context.Key.of("missing", String.class))).isEmpty();
                assertThat(ctx.probe(task, Pipeline.Context.Key.of("missing", String.class))).isEmpty();
                observed.add(ctx.require(task, payer) + "->" + ctx.require(task, recipient));

                assertThatThrownBy(() -> ctx.require(payer))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("key 'payer'")
                    .hasMessageContaining("registered per-task")
                    .hasMessageContaining("require(task, key)");
                assertThatThrownBy(() -> ctx.require(task, source))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("key 'source'")
                    .hasMessageContaining("registered batch-wide")
                    .hasMessageContaining("require(key)");
                return Decision.success();
            })
            .build();

        assertThat(pipeline.handle(List.of(task(1, "ada", 10), task(2, "bo", 20))))
            .containsExactly(Map.entry(1L, Decision.success()), Map.entry(2L, Decision.success()));
        assertThat(observed).containsExactly("payer-ada->rcpt-10", "payer-bo->rcpt-20");
    }

    @Test
    void stepAttributionRecordsDecidingStepForDecisionsAndFailures() {
        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .skipIf("empty-check", (task, _) -> task.payload().cents() == 0)
            .withEach("wait-dep", (task, _) ->
                "hold".equals(task.payload().customer())
                    ? Decision.suspend("waiting")
                    : Decision.success())
            .withEach("explode-each", (task, _) -> {
                if ("boom".equals(task.payload().customer())) {
                    throw new IllegalStateException("bad customer");
                }
                return Decision.success();
            })
            .prefetch("bulk-load", (tasks, _) -> {
                if (tasks.stream().anyMatch(t -> "bulk-boom".equals(t.payload().customer()))) {
                    throw new IllegalStateException("bulk failed");
                }
            })
            .build();

        TestTask<Order> tFiltered = task(1, "ada", 0);
        TestTask<Order> tSuspended = task(2, "hold", 10);
        TestTask<Order> tEachFail = task(3, "boom", 10);
        TestTask<Order> tOk = task(4, "ada", 10);
        pipeline.handle(List.of(tFiltered, tSuspended, tEachFail, tOk));

        assertThat(tFiltered.outcomeStep()).isEqualTo("empty-check");
        assertThat(tSuspended.outcomeStep()).isEqualTo("wait-dep");
        assertThat(tEachFail.outcomeStep()).isEqualTo("explode-each");
        assertThat(tOk.outcomeStep()).isNull();

        TestTask<Order> tPreFiltered = task(5, "ada", 0);
        TestTask<Order> tBulkFail = task(6, "bulk-boom", 10);
        pipeline.handle(List.of(tPreFiltered, tBulkFail));
        assertThat(tPreFiltered.outcomeStep()).isEqualTo("empty-check");
        assertThat(tBulkFail.outcomeStep()).isEqualTo("bulk-load");
    }

    @Test
    void onCommitBatchRegistersLocalContextOnlyWhenUsed() {
        Pipeline<Order> plain = Pipeline.<Order>builder()
            .doEach((_, _) -> {})
            .build();
        assertThat(plain.localContexts()).isEmpty();

        Pipeline<Order> withBatchCommit = Pipeline.<Order>builder()
            .onCommitBatch("write-all", (_, _, _) -> {})
            .build();
        assertThat(withBatchCommit.localContexts()).hasSize(1);
        assertThat(withBatchCommit.stepNames()).containsExactly("write-all");
    }

    @Test
    void withEachConcurrentAndDoEachConcurrentBoundInFlightAndIsolateFailures() {
        var inFlight = new AtomicInteger();
        var peakInFlight = new AtomicInteger();
        var twoEntered = new CountDownLatch(2);
        var fetchedKey = Pipeline.Context.Key.of("fetched", String.class);

        assertThatThrownBy(() -> Pipeline.<Order>builder().stepConcurrency(0))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Pipeline.<Order>builder().withEachConcurrent("bad", 0, (_, _) -> Decision.success()))
            .isInstanceOf(IllegalArgumentException.class);

        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .stepConcurrency(2)
            .withEachConcurrent("fetch", (task, ctx) -> {
                int cur = inFlight.incrementAndGet();
                peakInFlight.accumulateAndGet(cur, Math::max);
                try {
                    twoEntered.countDown();
                    assertThat(twoEntered.await(5, TimeUnit.SECONDS)).isTrue();
                    if ("skip".equals(task.payload().customer())) {
                        return Decision.filtered("skipped");
                    }
                    if ("boom".equals(task.payload().customer())) {
                        throw new IllegalStateException("http 503");
                    }
                    ctx.register(task, fetchedKey, "ok:" + task.payload().customer());
                    return Decision.success();
                } finally {
                    inFlight.decrementAndGet();
                }
            })
            .doEachConcurrent("post", 3, (task, ctx) ->
                ctx.register(task, String.class, ctx.require(task, fetchedKey) + "!"))
            .withEach("verify", (task, ctx) ->
                Decision.success(ctx.require(task, String.class)))
            .build();

        List<TestTask<Order>> batch = List.of(
            task(1, "ada", 10),
            task(2, "bo", 20),
            task(3, "skip", 30),
            task(4, "boom", 40),
            task(5, "cy", 50),
            task(6, "di", 60));

        Map<Long, Decision> res = pipeline.handle(List.copyOf(batch));

        assertThat(peakInFlight.get()).isEqualTo(2);
        assertThat(res.get(1L)).isEqualTo(Decision.success("ok:ada!"));
        assertThat(res.get(2L)).isEqualTo(Decision.success("ok:bo!"));
        assertThat(res.get(3L)).isEqualTo(Decision.filtered("skipped"));
        assertThat(retryCause(res.get(4L))).hasMessage("http 503");
        assertThat(res.get(5L)).isEqualTo(Decision.success("ok:cy!"));
        assertThat(res.get(6L)).isEqualTo(Decision.success("ok:di!"));

        assertThat(batch.get(2).outcomeStep()).isEqualTo("fetch");
        assertThat(batch.get(3).outcomeStep()).isEqualTo("fetch");
        assertThat(batch.get(0).outcomeStep()).isNull();
    }

    @Test
    void withEachConcurrentInterruptsWorkersWhenBatchThreadIsInterrupted() throws Exception {
        var bothRunning = new CountDownLatch(2);
        var never = new CountDownLatch(1);
        Pipeline<Order> pipeline = Pipeline.<Order>builder()
            .withEachConcurrent("slow-api", 2, (_, _) -> {
                bothRunning.countDown();
                never.await();
                return Decision.success();
            })
            .build();

        TestTask<Order> t1 = task(1, "ada", 10);
        TestTask<Order> t2 = task(2, "bo", 20);
        var resultRef = new java.util.concurrent.atomic.AtomicReference<Map<Long, Decision>>();
        Thread runner = new Thread(() -> resultRef.set(pipeline.handle(List.of(t1, t2))));
        runner.start();
        assertThat(bothRunning.await(5, TimeUnit.SECONDS)).isTrue();
        runner.interrupt();
        runner.join(5_000);

        assertThat(runner.isAlive()).isFalse();
        Map<Long, Decision> res = resultRef.get();
        assertThat(retryCause(res.get(1L))).isInstanceOf(InterruptedException.class);
        assertThat(retryCause(res.get(2L))).isInstanceOf(InterruptedException.class);
        assertThat(t1.outcomeStep()).isEqualTo("slow-api");
        assertThat(t2.outcomeStep()).isEqualTo("slow-api");
    }
}
