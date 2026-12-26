package io.github.khopland.varde.workflow;

import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.KeyTopicSpec;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.workflow.Node.Await;
import io.github.khopland.varde.workflow.Node.AwaitChild;
import io.github.khopland.varde.workflow.Node.Body;
import io.github.khopland.varde.workflow.Node.Call;
import io.github.khopland.varde.workflow.Node.Child;
import io.github.khopland.varde.workflow.Node.Code;
import io.github.khopland.varde.workflow.Node.Expected;
import io.github.khopland.varde.workflow.Node.Fork;
import io.github.khopland.varde.workflow.Node.Items;
import io.github.khopland.varde.workflow.Node.Patch;
import io.github.khopland.varde.workflow.Node.When;
import java.lang.reflect.ParameterizedType;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * The steps of a workflow, built with {@link #forSpec(Class)} or in {@link WorkflowHandler#workflow}. A run records each
 * step that it completes in Postgres, and does not run that step again after a crash, a retry or a wait.
 *
 * @param <I> the input of a run
 * @param <O> what a run returns, {@link Void} for nothing
 */
@Experimental
public final class Workflow<I, O> implements WorkflowHandler<I, O> {

    private static final ScopedValue<String> IDEMPOTENCY_KEY = ScopedValue.newInstance();
    private static final Pattern ITEM = Pattern.compile("\\[\\d+]");
    /** What steps record beside their own entry, under their path. */
    private static final Set<String> PARTS = Set.of("start", "items", "poll");

    /** A workflow as a plain method, see {@link FlowHandler}. */
    @FunctionalInterface
    public interface Method<I, O> {
        @Nullable O run(I input, Flow flow) throws Exception;
    }

    private final @Nullable Class<? extends WorkflowSpec<I, O>> spec;
    private final @Nullable WorkflowDescriptor<I, O> descriptor;
    private final Consumer<WorkflowOptions.Builder> options;
    /** What the workflow does instead of the nodes, if it is a plain method. */
    private final @Nullable Method<I, O> method;
    private final List<Node<I>> nodes;
    private final RunStep<I, O> output;
    private final List<StepDescriptor> stepGraph;
    private final Set<String> paths = new HashSet<>();
    private final Map<String, Class<?>> signals = new ConcurrentSkipListMap<>();

    private Workflow(Builder<I, O> builder, @Nullable Method<I, O> method, RunStep<I, O> output) {
        this.spec = builder.spec;
        this.descriptor = builder.descriptor;
        this.method = method;
        this.options = builder.options;
        this.nodes = builder.nodes();
        this.output = output;
        this.stepGraph = Node.describe(nodes, "", new int[1]);
        addPaths(stepGraph);
        addSignals(nodes);
    }

    private void addPaths(List<StepDescriptor> steps) {
        steps.forEach(step -> {
            paths.add(step.path());
            addPaths(step.children());
        });
    }

    private void addSignals(List<Node<I>> some) {
        for (Node<I> node : some) {
            if (node.body instanceof Await<I> await) {
                await.signals().forEach(expected -> signals.putIfAbsent(expected.signal(), expected.type()));
            }
            node.branches.forEach(this::addSignals);
        }
    }

    /** Whether a step of this workflow has this path in a journal, where an item has its number. */
    boolean hasPath(String journalPath) {
        String path = ITEM.matcher(journalPath).replaceAll("[*]");
        if (paths.contains(path)) {
            return true;
        }
        int slash = path.lastIndexOf('/');
        return slash > 0 && PARTS.contains(path.substring(slash + 1)) && paths.contains(path.substring(0, slash));
    }

    /** The signals that the steps wait for, by name. Of a method, those that a run on this node has got to. */
    Map<String, Class<?>> signals() {
        return Collections.unmodifiableMap(signals);
    }

    /** Remembers a signal that a method waits for. */
    void expect(String signal, Class<?> type) {
        signals.put(signal, type);
    }

    /** Builds the workflow of a spec without a handler class of its own. */
    public static <I, O> Builder<I, O> forSpec(Class<? extends WorkflowSpec<I, O>> spec) {
        WorkflowDescriptor.resolve(spec);
        return new Builder<>(spec, null);
    }

    /** Builds a workflow that no class stands for. Start it by its name. */
    public static <I, O> Builder<I, O> named(String name, TypeRef<I> inputType, TypeRef<O> outputType) {
        return new Builder<>(null, new WorkflowDescriptor<>(SpecResolver.requireName(name, "workflow"),
            Objects.requireNonNull(inputType, "inputType"), Objects.requireNonNull(outputType, "outputType")));
    }

    /** Runs a workflow in memory, for unit tests. */
    public static <I, O> WorkflowRunner<I, O> runner(WorkflowHandler<I, O> handler) {
        return new WorkflowRunner<>(handler);
    }

    /** The idempotency key of the step that runs on this thread, if any. */
    public static Optional<String> currentIdempotencyKey() {
        return IDEMPOTENCY_KEY.isBound() ? Optional.of(IDEMPOTENCY_KEY.get()) : Optional.empty();
    }

    static <R extends @Nullable Object> R withIdempotencyKey(String key, ScopedValue.CallableOp<R, Exception> code)
        throws Exception {
        return ScopedValue.where(IDEMPOTENCY_KEY, key).call(code);
    }

    @Override
    public @Nullable Class<? extends WorkflowSpec<I, O>> workflowSpec() {
        return spec;
    }

    @Override
    public void configure(WorkflowOptions.Builder builder) {
        options.accept(builder);
    }

    @Override
    public Workflow<I, O> workflow(Builder<I, O> steps) {
        return this;
    }

    /** The steps, as a tree. Empty for a {@linkplain Builder#method plain method}, whose steps show only when it runs. */
    public List<StepDescriptor> stepGraph() {
        return stepGraph;
    }

    List<Node<I>> nodes() {
        return nodes;
    }

    @Nullable Method<I, O> method() {
        return method;
    }

    @Nullable WorkflowDescriptor<I, O> descriptor() {
        return descriptor;
    }

    RunStep<I, O> output() {
        return output;
    }

    /** Names a value in a {@link Context}, to tell values of one class apart or to say what a generic one holds. */
    public record Key<C>(@Nullable String name, TypeRef<C> type) {

        public static <C> Key<C> of(String name, Class<C> type) {
            return of(name, TypeRef.of(type));
        }

        public static <C> Key<C> of(String name, TypeRef<C> type) {
            return new Key<>(Checks.notBlank(name, "name"), type);
        }

        /** The key of the values that have none. */
        static <C> Key<C> of(Class<C> type) {
            return of(TypeRef.of(type));
        }

        static <C> Key<C> of(TypeRef<C> type) {
            return new Key<>(null, type);
        }

        Class<?> rawClass() {
            return Values.rawClass(type.type());
        }

        String slot() {
            return name == null ? rawClass().getName() : rawClass().getName() + Journal.VALUE + name;
        }

        @Override
        public String toString() {
            return name == null ? rawClass().getName() : rawClass().getName() + " '" + name + "'";
        }
    }

    /** A run at one of its steps. */
    public interface Run<I> {
        UUID id();

        String workflowName();

        String businessKey();

        /** How often the run has started from the beginning, by {@code continueAsNew} or an operator. */
        int generation();

        /** {@link WorkflowOptions#version} when the run started. */
        int workflowVersion();

        /** The input, which is null only if the run was started with null. */
        I input();

        /** The headers that the run was started with, and those it got from what started it. They stay the same. */
        default Map<String, String> headers() {
            return Map.of();
        }

        /** The header of a key, or empty if the run doesn't have it. */
        default <V> Optional<V> header(HeaderKey<V> key) {
            return Optional.ofNullable(headers().get(key.name())).map(key::decode);
        }

        /** The same key each time this run is at this step: {@code workflow/run/step}. */
        String idempotencyKey();

        /** The engine's time. */
        Instant now();

        /** The same id each time this run is at this step. */
        UUID uuid();

        boolean isCancelRequested();

        Optional<String> cancelReason();
    }

    /**
     * The values that a step can use. A step's result, and what it registers for a run, is stored with the step and is there
     * for all later steps of that run. What is registered without a run is shared by the batch and lost when the runs wait.
     */
    public static final class Context {
        private final Scope shared = new Scope(null);

        Context() {}

        public <C> void register(Class<C> type, C value) {
            register(Key.of(type), value);
        }

        public <C> void register(Key<C> key, C value) {
            shared.put(key.slot(), Objects.requireNonNull(value, "value"));
        }

        public <C> Optional<C> probe(Class<C> type) {
            return probe(Key.of(type));
        }

        public <C> Optional<C> probe(Key<C> key) {
            return Optional.ofNullable(shared.get(key));
        }

        public <C> C require(Class<C> type) {
            return require(Key.of(type));
        }

        public <C> C require(Key<C> key) {
            return probe(key).orElseThrow(() -> new IllegalStateException("Nothing registered " + key
                + " for the batch; if a step produced it for a run, use require(run, ...)"));
        }

        public <C> void register(Run<?> run, Class<C> type, C value) {
            register(run, Key.of(type), value);
        }

        public <C> void register(Run<?> run, Key<C> key, C value) {
            Visit.of(run).register(key, Objects.requireNonNull(value, "value"));
        }

        public <C> Optional<C> probe(Run<?> run, Class<C> type) {
            return probe(run, Key.of(type));
        }

        public <C> Optional<C> probe(Run<?> run, Key<C> key) {
            return Optional.ofNullable(Visit.of(run).scope.get(key));
        }

        public <C> C require(Run<?> run, Class<C> type) {
            return require(run, Key.of(type));
        }

        public <C> C require(Run<?> run, Key<C> key) {
            return probe(run, key).orElseThrow(() -> new IllegalStateException("No step of run " + run.id()
                + " has produced " + key + (shared.get(key) != null ? "; it is registered for the batch, use require(...)" : "")));
        }

        /** Publishes what {@link RunHandle#query} answers, at once. */
        public void publish(Run<?> run, Object value) {
            Visit.of(run).publish(value.getClass(), value);
        }

        public void clearState(Run<?> run, Class<?> stateType) {
            Visit.of(run).publish(stateType, null);
        }
    }

    @FunctionalInterface
    public interface RunStep<I, V> {
        @Nullable V run(Run<I> run, Context ctx) throws Exception;
    }

    @FunctionalInterface
    public interface RunAction<I> {
        void run(Run<I> run, Context ctx) throws Exception;
    }

    @FunctionalInterface
    public interface RunTxStep<I, V> {
        @Nullable V run(Connection conn, Run<I> run, Context ctx) throws Exception;
    }

    @FunctionalInterface
    public interface RunTxAction<I> {
        void run(Connection conn, Run<I> run, Context ctx) throws Exception;
    }

    @FunctionalInterface
    public interface RunErrorHandler<I> {
        WorkflowDecision handle(Run<I> run, Context ctx, WorkflowError error) throws Exception;
    }

    /** Returns the results by run id. */
    @FunctionalInterface
    public interface BatchStep<I, V> {
        Map<UUID, V> run(List<Run<I>> runs, Context ctx) throws Exception;
    }

    @FunctionalInterface
    public interface BatchAction<I> {
        void run(List<Run<I>> runs, Context ctx) throws Exception;
    }

    /** Returns the results by run id. */
    @FunctionalInterface
    public interface BatchTxStep<I, V> {
        Map<UUID, V> run(Connection conn, List<Run<I>> runs, Context ctx) throws Exception;
    }

    @FunctionalInterface
    public interface BatchTxAction<I> {
        void run(Connection conn, List<Run<I>> runs, Context ctx) throws Exception;
    }

    @FunctionalInterface
    public interface SignalFilter<I, S> {
        boolean test(Run<I> run, S signal);
    }

    /**
     * Adds steps. A method that takes a class stores the result under it; one that takes a {@link Key} stores it under that.
     * {@code retry}, {@code timeout} and the like apply to the step before them.
     */
    public abstract static class StepBuilder<I, SELF extends StepBuilder<I, SELF>> {
        private final List<Node<I>> nodes = new ArrayList<>();

        StepBuilder() {}

        @SuppressWarnings("unchecked")
        private SELF self() {
            return (SELF) this;
        }

        private SELF add(String name, String kind, Body<I> body, @Nullable Key<?> output, List<List<Node<I>>> branches) {
            nodes.add(new Node<>(name, kind, body, output, branches));
            return self();
        }

        final SELF call(String name, String kind, @Nullable Key<?> output, RunStep<I, ?> fn) {
            return call(name, kind, output, false, (_, runs, ctx) -> fn.run(runs.getFirst(), ctx));
        }

        private SELF call(String name, String kind, @Nullable Key<?> output, boolean pure, Code<I> code) {
            return add(name, kind, new Call<>(code, false, false, pure), output, List.of());
        }

        private SELF batch(String name, String kind, @Nullable Key<?> output, BatchStep<I, ?> fn) {
            return add(name, kind, new Call<>((_, runs, ctx) -> fn.run(runs, ctx), true, false, false), output, List.of());
        }

        List<Node<I>> nodes() {
            return List.copyOf(nodes);
        }

        /** Runs once for each run, for the runs of a batch at the same time. */
        public <V> SELF step(String name, Class<V> resultType, RunStep<I, V> fn) {
            return step(name, Key.of(resultType), fn);
        }

        public <V> SELF step(String name, Key<V> key, RunStep<I, V> fn) {
            return call(name, "STEP", key, fn);
        }

        public SELF doStep(String name, RunAction<I> fn) {
            return call(name, "STEP", null, (run, ctx) -> {
                fn.run(run, ctx);
                return null;
            });
        }

        /** A step that decides how the run goes on. */
        public SELF with(String name, RunStep<I, WorkflowDecision> fn) {
            return call(name, "DECISION", null, fn);
        }

        /** Runs once for all runs of the batch that are at this step. */
        public <V> SELF stepBatch(String name, Class<V> resultType, BatchStep<I, V> fn) {
            return stepBatch(name, Key.of(resultType), fn);
        }

        public <V> SELF stepBatch(String name, Key<V> key, BatchStep<I, V> fn) {
            return batch(name, "STEP_BATCH", key, fn);
        }

        public SELF doBatch(String name, BatchAction<I> fn) {
            return batch(name, "STEP_BATCH", null, (runs, ctx) -> {
                fn.run(runs, ctx);
                return Map.of();
            });
        }

        /** A batch step that decides how each run goes on. A run that is not in the map continues. */
        public SELF withBatch(String name, BatchStep<I, WorkflowDecision> fn) {
            return batch(name, "DECISION_BATCH", null, fn);
        }

        /** Loads what the following steps need, for all runs that have one of them to do. It is not recorded. */
        public SELF prefetch(String name, BatchAction<I> fn) {
            return add(name, "PREFETCH", new Call<>((_, runs, ctx) -> {
                fn.run(runs, ctx);
                return Map.of();
            }, true, false, true), null, List.of());
        }

        /** Runs in the transaction that records the step, so that its SQL takes effect exactly once. */
        public <V> SELF transact(String name, Class<V> resultType, RunTxStep<I, V> fn) {
            return transact(name, Key.of(resultType), fn);
        }

        public <V> SELF transact(String name, Key<V> key, RunTxStep<I, V> fn) {
            return transact(name, (Key<?>) key, false, (conn, runs, ctx) -> fn.run(conn, runs.getFirst(), ctx));
        }

        public SELF transactVoid(String name, RunTxAction<I> fn) {
            return transact(name, null, false, (conn, runs, ctx) -> {
                fn.run(conn, runs.getFirst(), ctx);
                return null;
            });
        }

        /** One transaction for all runs that are at this step, or one for each run if that fails. */
        public <V> SELF transactBatch(String name, Class<V> resultType, BatchTxStep<I, V> fn) {
            return transactBatch(name, Key.of(resultType), fn);
        }

        public <V> SELF transactBatch(String name, Key<V> key, BatchTxStep<I, V> fn) {
            return transact(name, (Key<?>) key, true, fn::run);
        }

        public SELF transactBatchVoid(String name, BatchTxAction<I> fn) {
            return transact(name, null, true, (conn, runs, ctx) -> {
                fn.run(conn, runs, ctx);
                return Map.of();
            });
        }

        private SELF transact(String name, @Nullable Key<?> output, boolean batch, TxCode<I> code) {
            return add(name, batch ? "TRANSACT_BATCH" : "TRANSACT", new Call<>(
                (conn, runs, ctx) -> code.run(Objects.requireNonNull(conn), runs, ctx), batch, true, false), output, List.of());
        }

        public SELF sleep(String name, Duration duration) {
            Checks.notNegative(duration, "duration");
            return sleep(name, (_, _) -> duration);
        }

        public SELF sleep(String name, RunStep<I, Duration> duration) {
            return sleepUntil(name, (run, ctx) -> run.now().plus(Objects.requireNonNull(duration.run(run, ctx), "duration")));
        }

        public SELF sleepUntil(String name, RunStep<I, Instant> time) {
            return add(name, "SLEEP", new Await<>(List.of(), time), null, List.of());
        }

        /** Waits for a signal of this type, which {@link #where} can select and {@link #timeout} can give up on. */
        public <S> SELF await(String name, Class<S> signalType) {
            return await(name, Key.of(signalType));
        }

        public <S> SELF await(String name, Class<S> signalType, Duration timeout) {
            return await(name, signalType).timeout(timeout);
        }

        public <S> SELF await(String name, Key<S> key) {
            return add(name, "AWAIT_SIGNAL",
                new Await<>(List.of(new Expected<>(SpecResolver.resolveName(key.rawClass()), key.rawClass(), (_, _) -> true)), null),
                key, List.of());
        }

        /** Waits for the first of several signals and timers, and stores a {@link WaitResult}. */
        public SELF awaitAny(String name, Wait... waits) {
            return awaitAny(name, Key.of(WaitResult.class), waits);
        }

        public SELF awaitAny(String name, Key<WaitResult> key, Wait... waits) {
            return add(name, "AWAIT_ANY", Await.any(waits), key, List.of());
        }

        public SELF when(String name, RunStep<I, Boolean> condition, Consumer<BranchBuilder<I>> then) {
            return when(name, condition, then, _ -> {});
        }

        public SELF when(
            String name, RunStep<I, Boolean> condition, Consumer<BranchBuilder<I>> then, Consumer<BranchBuilder<I>> otherwise
        ) {
            return add(name, "WHEN", new When<>(condition), null, List.of(branch(then), branch(otherwise)));
        }

        /**
         * Changes the steps here without changing what runs that have already gone past do. A run that gets here with this
         * code runs {@code steps}; one that had done a step after this point before the change was deployed runs nothing
         * here. The run records which, under {@code changeId}, and keeps to it.
         */
        public SELF patched(String changeId, Consumer<BranchBuilder<I>> steps) {
            return patched(changeId, steps, _ -> {});
        }

        /**
         * Like {@link #patched(String, Consumer)}, but a run that had gone past runs {@code before}: the steps that were here
         * before the change. Their steps keep the paths they had, and so do those of {@code steps}: when no run needs
         * {@code before} any more, replace the patch with {@code steps}. A step may be in both, with other code.
         */
        public SELF patched(String changeId, Consumer<BranchBuilder<I>> steps, Consumer<BranchBuilder<I>> before) {
            return add(changeId, "PATCH", new Patch<>(), null, List.of(branch(steps), branch(before)));
        }

        /** Runs branches at the same time and continues when all have completed. */
        @SafeVarargs
        @SuppressWarnings("varargs")
        public final SELF parallel(String name, Consumer<BranchBuilder<I>>... branches) {
            return add(name, "PARALLEL", new Fork<>(null, false), null, branches(branches));
        }

        /** Runs branches at the same time and continues when one has completed. The others are interrupted. */
        @SafeVarargs
        @SuppressWarnings("varargs")
        public final SELF race(String name, Consumer<BranchBuilder<I>>... branches) {
            return add(name, "RACE", new Fork<>(null, true), null, branches(branches));
        }

        private static <I> List<List<Node<I>>> branches(Consumer<BranchBuilder<I>>[] branches) {
            Checks.that(branches.length > 1, "at least two branches are required");
            return Stream.of(branches).map(StepBuilder::branch).toList();
        }

        private static <I> List<Node<I>> branch(Consumer<BranchBuilder<I>> steps) {
            BranchBuilder<I> branch = new BranchBuilder<>();
            steps.accept(branch);
            return branch.nodes();
        }

        /**
         * Runs the steps in {@code body} for the items at the same time. They find their item under its type.
         * Their results are not visible after the loop; use {@link #mapParallel} to collect results.
         */
        public <A> SELF forEachParallel(
            String name, RunStep<I, List<A>> items, Class<A> itemType, Consumer<BranchBuilder<I>> body
        ) {
            return forEachParallel(name, items, Key.of(itemType), body);
        }

        public <A> SELF forEachParallel(
            String name, RunStep<I, List<A>> items, Key<A> itemKey, Consumer<BranchBuilder<I>> body
        ) {
            return add(name, "FOR_EACH_PARALLEL", new Fork<>(new Items<>(items, itemKey, null), false), null,
                List.of(branch(body)));
        }

        /** Maps the items to results at the same time, and stores the list. Each result is a step. */
        public <A, B> SELF mapParallel(
            String name, RunStep<I, List<A>> items, Key<A> itemKey, Key<List<B>> resultKey, RunStep<I, B> mapper
        ) {
            Checks.that(resultKey.type().type() instanceof ParameterizedType, "resultKey must be a key of a List<...>");
            TypeRef<?> element = TypeRef.ofType(((ParameterizedType) resultKey.type().type()).getActualTypeArguments()[0]);
            return add(name, "MAP_PARALLEL", new Fork<>(new Items<>(items, itemKey, resultKey), false), null,
                List.of(branch(b -> b.call(Node.MAPPER, "STEP", Key.of(Node.MAPPER, element), mapper))));
        }

        /** Starts the run over with new input and an empty journal. Signals that no step has taken stay. */
        public SELF continueAsNew(String name, RunStep<I, Object> nextInput) {
            return call(name, "CONTINUE_AS_NEW", null, (run, ctx) -> WorkflowDecision.continueAsNew(nextInput.run(run, ctx)));
        }

        /** Starts a child run and waits for its result. The run fails if the child does. */
        public <CI, CO> SELF child(String name, Class<? extends WorkflowSpec<CI, CO>> spec, RunStep<I, CI> input) {
            return child(name, spec, ChildOptions.defaults(), input);
        }

        public <CI, CO> SELF child(
            String name, Class<? extends WorkflowSpec<CI, CO>> spec, ChildOptions options, RunStep<I, CI> input
        ) {
            return child(name, Key.of(WorkflowDescriptor.resolve(spec).outputType()), spec, options, input);
        }

        public <CI, CO> SELF child(
            String name, Key<CO> key, Class<? extends WorkflowSpec<CI, CO>> spec, ChildOptions options, RunStep<I, CI> input
        ) {
            return add(name, "CHILD", new Child<>(WorkflowDescriptor.resolve(spec), input, options, true), key, List.of());
        }

        /** Starts a child run and goes on. */
        public <CI, CO> SELF startChild(String name, Class<? extends WorkflowSpec<CI, CO>> spec, RunStep<I, CI> input) {
            return startChild(name, spec, ChildOptions.defaults(), input);
        }

        public <CI, CO> SELF startChild(
            String name, Class<? extends WorkflowSpec<CI, CO>> spec, ChildOptions options, RunStep<I, CI> input
        ) {
            return add(name, "START_CHILD", new Child<>(WorkflowDescriptor.resolve(spec), input, options, false), null, List.of());
        }

        /** Waits for the child that the step {@code startChild} started, and stores its result. */
        public SELF awaitChild(String name, String startChild) {
            return awaitChild(name, startChild, Key.of(started(startChild).workflow().outputType()));
        }

        public <CO> SELF awaitChild(String name, String startChild, Key<CO> key) {
            started(startChild);
            return add(name, "AWAIT_CHILD", new AwaitChild<>(startChild), key, List.of());
        }

        private Child<I> started(String step) {
            for (Node<I> node : nodes) {
                if (node.name.equals(step) && node.body instanceof Child<I> child && !child.awaited()) {
                    return child;
                }
            }
            throw new IllegalArgumentException("There is no startChild step '" + step + "' before this awaitChild step");
        }

        /** Pushes a task with the run's business key, if {@code payload} returns one. */
        public <T> SELF sameKey(String name, Class<? extends TopicSpec<T>> topic, RunStep<I, T> payload) {
            return push(name, (run, ctx) -> {
                T value = payload.run(run, ctx);
                return value == null ? null : TaskDraft.of(topic, run.businessKey(), value);
            });
        }

        public SELF sameKey(String name, Class<? extends KeyTopicSpec> topic) {
            return push(name, (run, _) -> TaskDraft.of(topic, run.businessKey()));
        }

        /** Pushes a task in the transaction that records the step, unless {@code draft} returns null. */
        public SELF push(String name, RunStep<I, TaskDraft<?>> draft) {
            return call(name, "PUSH", null, true, (_, runs, ctx) -> {
                Visit.of(runs.getFirst()).push(draft.run(runs.getFirst(), ctx));
                return null;
            });
        }

        /** Publishes what {@link RunHandle#query} answers. */
        public SELF publish(Object value) {
            return publish("publish-" + (nodes.size() + 1), (_, _) -> value);
        }

        public SELF publish(String name, RunStep<I, Object> value) {
            return call(name, "PUBLISH", null, true, (_, runs, ctx) -> {
                Object state = value.run(runs.getFirst(), ctx);
                if (state != null) {
                    ctx.publish(runs.getFirst(), state);
                }
                return null;
            });
        }

        public SELF clearState(Class<?> stateType) {
            return call("clear-" + (nodes.size() + 1), "CLEAR_STATE", null, true, (_, runs, ctx) -> {
                ctx.clearState(runs.getFirst(), stateType);
                return null;
            });
        }

        /** Adds the steps of a reusable fragment. */
        public SELF apply(Consumer<SELF> fragment) {
            fragment.accept(self());
            return self();
        }

        private Node<I> last(String modifier, boolean fits) {
            if (nodes.isEmpty() || !fits) {
                throw new IllegalStateException(modifier + "() does not apply to "
                    + (nodes.isEmpty() ? "a workflow without steps" : nodes.getLast().kind + " '" + nodes.getLast().name + "'"));
            }
            return nodes.getLast();
        }

        private @Nullable Body<I> lastBody() {
            return nodes.isEmpty() ? null : nodes.getLast().body;
        }

        private boolean afterStep() {
            return lastBody() instanceof Call<I> call && !call.pure();
        }

        public SELF retry(RetryPolicy policy) {
            Checks.that(policy.budget() == null, "Step retry policies cannot have a time budget (giveUpAfter)");
            last("retry", afterStep()).retry = policy;
            return self();
        }

        /** Interrupts a step, or ends the wait for a signal, after this time. */
        public SELF timeout(Duration timeout) {
            Checks.notNegative(timeout, "timeout");
            if (lastBody() instanceof Await<I> await && await.deadline() == null) {
                nodes.getLast().body = new Await<>(await.signals(), (run, _) -> run.now().plus(timeout));
            } else {
                last("timeout", afterStep()).timeout = Checks.positive(timeout, "timeout");
            }
            return self();
        }

        /** How many items a loop may have begun and not completed. Without this, items that only wait do not hold others back. */
        public SELF concurrency(int concurrency) {
            last("concurrency", lastBody() instanceof Fork<I> fork && fork.items() != null).concurrency =
                Checks.atLeast(1, concurrency, "concurrency");
            return self();
        }

        /** Decides how the run goes on when a step has failed for the last time. */
        public SELF onError(RunErrorHandler<I> handler) {
            last("onError", afterStep()).errorHandler = handler;
            return self();
        }

        /** Undoes a completed step when the run fails or is cancelled. The last step is undone first. */
        public SELF compensate(String name, RunAction<I> undo) {
            last("compensate", afterStep() || lastBody() instanceof Child<I>).undo =
                new Node.Undo<>(Checks.notBlank(name, "name"), undo);
            return self();
        }

        /** Selects the signals that end a wait. */
        @SuppressWarnings("unchecked")
        public <S> SELF where(Class<S> signalType, SignalFilter<I, S> filter) {
            Node<I> node = last("where", lastBody() instanceof Await<I> a && a.signals().size() == 1);
            Expected<I> signal = ((Await<I>) node.body).signals().getFirst();
            Checks.that(signal.type().equals(signalType), "'" + node.name + "' does not wait for " + signalType.getName());
            node.body = new Await<>(List.of(new Expected<>(signal.signal(), signalType,
                (run, payload) -> filter.test(run, (S) payload))), ((Await<I>) node.body).deadline());
            return self();
        }

        /** Decides how the run goes on when a wait for a signal times out. */
        public SELF onTimeout(RunStep<I, WorkflowDecision> handler) {
            last("onTimeout", lastBody() instanceof Await<I> a && !a.signals().isEmpty()).onTimeout = handler;
            return self();
        }
    }

    @FunctionalInterface
    private interface TxCode<I> {
        @Nullable Object run(Connection conn, List<Run<I>> runs, Context ctx) throws Exception;
    }

    /** The steps of a branch. */
    public static final class BranchBuilder<I> extends StepBuilder<I, BranchBuilder<I>> {
        BranchBuilder() {}
    }

    /** The steps of a whole workflow, and what it returns. */
    public static final class Builder<I, O> extends StepBuilder<I, Builder<I, O>> {
        private final @Nullable Class<? extends WorkflowSpec<I, O>> spec;
        private final @Nullable WorkflowDescriptor<I, O> descriptor;
        private Consumer<WorkflowOptions.Builder> options = _ -> {};

        Builder(@Nullable Class<? extends WorkflowSpec<I, O>> spec, @Nullable WorkflowDescriptor<I, O> descriptor) {
            this.spec = spec;
            this.descriptor = descriptor;
        }

        public Builder<I, O> configure(Consumer<WorkflowOptions.Builder> configurer) {
            options = options.andThen(configurer);
            return this;
        }

        /** Uses a plain method instead of steps, see {@link FlowHandler}. */
        public Workflow<I, O> method(Method<I, O> method) {
            Checks.that(nodes().isEmpty(), "A workflow has either steps or a method, not both");
            return new Workflow<>(this, Objects.requireNonNull(method, "method"), (_, _) -> null);
        }

        /** Returns the result of the step that produced this type. */
        public Workflow<I, O> returns(Class<O> outputType) {
            return returns(Key.of(outputType));
        }

        public Workflow<I, O> returns(Key<O> key) {
            return returns((run, ctx) -> ctx.require(run, key));
        }

        public Workflow<I, O> returns(RunStep<I, O> output) {
            return new Workflow<>(this, null, output);
        }

        /** Returns nothing. */
        public Workflow<I, O> build() {
            return returns((_, _) -> null);
        }
    }
}
