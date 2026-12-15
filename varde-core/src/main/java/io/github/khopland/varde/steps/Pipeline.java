package io.github.khopland.varde.steps;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;

import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

import org.jspecify.annotations.Nullable;

/**
 * Sub-steps that work through one claimed batch together, built into a {@link BatchHandler}:
 *
 * <pre>{@code
 * static final TaskKey<Customer> CUSTOMER = TaskKey.of("customer");
 * static final TaskKey<Score>    SCORE    = TaskKey.of("score");
 * static final BatchKey<Rates>   RATES    = BatchKey.of("rates");
 *
 * Pipeline<Order> pipeline = Pipeline.<Order>builder()
 *     .provideBatchBy(CUSTOMER, t -> t.payload().customerId(), customers::fetchAll,
 *         Decision.filtered("no customer"))
 *     .provideBatch(RATES, tasks -> ratesClient.today())
 *     .requireEach(CUSTOMER, (task, c) ->
 *         c.active() ? Decision.success() : Decision.filtered("customer inactive"))
 *     .parallel(p -> p
 *         .provideEach(SCORE, CUSTOMER, (task, c) -> scorer.score(task.payload(), c))
 *         .withEach(AUDIT))
 *     .requireEach(CUSTOMER, SCORE, RATES, (task, c, score, rates) -> {
 *         task.onCommit(conn -> save(conn, c, score, rates));
 *         return Decision.success();
 *     })
 *     .build(); // validates key ordering, missing providers, duplicates, and parallel races
 *
 * builder.topicBatch(ORDERS, options, pipeline);
 * }</pre>
 *
 * <p>Steps run in order. Each step receives the tasks still active (those every earlier step let
 * through with {@link Decision#success()}). Any other decision stops a task and becomes its
 * outcome. Parallel branches run over the same active tasks concurrently and merge decisions with
 * {@link Decision#merge} (most severe wins).
 *
 * <p>Key contracts are checked twice:
 * <ul>
 *   <li>At {@link Builder#build()} time: missing providers, misordered steps, duplicate providers,
 *       and parallel read-write or write-write races throw {@link PipelineValidationException}.</li>
 *   <li>At runtime: each step receives a restricted {@link TaskSupplement} or
 *       {@link BatchSupplement} view that throws {@link SupplementException} on any undeclared key.
 *       {@link #run} propagates {@link SupplementException} directly so tests fail fast;
 *       {@link #handle} dead-letters the batch instead of retrying a wiring defect.</li>
 * </ul>
 *
 * <p>Use {@link #fragment()} to build reusable sub-pipelines with open requirements that can be
 * embedded into multiple topics with {@link AbstractBuilder#withFragment(Fragment)}.
 *
 * @param <T> payload type
 */
public final class Pipeline<T> implements BatchHandler<T> {

    /**
     * Post-decision per-task hook registered via {@link Builder#afterEach(AfterEachHook)}.
     * Runs once for every task in the batch after all pipeline steps and {@link BatchContext#apply}
     * calls finish — including tasks that stopped early with {@code FILTER}, {@code RETRY},
     * {@code LATER}, or {@code DEAD_LETTER}.
     *
     * <p>Receives an unrestricted {@link TaskSupplement} view of whatever values were populated
     * before the task finished (use {@link TaskSupplement#find} for keys that may not have been
     * populated if the task stopped early).
     */
    @FunctionalInterface
    public interface AfterEachHook<T> {
        void run(Task<T> task, Decision decision, TaskSupplement supplement) throws Exception;
    }

    /**
     * Post-decision batch hook registered via {@link Builder#finallyStep(FinallyStep)}.
     * Runs once for the whole batch after all pipeline steps, {@link BatchContext#apply} calls,
     * and {@link Builder#afterEach(AfterEachHook)} hooks finish — even if every task stopped early with
     * {@code FILTER}, {@code RETRY}, {@code LATER}, or {@code DEAD_LETTER}.
     *
     * <p>Receives all tasks in batch order, an unmodifiable map of their decisions, and an
     * unrestricted {@link BatchSupplement} view of values populated during the run.
     */
    @FunctionalInterface
    public interface FinallyStep<T> {
        void run(List<Task<T>> tasks, Map<Long, Decision> decisions, BatchSupplement supplement) throws Exception;
    }

    private final List<PipelineNode<T>> steps;
    private final List<BatchContextRegistration<?>> contexts;
    private final List<AfterEachHook<T>> afterEachHooks;
    private final List<FinallyStep<T>> finallySteps;
    private final @Nullable PipelineObserver observer;

    private Pipeline(
        List<PipelineNode<T>> steps,
        List<BatchContextRegistration<?>> contexts,
        List<AfterEachHook<T>> afterEachHooks,
        List<FinallyStep<T>> finallySteps,
        @Nullable PipelineObserver observer
    ) {
        this.steps = PipelineNode.renumber(steps);
        this.contexts = List.copyOf(contexts);
        this.afterEachHooks = List.copyOf(afterEachHooks);
        this.finallySteps = List.copyOf(finallySteps);
        this.observer = observer;
    }

    /** Starts a top-level pipeline builder whose {@link Builder#build()} requires all keys to be satisfied. */
    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    /** Starts a reusable fragment builder whose {@link FragmentBuilder#build()} allows open requirements. */
    public static <T> FragmentBuilder<T> fragment() {
        return new FragmentBuilder<>();
    }

    /**
     * Runs the pipeline over the batch for the engine. Wiring defects ({@link SupplementException})
     * dead-letter every task in the batch immediately rather than retrying.
     */
    @Override
    public Map<Long, Decision> handle(List<Task<T>> batch) throws Exception {
        try {
            return run(batch).decisions();
        } catch (SupplementException e) {
            Map<Long, Decision> deadLetters = new LinkedHashMap<>(batch.size());
            for (Task<T> task : batch) {
                deadLetters.put(task.id(), Decision.deadLetter(e));
            }
            return Collections.unmodifiableMap(deadLetters);
        }
    }

    /** Runs the pipeline over these tasks with a new, empty supplement store. */
    public Result run(List<Task<T>> tasks) throws Exception {
        return PipelineExecutor.execute(
            steps, contexts, afterEachHooks, finallySteps, tasks, new SupplementStore(), observer);
    }

    /**
     * Returns a copy of this pipeline augmented with any additional {@link BatchContextRegistration}s
     * whose keys are not already bound on this pipeline. Used by {@link io.github.khopland.varde.Varde}
     * to attach auto-discovered engine-level contexts.
     */
    public Pipeline<T> withAdditionalContexts(List<BatchContextRegistration<?>> additional) {
        Objects.requireNonNull(additional, "additional");
        if (additional.isEmpty()) {
            return this;
        }
        Set<SupplementKey<?>> alreadyBound = new LinkedHashSet<>();
        for (BatchContextRegistration<?> existing : contexts) {
            alreadyBound.addAll(existing.keys());
        }
        List<BatchContextRegistration<?>> merged = new ArrayList<>(contexts);
        boolean added = false;
        for (BatchContextRegistration<?> reg : additional) {
            Objects.requireNonNull(reg, "context");
            boolean overlaps = false;
            for (BatchKey<?> k : reg.keys()) {
                if (alreadyBound.contains(k)) {
                    overlaps = true;
                    break;
                }
            }
            if (!overlaps) {
                merged.add(reg);
                alreadyBound.addAll(reg.keys());
                added = true;
            }
        }
        if (!added) {
            return this;
        }
        return new Pipeline<>(steps, merged, afterEachHooks, finallySteps, observer);
    }

    /**
     * What a run decided, by {@link Task#id()} in batch order, and an unrestricted view of the
     * supplement values populated during the run.
     */
    public record Result(Map<Long, Decision> decisions, BatchSupplement supplement) {

        /** The decision for this task. */
        public Decision decision(Task<?> task) {
            Decision decision = decisions.get(Objects.requireNonNull(task, "task").id());
            if (decision == null) {
                throw new IllegalArgumentException("Task " + task.id() + " was not in the run");
            }
            return decision;
        }
    }

    /**
     * A reusable sub-pipeline that may declare open {@link #requiredKeys()} to be satisfied by an
     * enclosing {@link Pipeline}. Intentionally does not implement {@link BatchHandler} so an
     * incomplete fragment cannot be registered directly on a topic.
     *
     * @param <T> payload type
     */
    public static final class Fragment<T> {

        private final List<PipelineNode<T>> steps;
        private final Set<SupplementKey<?>> requiredKeys;
        private final Set<SupplementKey<?>> providedKeys;
        private final Set<SupplementKey<?>> cachedKeys;

        private Fragment(
            List<PipelineNode<T>> steps,
            Set<SupplementKey<?>> requiredKeys,
            Set<SupplementKey<?>> providedKeys,
            Set<SupplementKey<?>> cachedKeys
        ) {
            this.steps = PipelineNode.renumber(steps);
            this.requiredKeys = Collections.unmodifiableSet(new LinkedHashSet<>(requiredKeys));
            this.providedKeys = Collections.unmodifiableSet(new LinkedHashSet<>(providedKeys));
            this.cachedKeys = Collections.unmodifiableSet(new LinkedHashSet<>(cachedKeys));
        }

        /** Open requirements that an enclosing pipeline must provide upstream. */
        public Set<SupplementKey<?>> requiredKeys() {
            return requiredKeys;
        }

        /** Keys provided by steps inside this fragment. */
        public Set<SupplementKey<?>> providedKeys() {
            return providedKeys;
        }

        /** Keys lazily cached by steps inside this fragment. */
        public Set<SupplementKey<?>> cachedKeys() {
            return cachedKeys;
        }

        /** Runs the fragment with an empty supplement (for fragments with no open requirements). */
        public Result run(List<Task<T>> tasks) throws Exception {
            return PipelineExecutor.execute(steps, tasks, new SupplementStore(), null);
        }

        /**
         * Runs the fragment with a copy of {@code seed}, for testing a fragment in isolation with
         * the values earlier steps would have provided.
         */
        public Result run(List<Task<T>> tasks, BatchSupplement seed) throws Exception {
            return PipelineExecutor.execute(steps, List.of(), tasks, SupplementStore.copyOf(seed), null);
        }

        /**
         * Binds this fragment to the given {@link BatchContextRegistration}s and validates that all
         * open requirements are satisfied, producing a runnable {@link Pipeline}.
         *
         * @throws PipelineValidationException if any open requirement is not satisfied or keys collide
         */
        public Pipeline<T> withContexts(List<BatchContextRegistration<?>> contexts) {
            Objects.requireNonNull(contexts, "contexts");
            PipelineValidator.validate(steps, contexts, false);
            return new Pipeline<>(steps, contexts, List.of(), List.of(), null);
        }

        /** Convenience varargs overload of {@link #withContexts(List)}. */
        public Pipeline<T> withContexts(BatchContextRegistration<?>... contexts) {
            return withContexts(List.of(contexts));
        }
    }

    // -- builders -------------------------------------------------------------------------------

    /** Shared fluent step-registration API for {@link Builder} and {@link FragmentBuilder}. */
    public abstract static sealed class AbstractBuilder<T, SELF extends AbstractBuilder<T, SELF>>
        permits Builder, FragmentBuilder {

        private final List<PipelineNode<T>> nodes = new ArrayList<>();

        AbstractBuilder() {}

        abstract SELF self();

        private List<PipelineNode<T>> nodes() {
            return nodes;
        }

        /** Adds a per-task step; tasks go through it in parallel. */
        public SELF withEach(EachStep<T> step) {
            return withEach(Mode.PARALLEL, step);
        }

        /**
         * Adds a per-task step that goes through the tasks in the given mode: {@link Mode#PARALLEL},
         * {@link Mode#SEQUENTIAL}, or {@link Mode#concurrent(int)} to cap how many run at once.
         */
        public SELF withEach(Mode mode, EachStep<T> step) {
            nodes.add(PipelineNode.each(Objects.requireNonNull(mode, "mode"), Objects.requireNonNull(step, "step")));
            return self();
        }

        /** Adds a step that receives all active tasks at once. */
        public SELF withBatch(BatchStep<T> step) {
            nodes.add(PipelineNode.batch(Objects.requireNonNull(step, "step")));
            return self();
        }

        /** Adds a void batch step that lets every active task continue. */
        public SELF withBatchAction(Steps.BatchAction<T> action) {
            return withBatch(Steps.batchAction(action));
        }

        /** Provides a batch-wide {@link BatchKey} value for the active batch. */
        public <V> SELF provideBatch(BatchKey<V> key, Steps.BatchValueFn<T, V> provider) {
            return withBatch(Steps.provideBatch(key, provider));
        }

        /** Provides a per-task {@link TaskKey} value from a bulk map; missing tasks stop with {@code onMissing}. */
        public <V> SELF provideBatch(TaskKey<V> key, Steps.BatchMapFn<T, V> provider, Decision onMissing) {
            return withBatch(Steps.provideBatch(key, provider, onMissing));
        }

        /** Provides a per-task {@link TaskKey} value from a bulk map; missing tasks stop with {@code onMissing}. */
        public <V> SELF provideBatch(
            TaskKey<V> key,
            Steps.BatchMapFn<T, V> provider,
            Function<Task<T>, Decision> onMissing
        ) {
            return withBatch(Steps.provideBatch(key, provider, onMissing));
        }

        /** Bulk-fetches a {@link TaskKey} by an extracted join key; missing tasks stop with {@code onMissing}. */
        public <K, V> SELF provideBatchBy(
            TaskKey<V> key,
            Function<Task<T>, @Nullable K> keyExtractor,
            Steps.BatchJoinFn<K, V> fetcher,
            Decision onMissing
        ) {
            return withBatch(Steps.provideBatchBy(key, keyExtractor, fetcher, onMissing));
        }

        /** Bulk-fetches a {@link TaskKey} by an extracted join key; missing tasks stop with {@code onMissing}. */
        public <K, V> SELF provideBatchBy(
            TaskKey<V> key,
            Function<Task<T>, @Nullable K> keyExtractor,
            Steps.BatchJoinFn<K, V> fetcher,
            Function<Task<T>, Decision> onMissing
        ) {
            return withBatch(Steps.provideBatchBy(key, keyExtractor, fetcher, onMissing));
        }

        public <V> SELF provideEach(TaskKey<V> key, Steps.ValueFn0<T, V> fn) {
            return withEach(Steps.provideEach(key, fn));
        }

        public <A, V> SELF provideEach(TaskKey<V> key, SupplementKey<A> req1, Steps.ValueFn1<T, A, V> fn) {
            return withEach(Steps.provideEach(key, req1, fn));
        }

        public <A, B, V> SELF provideEach(
            TaskKey<V> key,
            SupplementKey<A> req1,
            SupplementKey<B> req2,
            Steps.ValueFn2<T, A, B, V> fn
        ) {
            return withEach(Steps.provideEach(key, req1, req2, fn));
        }

        public <A, B, C, V> SELF provideEach(
            TaskKey<V> key,
            SupplementKey<A> req1,
            SupplementKey<B> req2,
            SupplementKey<C> req3,
            Steps.ValueFn3<T, A, B, C, V> fn
        ) {
            return withEach(Steps.provideEach(key, req1, req2, req3, fn));
        }

        public <A> SELF requireEach(SupplementKey<A> req1, Steps.EachFn1<T, A> fn) {
            return withEach(Steps.requireEach(req1, fn));
        }

        public <A, B> SELF requireEach(
            SupplementKey<A> req1,
            SupplementKey<B> req2,
            Steps.EachFn2<T, A, B> fn
        ) {
            return withEach(Steps.requireEach(req1, req2, fn));
        }

        public <A, B, C> SELF requireEach(
            SupplementKey<A> req1,
            SupplementKey<B> req2,
            SupplementKey<C> req3,
            Steps.EachFn3<T, A, B, C> fn
        ) {
            return withEach(Steps.requireEach(req1, req2, req3, fn));
        }

        public <A, B, C, D> SELF requireEach(
            SupplementKey<A> req1,
            SupplementKey<B> req2,
            SupplementKey<C> req3,
            SupplementKey<D> req4,
            Steps.EachFn4<T, A, B, C, D> fn
        ) {
            return withEach(Steps.requireEach(req1, req2, req3, req4, fn));
        }

        public <A> SELF requireBatch(TaskKey<A> key, Steps.BatchConsumeTaskFn<T, A> fn) {
            return withBatch(Steps.requireBatch(key, fn));
        }

        public <A> SELF requireBatch(BatchKey<A> key, Steps.BatchConsumeValueFn<T, A> fn) {
            return withBatch(Steps.requireBatch(key, fn));
        }

        /** Embeds every step of another closed pipeline here, to share steps between topics. */
        public SELF withPipeline(Pipeline<T> pipeline) {
            nodes.add(new PipelineNode.Sequence<>(Objects.requireNonNull(pipeline, "pipeline").steps));
            return self();
        }

        /** Embeds a reusable fragment here; its open requirements are checked at {@code build()}. */
        public SELF withFragment(Fragment<T> fragment) {
            nodes.add(new PipelineNode.Sequence<>(Objects.requireNonNull(fragment, "fragment").steps));
            return self();
        }

        /**
         * Adds branches that run concurrently over the same active tasks; later steps wait for all
         * branches to finish. Each step added to the group is a branch of its own; use
         * {@link Parallel#branch} for a multi-step branch.
         */
        public SELF parallel(Consumer<Parallel<T>> branches) {
            Objects.requireNonNull(branches, "branches");
            Parallel<T> group = new Parallel<>();
            branches.accept(group);
            if (group.branches.isEmpty()) {
                throw new IllegalStateException("parallel(...) must add at least one branch");
            }
            nodes.add(new PipelineNode.Fork<>(List.copyOf(group.branches)));
            return self();
        }
    }

    /** Builds a closed, validated top-level {@link Pipeline}. */
    public static final class Builder<T> extends AbstractBuilder<T, Builder<T>> {

        private final List<BatchContextRegistration<?>> contexts = new ArrayList<>();
        private final List<AfterEachHook<T>> afterEachHooks = new ArrayList<>();
        private final List<FinallyStep<T>> finallySteps = new ArrayList<>();
        private @Nullable PipelineObserver observer;

        private Builder() {}

        /**
         * Attaches a {@link BatchContextRegistration} to this pipeline. Its bound {@link BatchKey}s
         * are available to all steps and its {@link BatchContext#apply} runs after all steps finish.
         */
        public Builder<T> withContext(BatchContextRegistration<?> context) {
            this.contexts.add(Objects.requireNonNull(context, "context"));
            return this;
        }

        /**
         * Registers a per-task post-decision hook that runs for every task in the batch after all
         * pipeline steps and {@link BatchContext#apply} calls finish — even for tasks that stopped
         * with {@code FILTER}, {@code RETRY}, {@code LATER}, or {@code DEAD_LETTER}.
         *
         * <p>Multiple hooks run in registration order before any {@link #finallyStep(FinallyStep)}
         * hooks, and before {@link BatchContext#close()}. An exception thrown by a hook is merged
         * into that task's decision as {@link Decision#retry(Throwable)}.
         */
        public Builder<T> afterEach(AfterEachHook<T> hook) {
            this.afterEachHooks.add(Objects.requireNonNull(hook, "hook"));
            return this;
        }

        /**
         * Registers a batch-wide post-decision hook that runs after all pipeline steps,
         * {@link BatchContext#apply} calls, and {@link #afterEach(AfterEachHook)} hooks finish —
         * even if every task stopped with {@code FILTER}, {@code RETRY}, {@code LATER}, or
         * {@code DEAD_LETTER}.
         *
         * <p>Multiple hooks run in registration order before {@link BatchContext#close()}. An
         * exception thrown by a hook is merged into every task's decision as
         * {@link Decision#retry(Throwable)}.
         */
        public Builder<T> finallyStep(FinallyStep<T> step) {
            this.finallySteps.add(Objects.requireNonNull(step, "step"));
            return this;
        }

        /**
         * Reports every step of every run to {@code observer} (timings, tasks stopped). Steps embedded
         * from other pipelines or fragments are reported here too.
         */
        public Builder<T> observer(PipelineObserver observer) {
            this.observer = Objects.requireNonNull(observer, "observer");
            return this;
        }

        @Override
        Builder<T> self() {
            return this;
        }

        /**
         * Validates the pipeline's key dependency graph and builds an immutable {@link Pipeline}.
         *
         * @throws IllegalStateException if no steps were added
         * @throws PipelineValidationException if any requirement is unsatisfied, misordered, duplicated, or racy
         */
        public Pipeline<T> build() {
            List<PipelineNode<T>> built = super.nodes();
            if (built.isEmpty()) {
                throw new IllegalStateException("A pipeline needs at least one step");
            }
            PipelineValidator.validate(built, contexts, false);
            return new Pipeline<>(built, contexts, afterEachHooks, finallySteps, observer);
        }
    }

    /** Builds a reusable {@link Fragment} that may retain open requirements. */
    public static final class FragmentBuilder<T> extends AbstractBuilder<T, FragmentBuilder<T>> {

        private FragmentBuilder() {}

        @Override
        FragmentBuilder<T> self() {
            return this;
        }

        /**
         * Validates internal ordering, duplicate providers, and parallel races, and builds a
         * reusable {@link Fragment}.
         *
         * @throws IllegalStateException if no steps were added
         * @throws PipelineValidationException if internal wiring is invalid
         */
        public Fragment<T> build() {
            List<PipelineNode<T>> built = super.nodes();
            if (built.isEmpty()) {
                throw new IllegalStateException("A fragment needs at least one step");
            }
            PipelineValidator.Summary summary = PipelineValidator.validate(built, true);
            return new Fragment<>(built, summary.openRequires(), summary.provided(), summary.cached());
        }
    }

    /** The branches of {@link AbstractBuilder#parallel}: each step added here is a branch. */
    public static final class Parallel<T> {

        private final List<PipelineNode<T>> branches = new ArrayList<>();

        private Parallel() {}

        public Parallel<T> withEach(EachStep<T> step) {
            return withEach(Mode.PARALLEL, step);
        }

        public Parallel<T> withEach(Mode mode, EachStep<T> step) {
            branches.add(PipelineNode.each(Objects.requireNonNull(mode, "mode"), Objects.requireNonNull(step, "step")));
            return this;
        }

        public Parallel<T> withBatch(BatchStep<T> step) {
            branches.add(PipelineNode.batch(Objects.requireNonNull(step, "step")));
            return this;
        }

        public Parallel<T> withBatchAction(Steps.BatchAction<T> action) {
            return withBatch(Steps.batchAction(action));
        }

        public <V> Parallel<T> provideBatch(BatchKey<V> key, Steps.BatchValueFn<T, V> provider) {
            return withBatch(Steps.provideBatch(key, provider));
        }

        public <V> Parallel<T> provideBatch(TaskKey<V> key, Steps.BatchMapFn<T, V> provider, Decision onMissing) {
            return withBatch(Steps.provideBatch(key, provider, onMissing));
        }

        public <V> Parallel<T> provideBatch(
            TaskKey<V> key,
            Steps.BatchMapFn<T, V> provider,
            Function<Task<T>, Decision> onMissing
        ) {
            return withBatch(Steps.provideBatch(key, provider, onMissing));
        }

        public <K, V> Parallel<T> provideBatchBy(
            TaskKey<V> key,
            Function<Task<T>, @Nullable K> keyExtractor,
            Steps.BatchJoinFn<K, V> fetcher,
            Decision onMissing
        ) {
            return withBatch(Steps.provideBatchBy(key, keyExtractor, fetcher, onMissing));
        }

        public <K, V> Parallel<T> provideBatchBy(
            TaskKey<V> key,
            Function<Task<T>, @Nullable K> keyExtractor,
            Steps.BatchJoinFn<K, V> fetcher,
            Function<Task<T>, Decision> onMissing
        ) {
            return withBatch(Steps.provideBatchBy(key, keyExtractor, fetcher, onMissing));
        }

        public <V> Parallel<T> provideEach(TaskKey<V> key, Steps.ValueFn0<T, V> fn) {
            return withEach(Steps.provideEach(key, fn));
        }

        public <A, V> Parallel<T> provideEach(TaskKey<V> key, SupplementKey<A> req1, Steps.ValueFn1<T, A, V> fn) {
            return withEach(Steps.provideEach(key, req1, fn));
        }

        public <A, B, V> Parallel<T> provideEach(
            TaskKey<V> key,
            SupplementKey<A> req1,
            SupplementKey<B> req2,
            Steps.ValueFn2<T, A, B, V> fn
        ) {
            return withEach(Steps.provideEach(key, req1, req2, fn));
        }

        public <A, B, C, V> Parallel<T> provideEach(
            TaskKey<V> key,
            SupplementKey<A> req1,
            SupplementKey<B> req2,
            SupplementKey<C> req3,
            Steps.ValueFn3<T, A, B, C, V> fn
        ) {
            return withEach(Steps.provideEach(key, req1, req2, req3, fn));
        }

        public <A> Parallel<T> requireEach(SupplementKey<A> req1, Steps.EachFn1<T, A> fn) {
            return withEach(Steps.requireEach(req1, fn));
        }

        public <A, B> Parallel<T> requireEach(
            SupplementKey<A> req1,
            SupplementKey<B> req2,
            Steps.EachFn2<T, A, B> fn
        ) {
            return withEach(Steps.requireEach(req1, req2, fn));
        }

        public <A, B, C> Parallel<T> requireEach(
            SupplementKey<A> req1,
            SupplementKey<B> req2,
            SupplementKey<C> req3,
            Steps.EachFn3<T, A, B, C> fn
        ) {
            return withEach(Steps.requireEach(req1, req2, req3, fn));
        }

        public <A, B, C, D> Parallel<T> requireEach(
            SupplementKey<A> req1,
            SupplementKey<B> req2,
            SupplementKey<C> req3,
            SupplementKey<D> req4,
            Steps.EachFn4<T, A, B, C, D> fn
        ) {
            return withEach(Steps.requireEach(req1, req2, req3, req4, fn));
        }

        public <A> Parallel<T> requireBatch(TaskKey<A> key, Steps.BatchConsumeTaskFn<T, A> fn) {
            return withBatch(Steps.requireBatch(key, fn));
        }

        public <A> Parallel<T> requireBatch(BatchKey<A> key, Steps.BatchConsumeValueFn<T, A> fn) {
            return withBatch(Steps.requireBatch(key, fn));
        }

        /** A branch made of another closed pipeline's steps. */
        public Parallel<T> withPipeline(Pipeline<T> pipeline) {
            branches.add(new PipelineNode.Sequence<>(Objects.requireNonNull(pipeline, "pipeline").steps));
            return this;
        }

        /** A branch made of a reusable fragment's steps. */
        public Parallel<T> withFragment(Fragment<T> fragment) {
            branches.add(new PipelineNode.Sequence<>(Objects.requireNonNull(fragment, "fragment").steps));
            return this;
        }

        /** A branch of several steps, one after another (may read keys provided before {@code parallel}). */
        public Parallel<T> branch(Consumer<FragmentBuilder<T>> steps) {
            Objects.requireNonNull(steps, "steps");
            FragmentBuilder<T> builder = new FragmentBuilder<>();
            steps.accept(builder);
            List<PipelineNode<T>> built = ((AbstractBuilder<T, ?>) builder).nodes();
            if (built.isEmpty()) {
                throw new IllegalStateException("parallel(...).branch(...) must add at least one step");
            }
            branches.add(new PipelineNode.Sequence<>(List.copyOf(built)));
            return this;
        }
    }
}
