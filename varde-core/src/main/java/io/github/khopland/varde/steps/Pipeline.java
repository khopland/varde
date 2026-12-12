package io.github.khopland.varde.steps;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;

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

    private final List<Node<T>> steps;
    private final @Nullable PipelineObserver observer;

    private Pipeline(List<Node<T>> steps, @Nullable PipelineObserver observer) {
        this.steps = renumber(steps);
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
        return execute(steps, tasks, new SupplementStore(), observer);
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

        private final List<Node<T>> steps;
        private final Set<SupplementKey<?>> requiredKeys;
        private final Set<SupplementKey<?>> providedKeys;
        private final Set<SupplementKey<?>> cachedKeys;

        private Fragment(
            List<Node<T>> steps,
            Set<SupplementKey<?>> requiredKeys,
            Set<SupplementKey<?>> providedKeys,
            Set<SupplementKey<?>> cachedKeys
        ) {
            this.steps = renumber(steps);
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
            return execute(steps, tasks, new SupplementStore(), null);
        }

        /**
         * Runs the fragment with a copy of {@code seed}, for testing a fragment in isolation with
         * the values earlier steps would have provided.
         */
        public Result run(List<Task<T>> tasks, BatchSupplement seed) throws Exception {
            return execute(steps, tasks, SupplementStore.copyOf(seed), null);
        }
    }

    // -- builders -------------------------------------------------------------------------------

    /** Shared fluent step-registration API for {@link Builder} and {@link FragmentBuilder}. */
    public abstract static sealed class AbstractBuilder<T, SELF extends AbstractBuilder<T, SELF>>
        permits Builder, FragmentBuilder {

        private final List<Node<T>> nodes = new ArrayList<>();

        AbstractBuilder() {}

        abstract SELF self();

        private List<Node<T>> nodes() {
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
            nodes.add(Node.each(Objects.requireNonNull(mode, "mode"), Objects.requireNonNull(step, "step")));
            return self();
        }

        /** Adds a step that receives all active tasks at once. */
        public SELF withBatch(BatchStep<T> step) {
            nodes.add(Node.batch(Objects.requireNonNull(step, "step")));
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
            nodes.add(new Sequence<>(Objects.requireNonNull(pipeline, "pipeline").steps));
            return self();
        }

        /** Embeds a reusable fragment here; its open requirements are checked at {@code build()}. */
        public SELF withFragment(Fragment<T> fragment) {
            nodes.add(new Sequence<>(Objects.requireNonNull(fragment, "fragment").steps));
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
            nodes.add(new Fork<>(List.copyOf(group.branches)));
            return self();
        }
    }

    /** Builds a closed, validated top-level {@link Pipeline}. */
    public static final class Builder<T> extends AbstractBuilder<T, Builder<T>> {

        private @Nullable PipelineObserver observer;

        private Builder() {}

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
            List<Node<T>> built = super.nodes();
            if (built.isEmpty()) {
                throw new IllegalStateException("A pipeline needs at least one step");
            }
            validate(built, false);
            return new Pipeline<>(built, observer);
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
            List<Node<T>> built = super.nodes();
            if (built.isEmpty()) {
                throw new IllegalStateException("A fragment needs at least one step");
            }
            ValidationSummary summary = validate(built, true);
            return new Fragment<>(built, summary.openRequires(), summary.provided(), summary.cached());
        }
    }

    /** The branches of {@link AbstractBuilder#parallel}: each step added here is a branch. */
    public static final class Parallel<T> {

        private final List<Node<T>> branches = new ArrayList<>();

        private Parallel() {}

        public Parallel<T> withEach(EachStep<T> step) {
            return withEach(Mode.PARALLEL, step);
        }

        public Parallel<T> withEach(Mode mode, EachStep<T> step) {
            branches.add(Node.each(Objects.requireNonNull(mode, "mode"), Objects.requireNonNull(step, "step")));
            return this;
        }

        public Parallel<T> withBatch(BatchStep<T> step) {
            branches.add(Node.batch(Objects.requireNonNull(step, "step")));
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
            branches.add(new Sequence<>(Objects.requireNonNull(pipeline, "pipeline").steps));
            return this;
        }

        /** A branch made of a reusable fragment's steps. */
        public Parallel<T> withFragment(Fragment<T> fragment) {
            branches.add(new Sequence<>(Objects.requireNonNull(fragment, "fragment").steps));
            return this;
        }

        /** A branch of several steps, one after another (may read keys provided before {@code parallel}). */
        public Parallel<T> branch(Consumer<FragmentBuilder<T>> steps) {
            Objects.requireNonNull(steps, "steps");
            FragmentBuilder<T> builder = new FragmentBuilder<>();
            steps.accept(builder);
            List<Node<T>> built = ((AbstractBuilder<T, ?>) builder).nodes();
            if (built.isEmpty()) {
                throw new IllegalStateException("parallel(...).branch(...) must add at least one step");
            }
            branches.add(new Sequence<>(List.copyOf(built)));
            return this;
        }
    }

    // -- build-time DAG validation --------------------------------------------------------------

    private record ValidationSummary(
        Set<SupplementKey<?>> openRequires,
        Set<SupplementKey<?>> allReads,
        Set<SupplementKey<?>> provided,
        Set<SupplementKey<?>> cached
    ) {}

    private static <T> ValidationSummary validate(List<Node<T>> steps, boolean allowOpenRequires) {
        List<String> violations = new ArrayList<>();
        int[] stepCounter = new int[] {0};
        Set<SupplementKey<?>> providedSoFar = new LinkedHashSet<>();
        Set<SupplementKey<?>> cachedSoFar = new LinkedHashSet<>();
        ValidationSummary summary = validateSequence(
            steps, providedSoFar, cachedSoFar, Set.of(), allowOpenRequires, stepCounter, violations);
        if (!violations.isEmpty()) {
            throw new PipelineValidationException(violations);
        }
        return summary;
    }

    private static <T> ValidationSummary validateSequence(
        List<Node<T>> nodes,
        Set<SupplementKey<?>> providedSoFar,
        Set<SupplementKey<?>> cachedSoFar,
        Set<SupplementKey<?>> laterProvidedByParent,
        boolean allowOpenRequires,
        int[] stepCounter,
        List<String> violations
    ) {
        Set<SupplementKey<?>> openRequires = new LinkedHashSet<>();
        Set<SupplementKey<?>> allReads = new LinkedHashSet<>();
        Set<SupplementKey<?>> seqProvided = new LinkedHashSet<>();
        Set<SupplementKey<?>> seqCached = new LinkedHashSet<>();

        for (int i = 0; i < nodes.size(); i++) {
            Set<SupplementKey<?>> laterProvided = new LinkedHashSet<>(laterProvidedByParent);
            for (int j = i + 1; j < nodes.size(); j++) {
                collectProvided(nodes.get(j), laterProvided);
            }
            ValidationSummary sub = validateNode(
                nodes.get(i), providedSoFar, cachedSoFar, laterProvided, allowOpenRequires, stepCounter, violations);
            for (SupplementKey<?> req : sub.openRequires()) {
                if (!providedSoFar.contains(req) && !cachedSoFar.contains(req)) {
                    openRequires.add(req);
                }
            }
            allReads.addAll(sub.allReads());
            seqProvided.addAll(sub.provided());
            seqCached.addAll(sub.cached());
            providedSoFar.addAll(sub.provided());
            cachedSoFar.addAll(sub.cached());
        }
        return new ValidationSummary(openRequires, allReads, seqProvided, seqCached);
    }

    private static <T> ValidationSummary validateNode(
        Node<T> node,
        Set<SupplementKey<?>> providedSoFar,
        Set<SupplementKey<?>> cachedSoFar,
        Set<SupplementKey<?>> laterProvided,
        boolean allowOpenRequires,
        int[] stepCounter,
        List<String> violations
    ) {
        return switch (node) {
            case Each<T> each -> validateLeaf(
                each.contract(), providedSoFar, cachedSoFar, laterProvided, allowOpenRequires, stepCounter, violations);
            case Batch<T> batch -> validateLeaf(
                batch.contract(), providedSoFar, cachedSoFar, laterProvided, allowOpenRequires, stepCounter, violations);
            case Sequence<T> sequence -> validateSequence(
                sequence.steps(), providedSoFar, cachedSoFar, laterProvided, allowOpenRequires, stepCounter, violations);
            case Fork<T> fork -> validateFork(
                fork.branches(), providedSoFar, cachedSoFar, laterProvided, allowOpenRequires, stepCounter, violations);
        };
    }

    private static ValidationSummary validateLeaf(
        StepContract contract,
        Set<SupplementKey<?>> providedSoFar,
        Set<SupplementKey<?>> cachedSoFar,
        Set<SupplementKey<?>> laterProvided,
        boolean allowOpenRequires,
        int[] stepCounter,
        List<String> violations
    ) {
        int stepNum = ++stepCounter[0];
        Set<SupplementKey<?>> openRequires = new LinkedHashSet<>();
        Set<SupplementKey<?>> allReads = new LinkedHashSet<>(contract.required());
        allReads.addAll(contract.cached());

        // Self-consistency checks on a single step
        for (SupplementKey<?> key : contract.provided()) {
            if (contract.cached().contains(key)) {
                violations.add("Step #" + stepNum + " declares " + key + " as both provided and cached");
            }
            if (contract.required().contains(key)) {
                violations.add("Step #" + stepNum + " declares " + key
                    + " as both required and provided (use caches() for read-or-compute)");
            }
        }
        for (SupplementKey<?> key : contract.required()) {
            if (contract.cached().contains(key)) {
                violations.add("Step #" + stepNum + " declares " + key
                    + " as both required and cached (use caches() alone)");
            }
        }

        // Check requirements against upstream availability
        for (SupplementKey<?> req : contract.required()) {
            boolean available = providedSoFar.contains(req) || cachedSoFar.contains(req);
            if (!available) {
                if (laterProvided.contains(req)) {
                    violations.add("Step #" + stepNum + " requires " + req
                        + ", which is provided later (reorder steps)");
                } else if (allowOpenRequires) {
                    openRequires.add(req);
                } else {
                    violations.add("Step #" + stepNum + " requires " + req
                        + ", but no earlier step provides it");
                }
            }
        }

        // Check duplicate providers
        for (SupplementKey<?> prov : contract.provided()) {
            if (providedSoFar.contains(prov) || cachedSoFar.contains(prov)) {
                violations.add("Step #" + stepNum + " provides " + prov
                    + ", which is already provided or cached by an earlier step");
            }
        }

        return new ValidationSummary(openRequires, allReads, contract.provided(), contract.cached());
    }

    private static <T> ValidationSummary validateFork(
        List<Node<T>> branches,
        Set<SupplementKey<?>> providedSoFar,
        Set<SupplementKey<?>> cachedSoFar,
        Set<SupplementKey<?>> laterProvided,
        boolean allowOpenRequires,
        int[] stepCounter,
        List<String> violations
    ) {
        // Compute all keys provided by sibling branches so we detect cross-branch read-write races
        // even when allowOpenRequires is true (and avoid false "missing" duplicates).
        List<ValidationSummary> summaries = new ArrayList<>(branches.size());
        for (int idx = 0; idx < branches.size(); idx++) {
            Node<T> branch = branches.get(idx);
            Set<SupplementKey<?>> branchProvided = new LinkedHashSet<>(providedSoFar);
            Set<SupplementKey<?>> branchCached = new LinkedHashSet<>(cachedSoFar);
            // Suppress "missing" for a key provided by a sibling branch; report it cleanly as a race below.
            Set<SupplementKey<?>> siblingProvided = new LinkedHashSet<>();
            for (int otherIdx = 0; otherIdx < branches.size(); otherIdx++) {
                if (otherIdx != idx) {
                    collectProvided(branches.get(otherIdx), siblingProvided);
                }
            }
            List<String> branchViolations = new ArrayList<>();
            ValidationSummary sub = validateNode(
                branch, branchProvided, branchCached, laterProvided,
                true, stepCounter, branchViolations);
            violations.addAll(branchViolations);

            // Any open requirement that isn't a sibling race is either an open fragment requirement
            // or a genuine missing provider at top-level.
            Set<SupplementKey<?>> realOpen = new LinkedHashSet<>();
            for (SupplementKey<?> req : sub.openRequires()) {
                if (siblingProvided.contains(req)) {
                    // Handled below as a crisp parallel read-write race message.
                    continue;
                }
                if (allowOpenRequires) {
                    realOpen.add(req);
                } else {
                    violations.add("A parallel branch requires " + req + ", but no earlier step provides it");
                }
            }
            summaries.add(new ValidationSummary(realOpen, sub.allReads(), sub.provided(), sub.cached()));
        }

        // Cross-branch conflict checks
        Set<SupplementKey<?>> reportedWriteWrite = new HashSet<>();
        Set<SupplementKey<?>> reportedProvideCache = new HashSet<>();
        Set<SupplementKey<?>> reportedReadWrite = new HashSet<>();
        for (int i = 0; i < summaries.size(); i++) {
            ValidationSummary left = summaries.get(i);
            for (int j = i + 1; j < summaries.size(); j++) {
                ValidationSummary right = summaries.get(j);
                for (SupplementKey<?> key : left.provided()) {
                    if (right.provided().contains(key) && reportedWriteWrite.add(key)) {
                        violations.add("Parallel branches both provide " + key + " (write-write conflict)");
                    }
                    if (right.cached().contains(key) && reportedProvideCache.add(key)) {
                        violations.add("Parallel branches conflict on " + key
                            + " (one branch provides it while another caches it)");
                    }
                    if (right.allReads().contains(key) && !right.cached().contains(key) && reportedReadWrite.add(key)) {
                        violations.add("Parallel branch provides " + key
                            + " while a sibling branch reads it (move provider before parallel())");
                    }
                }
                for (SupplementKey<?> key : right.provided()) {
                    if (left.cached().contains(key) && reportedProvideCache.add(key)) {
                        violations.add("Parallel branches conflict on " + key
                            + " (one branch provides it while another caches it)");
                    }
                    if (left.allReads().contains(key) && !left.cached().contains(key) && reportedReadWrite.add(key)) {
                        violations.add("Parallel branch provides " + key
                            + " while a sibling branch reads it (move provider before parallel())");
                    }
                }
            }
        }

        Set<SupplementKey<?>> openRequires = new LinkedHashSet<>();
        Set<SupplementKey<?>> allReads = new LinkedHashSet<>();
        Set<SupplementKey<?>> allProvided = new LinkedHashSet<>();
        Set<SupplementKey<?>> allCached = new LinkedHashSet<>();
        for (ValidationSummary sub : summaries) {
            openRequires.addAll(sub.openRequires());
            allReads.addAll(sub.allReads());
            allProvided.addAll(sub.provided());
            allCached.addAll(sub.cached());
        }
        return new ValidationSummary(openRequires, allReads, allProvided, allCached);
    }

    private static <T> void collectProvided(Node<T> node, Set<SupplementKey<?>> out) {
        switch (node) {
            case Each<T> each -> out.addAll(each.contract().provided());
            case Batch<T> batch -> out.addAll(batch.contract().provided());
            case Sequence<T> seq -> {
                for (Node<T> child : seq.steps()) {
                    collectProvided(child, out);
                }
            }
            case Fork<T> fork -> {
                for (Node<T> branch : fork.branches()) {
                    collectProvided(branch, out);
                }
            }
        }
    }

    // -- execution ------------------------------------------------------------------------------

    private sealed interface Node<T> permits Each, Batch, Sequence, Fork {

        static <T> Each<T> each(Mode mode, EachStep<T> step) {
            StepContract contract = StepContract.ofEach(step);
            return new Each<>(0, mode, step, contract, contract.readable(), contract.provided(), contract.cacheable());
        }

        static <T> Batch<T> batch(BatchStep<T> step) {
            StepContract contract = StepContract.ofBatch(step);
            return new Batch<>(0, step, contract, contract.readable(), contract.provided(), contract.cacheable());
        }
    }

    private record Each<T>(
        int number,
        Mode mode,
        EachStep<T> step,
        StepContract contract,
        Set<SupplementKey<?>> readable,
        Set<SupplementKey<?>> writable,
        Set<SupplementKey<?>> cacheable
    ) implements Node<T> {}

    private record Batch<T>(
        int number,
        BatchStep<T> step,
        StepContract contract,
        Set<SupplementKey<?>> readable,
        Set<SupplementKey<?>> writable,
        Set<SupplementKey<?>> cacheable
    ) implements Node<T> {}

    private record Sequence<T>(List<Node<T>> steps) implements Node<T> {}

    private record Fork<T>(List<Node<T>> branches) implements Node<T> {}

    /** Copies the tree with every leaf numbered depth-first from 1, the order validation counts steps in. */
    private static <T> List<Node<T>> renumber(List<Node<T>> nodes) {
        int[] counter = {0};
        return List.copyOf(renumber(nodes, counter));
    }

    private static <T> List<Node<T>> renumber(List<Node<T>> nodes, int[] counter) {
        List<Node<T>> out = new ArrayList<>(nodes.size());
        for (Node<T> node : nodes) {
            out.add(switch (node) {
                case Each<T> e -> new Each<>(++counter[0], e.mode(), e.step(), e.contract(), e.readable(), e.writable(), e.cacheable());
                case Batch<T> b -> new Batch<>(++counter[0], b.step(), b.contract(), b.readable(), b.writable(), b.cacheable());
                case Sequence<T> seq -> new Sequence<>(List.copyOf(renumber(seq.steps(), counter)));
                case Fork<T> fork -> new Fork<>(List.copyOf(renumber(fork.branches(), counter)));
            });
        }
        return out;
    }

    private static <T> Result execute(
        List<Node<T>> steps,
        List<Task<T>> tasks,
        SupplementStore store,
        @Nullable PipelineObserver observer
    ) throws Exception {
        Objects.requireNonNull(tasks, "tasks");
        Set<Long> ids = new HashSet<>();
        for (Task<T> task : tasks) {
            if (!ids.add(Objects.requireNonNull(task, "task").id())) {
                throw new IllegalArgumentException("Task " + task.id() + " is in the batch twice");
            }
        }
        Map<Long, Decision> decisions = runSequence(steps, List.copyOf(tasks), new Run(store, observer));
        return new Result(Collections.unmodifiableMap(decisions), store.unrestrictedBatchView());
    }

    /** One run's shared state: the supplement store and who to report steps to. */
    private record Run(SupplementStore store, @Nullable PipelineObserver observer) {}

    /** Decisions for exactly the given tasks, in their order. */
    private static <T> Map<Long, Decision> run(Node<T> node, List<Task<T>> tasks, Run run)
        throws Exception {
        return switch (node) {
            case Each<T> each -> observed(run, each.number(), each.contract().describe(each.step().stepName(), "each step"),
                PipelineObserver.Kind.EACH, each.mode(), tasks, () -> runEach(each, tasks, run.store()));
            case Batch<T> batch -> observed(run, batch.number(), batch.contract().describe(batch.step().stepName(), "batch step"),
                PipelineObserver.Kind.BATCH, null, tasks, () -> runBatch(batch, tasks, run.store()));
            case Sequence<T> sequence -> runSequence(sequence.steps(), tasks, run);
            case Fork<T> fork -> runFork(fork.branches(), tasks, run);
        };
    }

    private static <T> Map<Long, Decision> observed(
        Run run,
        int number,
        String name,
        PipelineObserver.Kind kind,
        @Nullable Mode mode,
        List<Task<T>> tasks,
        Callable<Map<Long, Decision>> step
    ) throws Exception {
        PipelineObserver observer = run.observer();
        if (observer == null) {
            return step.call();
        }
        long t0 = System.nanoTime();
        Map<Long, Decision> decisions = step.call();
        Duration elapsed = Duration.ofNanos(System.nanoTime() - t0);
        Map<Long, Decision> stopped = new LinkedHashMap<>();
        for (Map.Entry<Long, Decision> entry : decisions.entrySet()) {
            if (!(entry.getValue() instanceof Decision.Success)) {
                stopped.put(entry.getKey(), entry.getValue());
            }
        }
        try {
            observer.onStep(new PipelineObserver.StepRun(number, name, kind, mode, tasks.size(), stopped, elapsed));
        } catch (RuntimeException ignored) {
            // An observer never changes an outcome
        }
        return decisions;
    }

    private static <T> Map<Long, Decision> runSequence(
        List<Node<T>> steps,
        List<Task<T>> tasks,
        Run run
    ) throws Exception {
        Map<Long, Decision> decisions = new LinkedHashMap<>();
        for (Task<T> task : tasks) {
            decisions.put(task.id(), Decision.success());
        }
        List<Task<T>> active = tasks;
        for (Node<T> step : steps) {
            if (active.isEmpty()) {
                break;
            }
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Pipeline interrupted");
            }
            Map<Long, Decision> next = run(step, active, run);
            List<Task<T>> stillActive = new ArrayList<>(active.size());
            for (Task<T> task : active) {
                Decision decision = Decision.merge(decisionFor(decisions, task), decisionFor(next, task));
                decisions.put(task.id(), decision);
                if (decision instanceof Decision.Success) {
                    stillActive.add(task);
                }
            }
            active = stillActive;
        }
        return decisions;
    }

    private static <T> Map<Long, Decision> runFork(
        List<Node<T>> branches,
        List<Task<T>> tasks,
        Run run
    ) throws Exception {
        List<Callable<Map<Long, Decision>>> calls = new ArrayList<>(branches.size());
        for (Node<T> branch : branches) {
            calls.add(() -> run(branch, tasks, run));
        }
        List<Map<Long, Decision>> results = concurrently(calls, Integer.MAX_VALUE);
        Map<Long, Decision> merged = new LinkedHashMap<>();
        for (Task<T> task : tasks) {
            Decision decision = Decision.success();
            for (Map<Long, Decision> result : results) {
                decision = Decision.merge(decision, decisionFor(result, task));
            }
            merged.put(task.id(), decision);
        }
        return merged;
    }

    /** Every runner returns a decision for each task it was given. */
    private static Decision decisionFor(Map<Long, Decision> decisions, Task<?> task) {
        return Objects.requireNonNull(decisions.get(task.id()), "no decision for a task the step was given");
    }

    private static <T> Map<Long, Decision> runEach(Each<T> each, List<Task<T>> tasks, SupplementStore store)
        throws Exception {
        Map<Long, Decision> decisions = new LinkedHashMap<>();
        if (each.mode().maxParallel() == 1 || tasks.size() == 1) {
            for (Task<T> task : tasks) {
                decisions.put(task.id(), applyEach(each, task, store));
            }
            return decisions;
        }
        List<Callable<Decision>> calls = new ArrayList<>(tasks.size());
        for (Task<T> task : tasks) {
            calls.add(() -> applyEach(each, task, store));
        }
        List<Decision> results = concurrently(calls, each.mode().maxParallel());
        for (int i = 0; i < tasks.size(); i++) {
            decisions.put(tasks.get(i).id(), results.get(i));
        }
        return decisions;
    }

    private static <T> Decision applyEach(Each<T> each, Task<T> task, SupplementStore store) {
        TaskSupplement view = store.restrictedTaskView(task.id(), each.readable(), each.writable(), each.cacheable());
        try (VardeObserver.Scope _ = task.openScope()) {
            Decision decision = each.step().apply(task, view);
            if (decision == null) {
                return Decision.retry(new VardeException("Step returned no decision for task " + task.id()));
            }
            return decision;
        } catch (SupplementException e) {
            throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Decision.retry(e);
        } catch (Exception e) {
            return Decision.retry(e);
        }
    }

    private static <T> Map<Long, Decision> runBatch(Batch<T> batch, List<Task<T>> tasks, SupplementStore store) {
        BatchSupplement view = store.restrictedBatchView(batch.readable(), batch.writable(), batch.cacheable());
        Map<Long, Decision> decisions = new LinkedHashMap<>();
        Map<Long, Decision> returned;
        try {
            returned = batch.step().apply(Collections.unmodifiableList(tasks), view);
            if (returned == null) {
                throw new VardeException("Batch step returned null instead of a map of decisions");
            }
            for (Map.Entry<Long, Decision> entry : returned.entrySet()) {
                if (entry.getValue() == null) {
                    throw new VardeException("Batch step returned no decision for task " + entry.getKey());
                }
            }
            Set<Long> given = new HashSet<>();
            for (Task<T> task : tasks) {
                given.add(task.id());
            }
            if (!given.containsAll(returned.keySet())) {
                Set<Long> unknown = new HashSet<>(returned.keySet());
                unknown.removeAll(given);
                throw new VardeException("Batch step decided tasks it was not given: " + unknown);
            }
        } catch (SupplementException e) {
            throw e;
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            for (Task<T> task : tasks) {
                decisions.put(task.id(), Decision.retry(e));
            }
            return decisions;
        }
        for (Task<T> task : tasks) {
            decisions.put(task.id(), returned.getOrDefault(task.id(), Decision.success()));
        }
        return decisions;
    }

    /**
     * Runs each call on a virtual thread of its own, at most {@code maxParallel} at once and started in order,
     * and returns the results in order. Only an {@link Error} or a {@link SupplementException} escapes a call;
     * it is thrown once every call has ended.
     */
    private static <R> List<R> concurrently(List<Callable<R>> calls, int maxParallel) throws Exception {
        Semaphore permits = maxParallel < calls.size() ? new Semaphore(maxParallel) : null;
        AtomicBoolean failed = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> firstFailure = new AtomicReference<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<R>> futures = new ArrayList<>(calls.size());
            List<R> results = new ArrayList<>(calls.size());
            try {
                for (Callable<R> call : calls) {
                    if (failed.get()) {
                        break;
                    }
                    if (permits != null) {
                        permits.acquire();
                        if (failed.get()) {
                            permits.release();
                            break;
                        }
                    }
                    futures.add(executor.submit(() -> {
                        try {
                            return call.call();
                        } catch (Throwable t) {
                            firstFailure.compareAndSet(null, t);
                            failed.set(true);
                            executor.shutdownNow();
                            throw t;
                        } finally {
                            if (permits != null) {
                                permits.release();
                            }
                        }
                    }));
                }
                for (Future<R> future : futures) {
                    results.add(future.get());
                }
            } catch (InterruptedException e) {
                executor.shutdownNow();
                throw e;
            } catch (ExecutionException e) {
                executor.shutdownNow();
                Throwable cause = firstFailure.get() != null ? firstFailure.get() : e.getCause();
                if (cause instanceof Error error) {
                    throw error;
                }
                throw cause instanceof Exception ex ? ex : e;
            } catch (Throwable t) {
                executor.shutdownNow();
                throw t;
            }
            Throwable failure = firstFailure.get();
            if (failure != null) {
                if (failure instanceof Error error) {
                    throw error;
                }
                if (failure instanceof Exception ex) {
                    throw ex;
                }
                throw new AssertionError(failure);
            }
            return results;
        }
    }
}
