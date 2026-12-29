package io.github.khopland.varde.pipeline;

import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.extension.ClaimSender;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

import org.jspecify.annotations.Nullable;

/**
 * The finished steps of a {@link PipelineHandler}, built with {@link #builder()} or
 * {@link #forTopic(TopicRef)}.
 *
 * <p>Steps run in registration order, each for every task that is still active, on the batch's own
 * thread, sharing a per-batch {@link Context}:
 * <ul>
 *   <li>A task continues while steps return {@link Decision.Success}, and leaves the pipeline as soon
 *       as a step returns any other {@link Decision}. Tasks still active after the last step succeed.</li>
 *   <li>Steps pass intermediate values to later steps through {@link Context#register(Class, Object)}
 *       (batch-wide) and {@link Context#register(Task, Class, Object)} (per-task), and read both
 *       dynamic values and registered {@link ClaimContext}s via {@link Context#require} and
 *       {@link Context#probe}.</li>
 *   <li>An exception in a per-task step ({@link StepBuilder#withEach}, {@link StepBuilder#withEachConcurrent},
 *       {@link StepBuilder#sendAtEnd}) retries that task only. An exception in a batch step
 *       ({@link StepBuilder#with}, {@link StepBuilder#prefetch}) retries every task still active. Inside
 *       {@link StepBuilder#parallel}, each branch follows the same rules independently and results are
 *       merged with {@link Decision#merge} at the join. The topic's {@link io.github.khopland.varde.RetryPolicy} classifies
 *       failures, as for any other handler.</li>
 *   <li>A task whose cancellation was requested leaves before its next step.</li>
 *   <li>When the batch deadline or shutdown interrupts the thread, tasks already decided keep their
 *       decision and the rest retry.</li>
 * </ul>
 *
 * <p>In per-task steps, pushes through {@link Topic} and {@link Varde} are staged on that task as in
 * a {@link TopicHandler}. In batch steps no single task is current, so push with
 * {@code task.push(...)} there.
 *
 * <p>A pipeline is a {@link BatchHandler}, so a test can run one without a database:
 * {@code Pipeline.of(handler).handle(tasks)}.
 *
 * @param <T> payload type
 */
public final class Pipeline<T> implements BatchHandler<T> {

    /** Default per-batch concurrency cap for {@link StepBuilder#withEachConcurrent} and {@link StepBuilder#doEachConcurrent}. */
    public static final int DEFAULT_STEP_CONCURRENCY = 16;

    /**
     * Per-batch context passed to every pipeline step.
     *
     * <p>Holds batch-wide and per-task values registered dynamically by earlier steps (by type or by
     * {@link Key}), and resolves engine-level and pipeline-local {@link ClaimContext}s through
     * {@link #require(Class)} and {@link #probe(Class)}.
     * Thread-safe for concurrent use inside {@link StepBuilder#parallel},
     * {@link StepBuilder#withEachConcurrent}, and {@link StepBuilder#doEachConcurrent}.
     */
    public static final class Context {
        /**
         * Tells apart several values of the same Java type in a {@link Context}, for example two {@code Part} values
         * named {@code "payer"} and {@code "recipient"}.
         *
         * @param <C> value type
         */
        public record Key<C>(String name, Class<C> type) {
            public Key {
                PipelineSteps.requireNotBlank(name, "Key name");
                Objects.requireNonNull(type, "type");
            }

            public static <C> Key<C> of(String name, Class<C> type) {
                return new Key<>(name, type);
            }
        }

        private final PipelineContextStore store;

        Context(List<? extends Task<?>> tasks) {
            this.store = new PipelineContextStore(tasks);
        }

        /**
         * Registers a value for the whole batch, for later steps to read.
         *
         * @throws IllegalStateException if the batch has a value or a {@link ClaimContext} of {@code type}
         */
        public <C> void register(Class<C> type, C value) {
            store.register(type, value);
        }

        /** Registers a value for the whole batch under {@code key}, which must be free. */
        public <C> void register(Key<C> key, C value) {
            store.register(key, value);
        }

        /** Registers a value for one task of this batch. The task must not have one of {@code type}. */
        public <C> void register(Task<?> task, Class<C> type, C value) {
            store.register(task, type, value);
        }

        /** Registers a value for one task of this batch under {@code key}, which must be free. */
        public <C> void register(Task<?> task, Key<C> key, C value) {
            store.register(task, key, value);
        }

        /** Returns the batch's value or {@link ClaimContext} of {@code type}, if there is one. */
        public <C> Optional<C> probe(Class<C> type) {
            return store.probe(type);
        }

        /** Returns the batch's value under {@code key}, if there is one. */
        public <C> Optional<C> probe(Key<C> key) {
            return store.probe(key);
        }

        /** Returns the task's value of {@code type}, if there is one. */
        public <C> Optional<C> probe(Task<?> task, Class<C> type) {
            return store.probe(task, type);
        }

        /** Returns the task's value under {@code key}, if there is one. */
        public <C> Optional<C> probe(Task<?> task, Key<C> key) {
            return store.probe(task, key);
        }

        /** Like {@link #probe(Class)}, but throws {@link IllegalStateException} when there is none. */
        public <C> C require(Class<C> type) {
            return store.require(type);
        }

        /** Like {@link #probe(Key)}, but throws {@link IllegalStateException} when there is none. */
        public <C> C require(Key<C> key) {
            return store.require(key);
        }

        /** Like {@link #probe(Task, Class)}, but throws {@link IllegalStateException} when there is none. */
        public <C> C require(Task<?> task, Class<C> type) {
            return store.require(task, type);
        }

        /** Like {@link #probe(Task, Key)}, but throws {@link IllegalStateException} when there is none. */
        public <C> C require(Task<?> task, Key<C> key) {
            return store.require(task, key);
        }
    }

    /** A per-task step: returns {@link Decision#success()} to continue, or any other decision to stop the task. */
    @FunctionalInterface
    public interface TaskStep<T> {
        Decision run(Task<T> task, Context ctx) throws Exception;
    }

    /** A per-task step that performs work or registers context and always continues unless it throws. */
    @FunctionalInterface
    public interface TaskAction<T> {
        void run(Task<T> task, Context ctx) throws Exception;
    }

    /**
     * A batch-wide step: receives all still-active tasks and returns decisions for any tasks that
     * should stop (or for all of them). Active tasks omitted from the map continue.
     */
    @FunctionalInterface
    public interface BatchStep<T> {
        Map<Long, Decision> run(List<Task<T>> tasks, Context ctx) throws Exception;
    }

    /** A batch-wide prefetch or preparation step that runs once for the active tasks. */
    @FunctionalInterface
    public interface BatchAction<T> {
        void run(List<Task<T>> tasks, Context ctx) throws Exception;
    }

    /** Creates the message to send for a task, or {@code null} to send nothing. */
    @FunctionalInterface
    public interface MessageFactory<T, M> {
        @Nullable M create(Task<T> task, Context ctx) throws Exception;
    }

    /** Extracts a deduplication key for a task; returning {@code null} leaves the task distinct. */
    @FunctionalInterface
    public interface KeyExtractor<T> {
        @Nullable Object key(Task<T> task, Context ctx) throws Exception;
    }

    /** Per-task predicate for {@link StepBuilder#skipIf}: returning {@code true} filters the task out. */
    @FunctionalInterface
    public interface TaskPredicate<T> {
        boolean test(Task<T> task, Context ctx) throws Exception;
    }

    /** Creates the downstream payload for {@link StepBuilder#sameKey}, or {@code null} to skip pushing. */
    @FunctionalInterface
    public interface PayloadFactory<T, C> {
        @Nullable C create(Task<T> task, Context ctx) throws Exception;
    }

    /** Creates a downstream {@link TaskDraft} for {@link StepBuilder#push}, or {@code null} to skip pushing. */
    @FunctionalInterface
    public interface DraftFactory<T, C> {
        @Nullable TaskDraft<C> create(Task<T> task, Context ctx) throws Exception;
    }

    /** Per-task JDBC work executed on Varde's completion {@link Connection} when the task succeeds. */
    @FunctionalInterface
    public interface CommitStep<T> {
        void run(Connection connection, Task<T> task, Context ctx) throws SQLException;
    }

    /**
     * Batch-level JDBC work executed on Varde's completion {@link Connection} for all active tasks
     * committing as {@link Decision.Success} in this transaction.
     */
    @FunctionalInterface
    public interface BatchCommitStep<T> {
        void run(Connection connection, List<Task<T>> tasks, Context ctx) throws SQLException;
    }

    private final List<String> stepNames;
    private final List<PipelineRuntime.Node<T>> nodes;
    private final Set<Class<?>> requiredContexts;
    private final List<ClaimContextRegistration<?>> localContexts;
    private final int defaultStepConcurrency;

    Pipeline(PipelineSteps<T> steps, List<ClaimContextRegistration<?>> localContexts) {
        this.stepNames = steps.stepNames();
        this.nodes = steps.nodes();
        this.requiredContexts = steps.requiredContexts();
        this.localContexts = List.copyOf(localContexts);
        this.defaultStepConcurrency = steps.defaultStepConcurrency();
    }

    /** Starts a pipeline builder for {@link PipelineHandler#pipeline(Builder)} or direct testing. */
    public static <T> Builder<T> builder() {
        return new Builder<>(new PipelineSteps<>());
    }

    /**
     * Starts a fluent builder that configures both {@link TopicOptions} and pipeline steps for
     * {@code topic}, returning a {@link PipelineHandler} ready for {@link Varde.Builder#handler} or
     * Spring {@code @Bean} auto-discovery.
     */
    public static <T> TopicBuilder<T> forTopic(TopicRef<T> topic) {
        return new TopicBuilder<>(Objects.requireNonNull(topic, "topic"));
    }

    /** Builds the pipeline {@code handler} describes. */
    public static <T> Pipeline<T> of(PipelineHandler<T> handler) {
        Objects.requireNonNull(handler, "handler");
        return Objects.requireNonNull(handler.pipeline(builder()),
            () -> handler.getClass().getName() + ".pipeline(...) returned null");
    }

    /** Names of the steps in execution order. */
    public List<String> stepNames() {
        return stepNames;
    }

    /**
     * The {@link ClaimContext} types required by the steps. {@link Varde#start()} fails when one of
     * them is provided by neither an engine-level nor a pipeline-local {@link ClaimContextRegistration}.
     */
    @Override
    public Set<Class<?>> requiredContexts() {
        return requiredContexts;
    }

    /** Pipeline-local {@link ClaimContextRegistration}s declared on this pipeline. */
    @Override
    public List<ClaimContextRegistration<?>> localContexts() {
        return localContexts;
    }

    @Override
    public Map<Long, Decision> handle(List<Task<T>> batch) {
        Objects.requireNonNull(batch, "batch");
        return PipelineRuntime.handle(batch, nodes, localContexts, defaultStepConcurrency);
    }

    /**
     * The steps every pipeline builder offers: {@link Builder}, {@link Branch} and {@link TopicBuilder}.
     *
     * @param <T> payload type
     * @param <SELF> the builder type returned for chaining
     */
    public abstract static sealed class StepBuilder<T, SELF extends StepBuilder<T, SELF>>
        permits Builder, Branch, TopicBuilder {

        final PipelineSteps<T> steps;

        private StepBuilder(PipelineSteps<T> steps) {
            this.steps = steps;
        }

        /** This builder, for chaining. */
        abstract SELF self();

        /** Called before every change to the steps; a builder that can no longer change throws here. */
        void beforeStep() {
        }

        private SELF add(String name, PipelineRuntime.Node<T> node) {
            beforeStep();
            steps.add(name, node);
            return self();
        }

        /** Adds an unnamed per-task step (default name {@code step-<n>}). */
        public SELF withEach(TaskStep<T> step) {
            return withEach(steps.defaultStepName(), step);
        }

        /**
         * Adds a named per-task step. A task continues on {@link Decision.Success} and leaves the
         * pipeline on any other decision. An exception retries only that task.
         */
        public SELF withEach(String name, TaskStep<T> step) {
            return add(name, PipelineStepNodes.each(name, 1, step));
        }

        /** Adds an unnamed void per-task step (default name {@code step-<n>}). */
        public SELF doEach(TaskAction<T> action) {
            return doEach(steps.defaultStepName(), action);
        }

        /**
         * Adds a named per-task step that performs work or registers context and always continues
         * unless it throws (an exception retries only that task).
         */
        public SELF doEach(String name, TaskAction<T> action) {
            return add(name, PipelineStepNodes.each(name, 1, PipelineStepNodes.goOnAfter(action)));
        }

        /**
         * Adds an unnamed concurrent per-task step bounded by the pipeline's
         * {@link Builder#stepConcurrency(int)} (default {@link Pipeline#DEFAULT_STEP_CONCURRENCY}).
         */
        public SELF withEachConcurrent(TaskStep<T> step) {
            return withEachConcurrent(steps.defaultStepName(), step);
        }

        /** Named variant of {@link #withEachConcurrent(TaskStep)}. */
        public SELF withEachConcurrent(String name, TaskStep<T> step) {
            return add(name, PipelineStepNodes.each(name, 0, step));
        }

        /** Concurrent per-task step with an explicit per-batch concurrency limit {@code maxConcurrency}. */
        public SELF withEachConcurrent(int maxConcurrency, TaskStep<T> step) {
            return withEachConcurrent(steps.defaultStepName(), maxConcurrency, step);
        }

        /**
         * Adds a named per-task step that runs active tasks concurrently on virtual threads, capped
         * at {@code maxConcurrency} tasks in flight per batch.
         *
         * <p>{@link Context} and {@link ClaimSender} are safe to use concurrently; any custom
         * {@link ClaimContext} called from {@code step} must also be thread-safe. Tasks in the same
         * batch with identical identifiers may run simultaneously unless {@link #deduplicate()} ran first.
         */
        public SELF withEachConcurrent(String name, int maxConcurrency, TaskStep<T> step) {
            return add(name, PipelineStepNodes.each(name, PipelineSteps.requirePositiveConcurrency(maxConcurrency), step));
        }

        /**
         * Adds an unnamed concurrent void per-task step bounded by the pipeline's
         * {@link Builder#stepConcurrency(int)} (default {@link Pipeline#DEFAULT_STEP_CONCURRENCY}).
         */
        public SELF doEachConcurrent(TaskAction<T> action) {
            return doEachConcurrent(steps.defaultStepName(), action);
        }

        /** Named variant of {@link #doEachConcurrent(TaskAction)}. */
        public SELF doEachConcurrent(String name, TaskAction<T> action) {
            return add(name, PipelineStepNodes.each(name, 0, PipelineStepNodes.goOnAfter(action)));
        }

        /** Concurrent void per-task step with an explicit per-batch concurrency limit {@code maxConcurrency}. */
        public SELF doEachConcurrent(int maxConcurrency, TaskAction<T> action) {
            return doEachConcurrent(steps.defaultStepName(), maxConcurrency, action);
        }

        /**
         * Adds a named void per-task step that runs active tasks concurrently on virtual threads,
         * capped at {@code maxConcurrency} tasks in flight per batch.
         *
         * <p>See {@link #withEachConcurrent(String, int, TaskStep)} for thread-safety notes.
         */
        public SELF doEachConcurrent(String name, int maxConcurrency, TaskAction<T> action) {
            return add(name, PipelineStepNodes.each(
                name, PipelineSteps.requirePositiveConcurrency(maxConcurrency), PipelineStepNodes.goOnAfter(action)));
        }

        /** Adds an unnamed batch-wide step (default name {@code step-<n>}). */
        public SELF with(BatchStep<T> step) {
            return with(steps.defaultStepName(), step);
        }

        /**
         * Adds a named batch-wide step receiving all still-active tasks. Any active task omitted
         * from the returned map, or mapped to {@link Decision.Success}, continues; any other
         * decision stops that task. An exception, or an id that is not in the batch, retries every task still active.
         */
        public SELF with(String name, BatchStep<T> step) {
            return add(name, PipelineStepNodes.batch(name, step));
        }

        /** Adds an unnamed batch-wide prefetch or preparation step (default name {@code step-<n>}). */
        public SELF prefetch(BatchAction<T> action) {
            return prefetch(steps.defaultStepName(), action);
        }

        /**
         * Adds a named batch-wide prefetch or preparation step that runs once for all still-active
         * tasks. An exception retries every task still active.
         */
        public SELF prefetch(String name, BatchAction<T> action) {
            return add(name, PipelineStepNodes.prefetch(name, action));
        }

        /**
         * Runs two or more parallel branches concurrently on virtual threads over the active batch.
         *
         * <p>Each branch declares its own sequential chain of steps (including batch steps such as
         * {@link #prefetch} and {@link #with}, per-task steps, or nested {@link #parallel}). A failure
         * or non-success decision in one branch does not abort sibling branches. After all branches
         * complete, per-task decisions merge via {@link Decision#merge} and the step that produced the
         * winning decision is recorded for observability; tasks that succeeded in every branch
         * continue to the next step.
         *
         * <p>{@link Context}, {@link ClaimSender}, and {@link Task} hooks/pushes are thread-safe;
         * any custom {@link ClaimContext} called from parallel branches must also be thread-safe.
         */
        @SafeVarargs
        @SuppressWarnings("varargs")
        public final SELF parallel(Consumer<Branch<T>>... branches) {
            return parallel(List.of(branches));
        }

        /**
         * Runs two or more parallel branches concurrently on virtual threads over the active batch;
         * see {@link #parallel(Consumer[])}.
         */
        public SELF parallel(List<Consumer<Branch<T>>> branches) {
            beforeStep();
            if (branches.size() < 2) {
                throw new IllegalArgumentException("parallel requires at least 2 branches");
            }
            List<PipelineSteps<T>> declared = new ArrayList<>(branches.size());
            for (Consumer<Branch<T>> declare : branches) {
                Branch<T> branch = new Branch<>(steps.fork());
                try {
                    declare.accept(branch);
                } finally {
                    branch.closed = true;
                }
                if (branch.steps.isEmpty()) {
                    throw new IllegalArgumentException("Parallel branch must declare at least one step");
                }
                declared.add(branch.steps);
            }
            steps.addParallel(declared);
            return self();
        }

        /**
         * Hands a message to the batch's {@code sender} for each active task. The sender sends all
         * messages with one call after every task in the batch is decided, leaving out tasks that
         * did not end in {@link Decision.Success}.
         */
        public <M> SELF sendAtEnd(Class<? extends ClaimSender<M>> sender, MessageFactory<T, M> message) {
            return sendAtEnd("send:" + sender.getSimpleName(), sender, message);
        }

        /** Named variant of {@link #sendAtEnd(Class, MessageFactory)}. */
        public <M> SELF sendAtEnd(String name, Class<? extends ClaimSender<M>> sender, MessageFactory<T, M> message) {
            TaskAction<T> action = PipelineStepNodes.sendAtEnd(sender, message);
            return requireContext(sender).doEach(name, action);
        }

        /**
         * Deduplicates active tasks in the batch by {@link Task#identifier()}, keeping the latest
         * active task (highest {@link Task#id()}) and marking older duplicates
         * {@link Decision#filtered(String)}.
         */
        public SELF deduplicate() {
            return deduplicate("deduplicate");
        }

        /** Named variant of {@link #deduplicate()}. */
        public SELF deduplicate(String name) {
            return deduplicateBy(name, (task, _) -> task.identifier());
        }

        /**
         * Deduplicates active tasks in the batch by a derived key, keeping the latest active task
         * (highest {@link Task#id()}) for each non-null key and marking older duplicates
         * {@link Decision#filtered(String)}.
         */
        public SELF deduplicateBy(KeyExtractor<T> key) {
            return deduplicateBy(steps.defaultStepName(), key);
        }

        /** Named variant of {@link #deduplicateBy(KeyExtractor)}. */
        public SELF deduplicateBy(String name, KeyExtractor<T> key) {
            return add(name, PipelineStepNodes.deduplicateBy(name, key));
        }

        /**
         * Skips active tasks for which {@code predicate} returns {@code true}, marking them
         * {@link Decision#filtered(String)}. Tasks where {@code predicate} returns {@code false}
         * continue to the next step.
         */
        public SELF skipIf(TaskPredicate<T> predicate) {
            return skipIf(steps.defaultStepName(), predicate);
        }

        /** Named variant of {@link #skipIf(TaskPredicate)}; uses {@code name} as the filter detail. */
        public SELF skipIf(String name, TaskPredicate<T> predicate) {
            return skipIf(name, name, predicate);
        }

        /** Named variant of {@link #skipIf(TaskPredicate)} with an explicit filter detail {@code reason}. */
        public SELF skipIf(String name, String reason, TaskPredicate<T> predicate) {
            return withEach(name, PipelineStepNodes.skipIf(reason, predicate));
        }

        /**
         * Stages a downstream key-only task on {@code topic} reusing each active task's
         * {@link Task#identifier()}. Only committed if the task ends in {@link Decision.Success}.
         */
        public SELF sameKey(TopicRef<Void> topic) {
            return sameKey("push:" + Objects.requireNonNull(topic, "topic").name(), topic);
        }

        /** Named variant of {@link #sameKey(TopicRef)}. */
        public SELF sameKey(String name, TopicRef<Void> topic) {
            return doEach(name, PipelineStepNodes.sameKey(topic));
        }

        /**
         * Stages a downstream task on {@code topic} reusing each active task's
         * {@link Task#identifier()} with the payload produced by {@code payload} (returning
         * {@code null} skips pushing for that task). Only committed on {@link Decision.Success}.
         */
        public <C> SELF sameKey(TopicRef<C> topic, PayloadFactory<T, C> payload) {
            return sameKey("push:" + Objects.requireNonNull(topic, "topic").name(), topic, payload);
        }

        /** Named variant of {@link #sameKey(TopicRef, PayloadFactory)}. */
        public <C> SELF sameKey(String name, TopicRef<C> topic, PayloadFactory<T, C> payload) {
            return doEach(name, PipelineStepNodes.sameKey(topic, payload));
        }

        /**
         * Stages a downstream {@link TaskDraft} produced by {@code draft} for each active task
         * (returning {@code null} skips pushing for that task). Only committed on {@link Decision.Success}.
         */
        public <C> SELF push(DraftFactory<T, C> draft) {
            return push(steps.defaultStepName(), draft);
        }

        /** Named variant of {@link #push(DraftFactory)}. */
        public <C> SELF push(String name, DraftFactory<T, C> draft) {
            return doEach(name, PipelineStepNodes.push(draft));
        }

        /**
         * Registers a {@link Task#onCommit(CommitHook)} callback for each active task without
         * holding a database connection during earlier steps. Runs only if the task succeeds.
         */
        public SELF onCommit(CommitStep<T> step) {
            return onCommit(steps.defaultStepName(), step);
        }

        /** Named variant of {@link #onCommit(CommitStep)}. */
        public SELF onCommit(String name, CommitStep<T> step) {
            return doEach(name, PipelineStepNodes.onCommit(step));
        }

        /**
         * Registers batch-level JDBC work executed once on Varde's completion {@link Connection}
         * for all tasks that were active at this step and end in {@link Decision.Success}. When a
         * batch commit falls back to per-task commits, {@code step} is called with a single-task list.
         */
        public SELF onCommitBatch(BatchCommitStep<T> step) {
            return onCommitBatch(steps.defaultStepName(), step);
        }

        /** Named variant of {@link #onCommitBatch(BatchCommitStep)}. */
        public SELF onCommitBatch(String name, BatchCommitStep<T> step) {
            SELF result = add(name, PipelineStepNodes.onCommitBatch(name, step));
            steps.markBatchCommit();
            return result;
        }

        /**
         * Declares that this pipeline requires a {@link ClaimContext} bound to {@code type}.
         * {@link Varde#start()} fails fast if no engine-level or pipeline-local registration provides it.
         */
        public SELF requireContext(Class<?> type) {
            beforeStep();
            steps.requireContext(type);
            return self();
        }
    }

    /** Fluent builder for pipeline steps and contexts. */
    public static final class Builder<T> extends StepBuilder<T, Builder<T>> {

        private Builder(PipelineSteps<T> steps) {
            super(steps);
        }

        @Override
        Builder<T> self() {
            return this;
        }

        /**
         * Sets the default per-batch concurrency cap for {@link #withEachConcurrent} and
         * {@link #doEachConcurrent} steps that do not specify an explicit limit (defaults to
         * {@link Pipeline#DEFAULT_STEP_CONCURRENCY}).
         */
        public Builder<T> stepConcurrency(int maxConcurrency) {
            steps.setDefaultStepConcurrency(maxConcurrency);
            return this;
        }

        /**
         * Applies a reusable pipeline fragment (for example a domain helper that registers a
         * {@link ClaimContext} and adds its prefetch or consumer step in one call).
         */
        public Builder<T> apply(Consumer<Builder<T>> configurer) {
            Objects.requireNonNull(configurer, "configurer").accept(this);
            return this;
        }

        /**
         * Registers a pipeline-local {@link ClaimContext} exposed via {@link Task#context(Class)}
         * under {@code type}, created once per claimed batch for this topic.
         */
        public <C extends ClaimContext> Builder<T> context(
            Class<? super C> type,
            ClaimContextRegistration.Factory<C> factory
        ) {
            return context(ClaimContextRegistration.of(type, factory));
        }

        /** Registers a pipeline-local {@link ClaimContextRegistration} for this topic. */
        public Builder<T> context(ClaimContextRegistration<?> registration) {
            steps.addLocalContext(registration);
            return this;
        }

        /** Builds the immutable {@link Pipeline}. Requires at least one step. */
        public Pipeline<T> build() {
            return steps.build();
        }
    }

    /**
     * Fluent builder for a single branch inside {@link StepBuilder#parallel(Consumer[])}.
     *
     * <p>A branch declares its own sequential chain of steps and cannot be mutated after the enclosing
     * {@code parallel(...)} call returns.
     */
    public static final class Branch<T> extends StepBuilder<T, Branch<T>> {
        private boolean closed;

        private Branch(PipelineSteps<T> steps) {
            super(steps);
        }

        @Override
        Branch<T> self() {
            return this;
        }

        @Override
        void beforeStep() {
            if (closed) {
                throw new IllegalStateException("Parallel branch is already closed");
            }
        }

        /** Applies a reusable branch fragment. */
        public Branch<T> apply(Consumer<Branch<T>> configurer) {
            beforeStep();
            Objects.requireNonNull(configurer, "configurer").accept(this);
            return this;
        }
    }

    /**
     * Fluent builder returned by {@link Pipeline#forTopic(TopicRef)} that configures {@link TopicOptions}
     * and pipeline steps in one place, returning a {@link PipelineHandler}.
     */
    public static final class TopicBuilder<T> extends StepBuilder<T, TopicBuilder<T>> {
        private final TopicRef<T> topic;
        private final Builder<T> builder;
        private Consumer<TopicOptions.Builder> options = _ -> {};

        private TopicBuilder(TopicRef<T> topic) {
            this(topic, new PipelineSteps<>());
        }

        private TopicBuilder(TopicRef<T> topic, PipelineSteps<T> steps) {
            super(steps);
            this.topic = topic;
            this.builder = new Builder<>(steps);
        }

        @Override
        TopicBuilder<T> self() {
            return this;
        }

        /** Customizes this topic's {@link TopicOptions} starting from engine defaults. */
        public TopicBuilder<T> configure(Consumer<TopicOptions.Builder> configurer) {
            options = options.andThen(configurer);
            return this;
        }

        /** Sets the default per-batch concurrency cap for concurrent steps; see {@link Builder#stepConcurrency(int)}. */
        public TopicBuilder<T> stepConcurrency(int maxConcurrency) {
            builder.stepConcurrency(maxConcurrency);
            return this;
        }

        /** Applies a reusable pipeline fragment; see {@link Builder#apply(Consumer)}. */
        public TopicBuilder<T> apply(Consumer<Builder<T>> configurer) {
            builder.apply(configurer);
            return this;
        }

        /** Registers a pipeline-local {@link ClaimContext}; see {@link Builder#context(Class, ClaimContextRegistration.Factory)}. */
        public <C extends ClaimContext> TopicBuilder<T> context(
            Class<? super C> type,
            ClaimContextRegistration.Factory<C> factory
        ) {
            builder.context(type, factory);
            return this;
        }

        /** Registers a pipeline-local {@link ClaimContextRegistration}; see {@link Builder#context(ClaimContextRegistration)}. */
        public TopicBuilder<T> context(ClaimContextRegistration<?> registration) {
            builder.context(registration);
            return this;
        }

        /** Builds a {@link PipelineHandler} bound to the configured {@link TopicRef}. */
        public PipelineHandler<T> build() {
            return new PipelineRuntime.BoundPipelineHandler<>(topic, options, builder.build());
        }
    }
}
