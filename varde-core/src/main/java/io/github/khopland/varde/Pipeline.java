package io.github.khopland.varde;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

import org.jspecify.annotations.Nullable;

/**
 * The finished steps of a {@link PipelineHandler}, built with {@link #builder()} or
 * {@link #forTopic(Class)}.
 *
 * <p>Steps run in registration order, each for every task that is still active, on the batch's own
 * thread, sharing a per-batch {@link Context}:
 * <ul>
 *   <li>A task continues while steps return {@link Decision.Success}, and leaves the pipeline as soon
 *       as a step returns any other {@link Decision}. Tasks still active after the last step succeed.</li>
 *   <li>Steps pass intermediate values to later steps through {@link Context#register(Class, Object)}
 *       (batch-wide) and {@link Context#register(Task, Class, Object)} (per-task), and read both
 *       dynamic values and registered {@link BatchContext}s via {@link Context#require} and
 *       {@link Context#probe}.</li>
 *   <li>An exception in a per-task step ({@link StepBuilder#withEach}, {@link StepBuilder#withEachConcurrent},
 *       {@link StepBuilder#sendAtEnd}) retries that task only. An exception in a batch step
 *       ({@link StepBuilder#with}, {@link StepBuilder#prefetch}) retries every task still active. Inside
 *       {@link StepBuilder#parallel}, each branch follows the same rules independently and results are
 *       merged with {@link Decision#merge} at the join. The topic's {@link RetryPolicy} classifies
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
     * <p>Holds batch-wide and per-task values registered dynamically by earlier steps (by type, by
     * {@code (type, qualifier)}, or via a reusable {@link Key}), and resolves engine-level and
     * pipeline-local {@link BatchContext}s through {@link #require(Class)} and {@link #probe(Class)}.
     * Thread-safe for concurrent use inside {@link StepBuilder#parallel},
     * {@link StepBuilder#withEachConcurrent}, and {@link StepBuilder#doEachConcurrent}.
     */
    public static final class Context {
        /**
         * Type-safe key distinguishing multiple values of the same Java type in {@link Context}
         * (for example two {@code Part} values qualified as {@code "payer"} and {@code "recipient"}).
         *
         * <p>A {@code Key} of {@code (name, type)} addresses the same slot as the
         * {@code (type, name)} qualifier overloads.
         *
         * @param <C> value type
         */
        public static final class Key<C> {
            private final String name;
            private final Class<C> type;

            private Key(String name, Class<C> type) {
                this.name = requireQualifier(name);
                this.type = Objects.requireNonNull(type, "type");
            }

            /** Creates a key identified by {@code (type, name)}. */
            public static <C> Key<C> of(String name, Class<C> type) {
                return new Key<>(name, type);
            }

            public String name() {
                return name;
            }

            public Class<C> type() {
                return type;
            }

            @Override
            public boolean equals(@Nullable Object o) {
                return this == o || (o instanceof Key<?> other && name.equals(other.name) && type.equals(other.type));
            }

            @Override
            public int hashCode() {
                return 31 * type.hashCode() + name.hashCode();
            }

            @Override
            public String toString() {
                return type.getSimpleName() + "[" + name + "]";
            }
        }

        private record Slot(Class<?> type, @Nullable String qualifier) {
            String describe() {
                return qualifier == null
                    ? type.getName()
                    : type.getName() + " (qualifier '" + qualifier + "')";
            }

            String requireCall(@Nullable String taskArg) {
                String args = qualifier == null
                    ? type.getSimpleName() + ".class"
                    : type.getSimpleName() + ".class, \"" + qualifier + "\"";
                return taskArg == null
                    ? "require(" + args + ")"
                    : "require(" + taskArg + ", " + args + ")";
            }
        }

        private final Task<?> sampleTask;
        private final Set<Long> taskIds;
        private final ConcurrentHashMap<Slot, Object> batchValues = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<Long, ConcurrentHashMap<Slot, Object>> taskValues = new ConcurrentHashMap<>();

        Context(List<? extends Task<?>> tasks) {
            this.sampleTask = tasks.getFirst();
            Set<Long> ids = HashSet.newHashSet(tasks.size());
            for (Task<?> task : tasks) {
                ids.add(task.id());
            }
            this.taskIds = ids;
        }

        private static String requireQualifier(String qualifier) {
            Objects.requireNonNull(qualifier, "qualifier");
            if (qualifier.isBlank()) {
                throw new IllegalArgumentException("Qualifier must not be blank");
            }
            return qualifier;
        }

        /**
         * Registers a batch-wide value under {@code type} for later steps in this batch.
         *
         * @throws IllegalStateException if {@code type} is already registered on this batch
         */
        public <C> void register(Class<C> type, C value) {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(value, "value");
            if (sampleTask.findContext(type).isPresent()) {
                throw new IllegalStateException(
                    "Context already bound by BatchContext for " + type.getName());
            }
            registerBatchSlot(new Slot(type, null), value);
        }

        /**
         * Registers a qualified batch-wide value under {@code (type, qualifier)} for later steps in this batch.
         *
         * @throws IllegalStateException if {@code (type, qualifier)} is already registered on this batch
         */
        public <C> void register(Class<C> type, String qualifier, C value) {
            Objects.requireNonNull(type, "type");
            String q = requireQualifier(qualifier);
            Objects.requireNonNull(value, "value");
            registerBatchSlot(new Slot(type, q), value);
        }

        /**
         * Registers a batch-wide value under {@code key} for later steps in this batch.
         *
         * @throws IllegalStateException if {@code key} is already registered on this batch
         */
        public <C> void register(Key<C> key, C value) {
            Objects.requireNonNull(key, "key");
            register(key.type(), key.name(), value);
        }

        private void registerBatchSlot(Slot slot, Object value) {
            if (batchValues.putIfAbsent(slot, value) != null) {
                throw new IllegalStateException("Context already registered for " + slot.describe());
            }
        }

        /**
         * Returns the batch-wide value or {@link BatchContext} registered under {@code type},
         * or empty if none is present.
         */
        public <C> Optional<C> probe(Class<C> type) {
            Objects.requireNonNull(type, "type");
            Object dynamic = batchValues.get(new Slot(type, null));
            if (dynamic != null) {
                return Optional.of(type.cast(dynamic));
            }
            return sampleTask.findContext(type);
        }

        /**
         * Returns the qualified batch-wide value registered under {@code (type, qualifier)},
         * or empty if none is present.
         */
        public <C> Optional<C> probe(Class<C> type, String qualifier) {
            Objects.requireNonNull(type, "type");
            String q = requireQualifier(qualifier);
            Object dynamic = batchValues.get(new Slot(type, q));
            return dynamic != null ? Optional.of(type.cast(dynamic)) : Optional.empty();
        }

        /** Returns the batch-wide value registered under {@code key}, or empty if none is present. */
        public <C> Optional<C> probe(Key<C> key) {
            Objects.requireNonNull(key, "key");
            return probe(key.type(), key.name());
        }

        /**
         * Returns the batch-wide value or {@link BatchContext} registered under {@code type}.
         *
         * @throws IllegalStateException if no value or {@link BatchContext} is registered under {@code type}
         */
        public <C> C require(Class<C> type) {
            Optional<C> found = probe(type);
            if (found.isPresent()) {
                return found.get();
            }
            throw missingBatch(new Slot(type, null));
        }

        /**
         * Returns the qualified batch-wide value registered under {@code (type, qualifier)}.
         *
         * @throws IllegalStateException if no value is registered under {@code (type, qualifier)}
         */
        public <C> C require(Class<C> type, String qualifier) {
            Optional<C> found = probe(type, qualifier);
            if (found.isPresent()) {
                return found.get();
            }
            throw missingBatch(new Slot(type, requireQualifier(qualifier)));
        }

        /**
         * Returns the batch-wide value registered under {@code key}.
         *
         * @throws IllegalStateException if no value is registered under {@code key}
         */
        public <C> C require(Key<C> key) {
            Objects.requireNonNull(key, "key");
            return require(key.type(), key.name());
        }

        private IllegalStateException missingBatch(Slot slot) {
            if (hasPerTaskSlot(slot)) {
                return new IllegalStateException(
                    "No batch context registered for " + slot.describe() + " on topic '" + sampleTask.topic()
                        + "', but it is registered per-task; use " + slot.requireCall("task"));
            }
            return new IllegalStateException(
                "No context registered for " + slot.describe() + " on topic '" + sampleTask.topic() + "'");
        }

        private boolean hasPerTaskSlot(Slot slot) {
            for (ConcurrentHashMap<Slot, Object> perTask : taskValues.values()) {
                if (perTask.containsKey(slot)) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Registers a per-task value under {@code type} for {@code task} in this batch.
         *
         * @throws IllegalArgumentException if {@code task} does not belong to this batch
         * @throws IllegalStateException if {@code type} is already registered for {@code task}
         */
        public <C> void register(Task<?> task, Class<C> type, C value) {
            Objects.requireNonNull(task, "task");
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(value, "value");
            registerTaskSlot(task, new Slot(type, null), value);
        }

        /**
         * Registers a qualified per-task value under {@code (type, qualifier)} for {@code task} in this batch.
         *
         * @throws IllegalArgumentException if {@code task} does not belong to this batch
         * @throws IllegalStateException if {@code (type, qualifier)} is already registered for {@code task}
         */
        public <C> void register(Task<?> task, Class<C> type, String qualifier, C value) {
            Objects.requireNonNull(task, "task");
            Objects.requireNonNull(type, "type");
            String q = requireQualifier(qualifier);
            Objects.requireNonNull(value, "value");
            registerTaskSlot(task, new Slot(type, q), value);
        }

        /**
         * Registers a per-task value under {@code key} for {@code task} in this batch.
         *
         * @throws IllegalArgumentException if {@code task} does not belong to this batch
         * @throws IllegalStateException if {@code key} is already registered for {@code task}
         */
        public <C> void register(Task<?> task, Key<C> key, C value) {
            Objects.requireNonNull(key, "key");
            register(task, key.type(), key.name(), value);
        }

        private void registerTaskSlot(Task<?> task, Slot slot, Object value) {
            long id = task.id();
            if (!taskIds.contains(id)) {
                throw new IllegalArgumentException("Task " + id + " does not belong to this batch");
            }
            ConcurrentHashMap<Slot, Object> perTask =
                taskValues.computeIfAbsent(id, _ -> new ConcurrentHashMap<>());
            if (perTask.putIfAbsent(slot, value) != null) {
                throw new IllegalStateException(
                    "Context already registered for " + slot.describe() + " on task " + id);
            }
        }

        /**
         * Returns the per-task value registered under {@code type} for {@code task}, or empty if none
         * was registered for that task.
         */
        public <C> Optional<C> probe(Task<?> task, Class<C> type) {
            Objects.requireNonNull(task, "task");
            Objects.requireNonNull(type, "type");
            return probeTaskSlot(task, type, new Slot(type, null));
        }

        /**
         * Returns the qualified per-task value registered under {@code (type, qualifier)} for
         * {@code task}, or empty if none was registered for that task.
         */
        public <C> Optional<C> probe(Task<?> task, Class<C> type, String qualifier) {
            Objects.requireNonNull(task, "task");
            Objects.requireNonNull(type, "type");
            return probeTaskSlot(task, type, new Slot(type, requireQualifier(qualifier)));
        }

        /** Returns the per-task value registered under {@code key} for {@code task}, or empty if none was registered. */
        public <C> Optional<C> probe(Task<?> task, Key<C> key) {
            Objects.requireNonNull(key, "key");
            return probe(task, key.type(), key.name());
        }

        private <C> Optional<C> probeTaskSlot(Task<?> task, Class<C> type, Slot slot) {
            ConcurrentHashMap<Slot, Object> perTask = taskValues.get(task.id());
            if (perTask == null) {
                return Optional.empty();
            }
            Object value = perTask.get(slot);
            return value != null ? Optional.of(type.cast(value)) : Optional.empty();
        }

        /**
         * Returns the per-task value registered under {@code type} for {@code task}.
         *
         * @throws IllegalStateException if no value was registered under {@code type} for {@code task}
         */
        public <C> C require(Task<?> task, Class<C> type) {
            Optional<C> found = probe(task, type);
            if (found.isPresent()) {
                return found.get();
            }
            throw missingTask(task, new Slot(type, null), probe(type).isPresent());
        }

        /**
         * Returns the qualified per-task value registered under {@code (type, qualifier)} for {@code task}.
         *
         * @throws IllegalStateException if no value was registered under {@code (type, qualifier)} for {@code task}
         */
        public <C> C require(Task<?> task, Class<C> type, String qualifier) {
            String q = requireQualifier(qualifier);
            Optional<C> found = probe(task, type, q);
            if (found.isPresent()) {
                return found.get();
            }
            throw missingTask(task, new Slot(type, q), probe(type, q).isPresent());
        }

        /**
         * Returns the per-task value registered under {@code key} for {@code task}.
         *
         * @throws IllegalStateException if no value was registered under {@code key} for {@code task}
         */
        public <C> C require(Task<?> task, Key<C> key) {
            Objects.requireNonNull(key, "key");
            return require(task, key.type(), key.name());
        }

        private IllegalStateException missingTask(Task<?> task, Slot slot, boolean existsBatchWide) {
            if (existsBatchWide) {
                return new IllegalStateException(
                    "No per-task context registered for " + slot.describe() + " on task " + task.id()
                        + ", but it is registered batch-wide; use " + slot.requireCall(null));
            }
            return new IllegalStateException(
                "No context registered for " + slot.describe() + " on task " + task.id());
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
    private final List<BatchContextRegistration<?>> localContexts;
    private final int defaultStepConcurrency;

    private Pipeline(Steps<T> steps, List<BatchContextRegistration<?>> localContexts) {
        this.stepNames = List.copyOf(steps.stepNames);
        this.nodes = List.copyOf(steps.nodes);
        this.requiredContexts = Collections.unmodifiableSet(new LinkedHashSet<>(steps.requiredContexts));
        this.localContexts = List.copyOf(localContexts);
        this.defaultStepConcurrency = steps.defaultStepConcurrency;
    }

    /** Starts a pipeline builder for {@link PipelineHandler#pipeline(Builder)} or direct testing. */
    public static <T> Builder<T> builder() {
        return new Builder<>(new Steps<>(new int[]{0}));
    }

    /**
     * Starts a fluent builder that configures both {@link TopicOptions} and pipeline steps for
     * {@code topic}, returning a {@link PipelineHandler} ready for {@link Varde.Builder#handler} or
     * Spring {@code @Bean} auto-discovery.
     */
    public static <T> TopicBuilder<T> forTopic(Class<? extends TopicSpec<T>> topic) {
        Objects.requireNonNull(topic, "topic");
        SpecResolver.resolveTopic(topic);
        return new TopicBuilder<>(topic);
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
     * The {@link BatchContext} types required by the steps. {@link Varde#start()} fails when one of
     * them is provided by neither an engine-level nor a pipeline-local {@link BatchContextRegistration}.
     */
    public Set<Class<?>> requiredContexts() {
        return requiredContexts;
    }

    /** Pipeline-local {@link BatchContextRegistration}s declared on this pipeline. */
    public List<BatchContextRegistration<?>> localContexts() {
        return localContexts;
    }

    @Override
    public Map<Long, Decision> handle(List<Task<T>> batch) {
        Objects.requireNonNull(batch, "batch");
        return PipelineRuntime.handle(batch, nodes, localContexts, defaultStepConcurrency);
    }

    private static String requireStepName(String name) {
        Objects.requireNonNull(name, "name");
        if (name.isBlank()) {
            throw new IllegalArgumentException("Step name must not be blank");
        }
        return name;
    }

    private static int requirePositiveConcurrency(int maxConcurrency) {
        if (maxConcurrency < 1) {
            throw new IllegalArgumentException("maxConcurrency must be >= 1, got " + maxConcurrency);
        }
        return maxConcurrency;
    }

    /** The steps declared so far, shared by the builders that add to the same pipeline. */
    static final class Steps<T> {
        private final List<String> stepNames = new ArrayList<>();
        private final List<PipelineRuntime.Node<T>> nodes = new ArrayList<>();
        private final Set<Class<?>> requiredContexts = new LinkedHashSet<>();
        private final List<BatchContextRegistration<?>> localContexts = new ArrayList<>();
        private final int[] stepCounter;
        private int defaultStepConcurrency = DEFAULT_STEP_CONCURRENCY;
        private boolean hasBatchCommit;

        private Steps(int[] stepCounter) {
            this.stepCounter = stepCounter;
        }

        private Pipeline<T> build() {
            if (nodes.isEmpty()) {
                throw new IllegalStateException("Pipeline must have at least one step");
            }
            Map<Class<?>, String> bound = new HashMap<>();
            for (BatchContextRegistration<?> reg : localContexts) {
                for (Class<?> type : reg.types()) {
                    String existing = bound.putIfAbsent(type, reg.name());
                    if (existing != null) {
                        throw new IllegalStateException(
                            "Duplicate pipeline BatchContext binding for " + type.getName()
                                + " (registered by '" + existing + "' and '" + reg.name() + "')");
                    }
                }
            }
            List<BatchContextRegistration<?>> contexts = new ArrayList<>(localContexts);
            if (hasBatchCommit) {
                contexts.add(BatchContextRegistration.of(
                    PipelineRuntime.BatchCommitCoordinator.class,
                    (_, _) -> new PipelineRuntime.BatchCommitCoordinator()));
            }
            return new Pipeline<>(this, contexts);
        }
    }

    /**
     * The steps every pipeline builder offers: {@link Builder}, {@link Branch} and {@link TopicBuilder}.
     *
     * @param <T> payload type
     * @param <SELF> the builder type returned for chaining
     */
    public abstract static sealed class StepBuilder<T, SELF extends StepBuilder<T, SELF>>
        permits Builder, Branch, TopicBuilder {

        final Steps<T> steps;

        private StepBuilder(Steps<T> steps) {
            this.steps = steps;
        }

        /** This builder, for chaining. */
        abstract SELF self();

        /** Called before every change to the steps; a builder that can no longer change throws here. */
        void beforeStep() {
        }

        private String defaultStepName() {
            return "step-" + (steps.stepCounter[0] + 1);
        }

        private SELF add(String name, PipelineRuntime.Node<T> node) {
            beforeStep();
            steps.stepNames.add(requireStepName(name));
            steps.stepCounter[0]++;
            steps.nodes.add(node);
            return self();
        }

        /** Adds an unnamed per-task step (default name {@code step-<n>}). */
        public SELF withEach(TaskStep<T> step) {
            return withEach(defaultStepName(), step);
        }

        /**
         * Adds a named per-task step. A task continues on {@link Decision.Success} and leaves the
         * pipeline on any other decision. An exception retries only that task.
         */
        public SELF withEach(String name, TaskStep<T> step) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(step, "step");
            return add(stepName, run -> run.each(stepName, (slot, task) ->
                run.applyDecision(slot, stepName, step.run(task, run.context()))));
        }

        /** Adds an unnamed void per-task step (default name {@code step-<n>}). */
        public SELF doEach(TaskAction<T> action) {
            return doEach(defaultStepName(), action);
        }

        /**
         * Adds a named per-task step that performs work or registers context and always continues
         * unless it throws (an exception retries only that task).
         */
        public SELF doEach(String name, TaskAction<T> action) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(action, "action");
            return add(stepName, run -> run.each(stepName, (_, task) ->
                action.run(task, run.context())));
        }

        /**
         * Adds an unnamed concurrent per-task step bounded by the pipeline's
         * {@link Builder#stepConcurrency(int)} (default {@link Pipeline#DEFAULT_STEP_CONCURRENCY}).
         */
        public SELF withEachConcurrent(TaskStep<T> step) {
            return withEachConcurrentInternal(defaultStepName(), 0, step);
        }

        /** Named variant of {@link #withEachConcurrent(TaskStep)}. */
        public SELF withEachConcurrent(String name, TaskStep<T> step) {
            return withEachConcurrentInternal(requireStepName(name), 0, step);
        }

        /** Concurrent per-task step with an explicit per-batch concurrency limit {@code maxConcurrency}. */
        public SELF withEachConcurrent(int maxConcurrency, TaskStep<T> step) {
            return withEachConcurrentInternal(defaultStepName(), requirePositiveConcurrency(maxConcurrency), step);
        }

        /**
         * Adds a named per-task step that runs active tasks concurrently on virtual threads, capped
         * at {@code maxConcurrency} tasks in flight per batch.
         *
         * <p>{@link Context} and {@link BatchSender} are safe to use concurrently; any custom
         * {@link BatchContext} called from {@code step} must also be thread-safe. Tasks in the same
         * batch with identical identifiers may run simultaneously unless {@link #deduplicate()} ran first.
         */
        public SELF withEachConcurrent(String name, int maxConcurrency, TaskStep<T> step) {
            return withEachConcurrentInternal(
                requireStepName(name), requirePositiveConcurrency(maxConcurrency), step);
        }

        private SELF withEachConcurrentInternal(String stepName, int limit, TaskStep<T> step) {
            Objects.requireNonNull(step, "step");
            return add(stepName, run -> run.eachConcurrent(stepName, limit, (slot, task) ->
                run.applyDecision(slot, stepName, step.run(task, run.context()))));
        }

        /**
         * Adds an unnamed concurrent void per-task step bounded by the pipeline's
         * {@link Builder#stepConcurrency(int)} (default {@link Pipeline#DEFAULT_STEP_CONCURRENCY}).
         */
        public SELF doEachConcurrent(TaskAction<T> action) {
            return doEachConcurrentInternal(defaultStepName(), 0, action);
        }

        /** Named variant of {@link #doEachConcurrent(TaskAction)}. */
        public SELF doEachConcurrent(String name, TaskAction<T> action) {
            return doEachConcurrentInternal(requireStepName(name), 0, action);
        }

        /** Concurrent void per-task step with an explicit per-batch concurrency limit {@code maxConcurrency}. */
        public SELF doEachConcurrent(int maxConcurrency, TaskAction<T> action) {
            return doEachConcurrentInternal(defaultStepName(), requirePositiveConcurrency(maxConcurrency), action);
        }

        /**
         * Adds a named void per-task step that runs active tasks concurrently on virtual threads,
         * capped at {@code maxConcurrency} tasks in flight per batch.
         *
         * <p>See {@link #withEachConcurrent(String, int, TaskStep)} for thread-safety notes.
         */
        public SELF doEachConcurrent(String name, int maxConcurrency, TaskAction<T> action) {
            return doEachConcurrentInternal(
                requireStepName(name), requirePositiveConcurrency(maxConcurrency), action);
        }

        private SELF doEachConcurrentInternal(String stepName, int limit, TaskAction<T> action) {
            Objects.requireNonNull(action, "action");
            return add(stepName, run -> run.eachConcurrent(stepName, limit, (_, task) ->
                action.run(task, run.context())));
        }

        /** Adds an unnamed batch-wide step (default name {@code step-<n>}). */
        public SELF with(BatchStep<T> step) {
            return with(defaultStepName(), step);
        }

        /**
         * Adds a named batch-wide step receiving all still-active tasks. Any active task omitted
         * from the returned map, or mapped to {@link Decision.Success}, continues; any other
         * decision stops that task. An exception retries every task still active.
         */
        public SELF with(String name, BatchStep<T> step) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(step, "step");
            return add(stepName, run -> run.bulk(stepName, slots -> {
                Map<Long, Decision> out = step.run(run.tasks(slots), run.context());
                if (out == null) {
                    throw new VardeException("Pipeline step '" + stepName + "' returned null");
                }
                // Validate every entry for active tasks first so a bad map never leaves the batch half applied
                for (int slot : slots) {
                    long id = run.task(slot).id();
                    if (out.containsKey(id) && out.get(id) == null) {
                        throw new VardeException("Pipeline step '" + stepName + "' returned null for task " + id);
                    }
                }
                for (int slot : slots) {
                    long id = run.task(slot).id();
                    if (out.containsKey(id)) {
                        run.applyDecision(slot, stepName, out.get(id));
                    }
                }
            }));
        }

        /** Adds an unnamed batch-wide prefetch or preparation step (default name {@code step-<n>}). */
        public SELF prefetch(BatchAction<T> action) {
            return prefetch(defaultStepName(), action);
        }

        /**
         * Adds a named batch-wide prefetch or preparation step that runs once for all still-active
         * tasks. An exception retries every task still active.
         */
        public SELF prefetch(String name, BatchAction<T> action) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(action, "action");
            return add(stepName, run -> run.bulk(stepName, slots -> action.run(run.tasks(slots), run.context())));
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
         * <p>{@link Context}, {@link BatchSender}, and {@link Task} hooks/pushes are thread-safe;
         * any custom {@link BatchContext} called from parallel branches must also be thread-safe.
         */
        @SafeVarargs
        public final SELF parallel(
            Consumer<Branch<T>> first,
            Consumer<Branch<T>> second,
            Consumer<Branch<T>>... additional
        ) {
            Objects.requireNonNull(first, "first");
            Objects.requireNonNull(second, "second");
            Objects.requireNonNull(additional, "additional");
            List<Consumer<Branch<T>>> branches = new ArrayList<>(2 + additional.length);
            branches.add(first);
            branches.add(second);
            for (Consumer<Branch<T>> branch : additional) {
                branches.add(branch);
            }
            return parallel(branches);
        }

        /**
         * Runs two or more parallel branches concurrently on virtual threads over the active batch;
         * see {@link #parallel(Consumer, Consumer, Consumer[])}.
         */
        public SELF parallel(List<Consumer<Branch<T>>> branches) {
            beforeStep();
            Objects.requireNonNull(branches, "branches");
            if (branches.size() < 2) {
                throw new IllegalArgumentException("parallel requires at least 2 branches");
            }
            int[] branchCounter = {steps.stepCounter[0]};
            List<Branch<T>> built = new ArrayList<>(branches.size());
            for (Consumer<Branch<T>> consumer : branches) {
                Objects.requireNonNull(consumer, "branch");
                Branch<T> branch = new Branch<>(new Steps<>(branchCounter));
                try {
                    consumer.accept(branch);
                } finally {
                    branch.close();
                }
                if (branch.steps.nodes.isEmpty()) {
                    throw new IllegalArgumentException("Parallel branch must declare at least one step");
                }
                built.add(branch);
            }
            List<List<PipelineRuntime.Node<T>>> branchNodes = new ArrayList<>(built.size());
            for (Branch<T> branch : built) {
                Steps<T> branchSteps = branch.steps;
                steps.stepNames.addAll(branchSteps.stepNames);
                steps.requiredContexts.addAll(branchSteps.requiredContexts);
                steps.hasBatchCommit |= branchSteps.hasBatchCommit;
                branchNodes.add(List.copyOf(branchSteps.nodes));
            }
            steps.stepCounter[0] = branchCounter[0];
            List<List<PipelineRuntime.Node<T>>> immutableBranches = List.copyOf(branchNodes);
            steps.nodes.add(run -> run.parallel(immutableBranches));
            return self();
        }

        /**
         * Hands a message to the batch's {@code sender} for each active task. The sender sends all
         * messages with one call after every task in the batch is decided, leaving out tasks that
         * did not end in {@link Decision.Success}.
         */
        public <M> SELF sendAtEnd(Class<? extends BatchSender<M>> sender, MessageFactory<T, M> message) {
            Objects.requireNonNull(sender, "sender");
            return sendAtEnd("send:" + sender.getSimpleName(), sender, message);
        }

        /** Named variant of {@link #sendAtEnd(Class, MessageFactory)}. */
        public <M> SELF sendAtEnd(String name, Class<? extends BatchSender<M>> sender, MessageFactory<T, M> message) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(sender, "sender");
            Objects.requireNonNull(message, "message");
            requireContext(sender);
            return add(stepName, run -> run.each(stepName, (_, task) -> {
                M m = message.create(task, run.context());
                if (m != null) {
                    task.context(sender).add(task, m);
                }
            }));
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
            return deduplicateBy(defaultStepName(), key);
        }

        /** Named variant of {@link #deduplicateBy(KeyExtractor)}. */
        public SELF deduplicateBy(String name, KeyExtractor<T> key) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(key, "key");
            return add(stepName, run -> {
                Map<Object, Integer> latestByKey = new HashMap<>();
                run.each(stepName, (slot, task) -> {
                    Object k = key.key(task, run.context());
                    if (k == null) {
                        return;
                    }
                    Integer prevSlot = latestByKey.get(k);
                    if (prevSlot == null) {
                        latestByKey.put(k, slot);
                    } else if (task.id() >= run.task(prevSlot).id()) {
                        run.applyDecision(prevSlot, stepName, Decision.filtered("duplicate in batch"));
                        latestByKey.put(k, slot);
                    } else {
                        run.applyDecision(slot, stepName, Decision.filtered("duplicate in batch"));
                    }
                });
            });
        }

        /**
         * Skips active tasks for which {@code predicate} returns {@code true}, marking them
         * {@link Decision#filtered(String)}. Tasks where {@code predicate} returns {@code false}
         * continue to the next step.
         */
        public SELF skipIf(TaskPredicate<T> predicate) {
            String stepName = defaultStepName();
            return skipIf(stepName, stepName, predicate);
        }

        /** Named variant of {@link #skipIf(TaskPredicate)}; uses {@code name} as the filter detail. */
        public SELF skipIf(String name, TaskPredicate<T> predicate) {
            String stepName = requireStepName(name);
            return skipIf(stepName, stepName, predicate);
        }

        /** Named variant of {@link #skipIf(TaskPredicate)} with an explicit filter detail {@code reason}. */
        public SELF skipIf(String name, String reason, TaskPredicate<T> predicate) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(reason, "reason");
            Objects.requireNonNull(predicate, "predicate");
            return add(stepName, run -> run.each(stepName, (slot, task) -> {
                if (predicate.test(task, run.context())) {
                    run.applyDecision(slot, stepName, Decision.filtered(reason));
                }
            }));
        }

        /**
         * Stages a downstream key-only task on {@code topic} reusing each active task's
         * {@link Task#identifier()}. Only committed if the task ends in {@link Decision.Success}.
         */
        public SELF sameKey(Class<? extends KeyTopicSpec> topic) {
            Objects.requireNonNull(topic, "topic");
            String topicName = SpecResolver.resolveTopic(topic).name();
            return sameKey("push:" + topicName, topic);
        }

        /** Named variant of {@link #sameKey(Class)}. */
        public SELF sameKey(String name, Class<? extends KeyTopicSpec> topic) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(topic, "topic");
            SpecResolver.resolveTopic(topic);
            return add(stepName, run -> run.each(stepName, (_, task) -> task.sameKey(topic)));
        }

        /**
         * Stages a downstream task on {@code topic} reusing each active task's
         * {@link Task#identifier()} with the payload produced by {@code payload} (returning
         * {@code null} skips pushing for that task). Only committed on {@link Decision.Success}.
         */
        public <C> SELF sameKey(Class<? extends TopicSpec<C>> topic, PayloadFactory<T, C> payload) {
            Objects.requireNonNull(topic, "topic");
            String topicName = SpecResolver.resolveTopic(topic).name();
            return sameKey("push:" + topicName, topic, payload);
        }

        /** Named variant of {@link #sameKey(Class, PayloadFactory)}. */
        public <C> SELF sameKey(String name, Class<? extends TopicSpec<C>> topic, PayloadFactory<T, C> payload) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(payload, "payload");
            SpecResolver.resolveTopic(topic);
            return add(stepName, run -> run.each(stepName, (_, task) -> {
                C value = payload.create(task, run.context());
                if (value != null) {
                    task.sameKey(topic, value);
                }
            }));
        }

        /**
         * Stages a downstream {@link TaskDraft} produced by {@code draft} for each active task
         * (returning {@code null} skips pushing for that task). Only committed on {@link Decision.Success}.
         */
        public <C> SELF push(DraftFactory<T, C> draft) {
            return push(defaultStepName(), draft);
        }

        /** Named variant of {@link #push(DraftFactory)}. */
        public <C> SELF push(String name, DraftFactory<T, C> draft) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(draft, "draft");
            return add(stepName, run -> run.each(stepName, (_, task) -> {
                TaskDraft<C> next = draft.create(task, run.context());
                if (next != null) {
                    task.push(next);
                }
            }));
        }

        /**
         * Registers a {@link Task#onCommit(CommitHook)} callback for each active task without
         * holding a database connection during earlier steps. Runs only if the task succeeds.
         */
        public SELF onCommit(CommitStep<T> step) {
            return onCommit(defaultStepName(), step);
        }

        /** Named variant of {@link #onCommit(CommitStep)}. */
        public SELF onCommit(String name, CommitStep<T> step) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(step, "step");
            return add(stepName, run -> run.each(stepName, (_, task) -> {
                Context ctx = run.context();
                task.onCommit(conn -> step.run(conn, task, ctx));
            }));
        }

        /**
         * Registers batch-level JDBC work executed once on Varde's completion {@link Connection}
         * for all tasks that were active at this step and end in {@link Decision.Success}. When a
         * batch commit falls back to per-task commits, {@code step} is called with a single-task list.
         */
        public SELF onCommitBatch(BatchCommitStep<T> step) {
            return onCommitBatch(defaultStepName(), step);
        }

        /** Named variant of {@link #onCommitBatch(BatchCommitStep)}. */
        public SELF onCommitBatch(String name, BatchCommitStep<T> step) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(step, "step");
            beforeStep();
            steps.hasBatchCommit = true;
            return add(stepName, run -> run.bulk(stepName, slots -> {
                Map<Long, Task<T>> eligible = LinkedHashMap.newLinkedHashMap(slots.size());
                for (int slot : slots) {
                    Task<T> task = run.task(slot);
                    eligible.put(task.id(), task);
                }
                PipelineRuntime.BatchCommitCoordinator coordinator =
                    run.task(slots.getFirst()).context(PipelineRuntime.BatchCommitCoordinator.class);
                coordinator.stage(step, Collections.unmodifiableMap(eligible), run.context());
            }));
        }

        /**
         * Declares that this pipeline requires a {@link BatchContext} bound to {@code type}.
         * {@link Varde#start()} fails fast if no engine-level or pipeline-local registration provides it.
         */
        public SELF requireContext(Class<?> type) {
            beforeStep();
            steps.requiredContexts.add(Objects.requireNonNull(type, "type"));
            return self();
        }
    }

    /** Fluent builder for pipeline steps and contexts. */
    public static final class Builder<T> extends StepBuilder<T, Builder<T>> {

        private Builder(Steps<T> steps) {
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
            steps.defaultStepConcurrency = requirePositiveConcurrency(maxConcurrency);
            return this;
        }

        /**
         * Applies a reusable pipeline fragment (for example a domain helper that registers a
         * {@link BatchContext} and adds its prefetch or consumer step in one call).
         */
        public Builder<T> apply(Consumer<Builder<T>> configurer) {
            Objects.requireNonNull(configurer, "configurer").accept(this);
            return this;
        }

        /**
         * Registers a pipeline-local {@link BatchContext} exposed via {@link Task#context(Class)}
         * under {@code type}, created once per claimed batch for this topic.
         */
        public <C extends BatchContext> Builder<T> context(
            Class<? super C> type,
            BatchContextRegistration.Factory<C> factory
        ) {
            return context(BatchContextRegistration.of(type, factory));
        }

        /** Registers a pipeline-local {@link BatchContextRegistration} for this topic. */
        public Builder<T> context(BatchContextRegistration<?> registration) {
            steps.localContexts.add(Objects.requireNonNull(registration, "registration"));
            return this;
        }

        /** Builds the immutable {@link Pipeline}. Requires at least one step. */
        public Pipeline<T> build() {
            return steps.build();
        }
    }

    /**
     * Fluent builder for a single branch inside {@link StepBuilder#parallel(Consumer, Consumer, Consumer[])}.
     *
     * <p>A branch declares its own sequential chain of steps and cannot be mutated after the enclosing
     * {@code parallel(...)} call returns.
     */
    public static final class Branch<T> extends StepBuilder<T, Branch<T>> {
        private boolean closed;

        private Branch(Steps<T> steps) {
            super(steps);
        }

        @Override
        Branch<T> self() {
            return this;
        }

        private void close() {
            closed = true;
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
     * Fluent builder returned by {@link Pipeline#forTopic(Class)} that configures {@link TopicOptions}
     * and pipeline steps in one place, returning a {@link PipelineHandler}.
     */
    public static final class TopicBuilder<T> extends StepBuilder<T, TopicBuilder<T>> {
        private final Class<? extends TopicSpec<T>> topic;
        private final Builder<T> builder;
        private Consumer<TopicOptions.Builder> optionsConfigurer = _ -> {};

        private TopicBuilder(Class<? extends TopicSpec<T>> topic) {
            this(topic, new Steps<>(new int[]{0}));
        }

        private TopicBuilder(Class<? extends TopicSpec<T>> topic, Steps<T> steps) {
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
            Objects.requireNonNull(configurer, "configurer");
            Consumer<TopicOptions.Builder> prev = this.optionsConfigurer;
            this.optionsConfigurer = b -> {
                prev.accept(b);
                configurer.accept(b);
            };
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

        /** Registers a pipeline-local {@link BatchContext}; see {@link Builder#context(Class, BatchContextRegistration.Factory)}. */
        public <C extends BatchContext> TopicBuilder<T> context(
            Class<? super C> type,
            BatchContextRegistration.Factory<C> factory
        ) {
            builder.context(type, factory);
            return this;
        }

        /** Registers a pipeline-local {@link BatchContextRegistration}; see {@link Builder#context(BatchContextRegistration)}. */
        public TopicBuilder<T> context(BatchContextRegistration<?> registration) {
            builder.context(registration);
            return this;
        }

        /** Builds a {@link PipelineHandler} bound to the configured {@link TopicSpec}. */
        public PipelineHandler<T> build() {
            return new PipelineRuntime.BoundPipelineHandler<>(topic, optionsConfigurer, builder.build());
        }
    }
}
