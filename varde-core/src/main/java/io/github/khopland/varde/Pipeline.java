package io.github.khopland.varde;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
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
 *   <li>An exception in a per-task step ({@link Builder#withEach}, {@link Builder#withEachConcurrent},
 *       {@link Builder#sendAtEnd}) retries that task only. An exception in a batch step
 *       ({@link Builder#with}, {@link Builder#prefetch}) retries every active task. Inside
 *       {@link Builder#parallel}, each branch follows the same rules independently and results are
 *       merged with {@link Decision#merge} at the join.</li>
 *       ({@link Builder#with}, {@link Builder#prefetch}) retries every task still active. The topic's
 *       {@link RetryPolicy} classifies both, as for any other handler.</li>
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

    /** Default per-batch concurrency cap for {@link Builder#withEachConcurrent} and {@link Builder#doEachConcurrent}. */
    public static final int DEFAULT_STEP_CONCURRENCY = 16;

    /**
     * Per-batch context passed to every pipeline step.
     *
     * <p>Holds batch-wide and per-task values registered dynamically by earlier steps (by type, by
     * {@code (type, qualifier)}, or via a reusable {@link Key}), and resolves engine-level and
     * pipeline-local {@link BatchContext}s through {@link #require(Class)} and {@link #probe(Class)}.
     * Thread-safe for concurrent use inside {@link Builder#parallel},
     * {@link Builder#withEachConcurrent}, and {@link Builder#doEachConcurrent}.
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

        private Context(List<? extends Task<?>> tasks) {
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

    /** Per-task predicate for {@link Builder#skipIf}: returning {@code true} filters the task out. */
    @FunctionalInterface
    public interface TaskPredicate<T> {
        boolean test(Task<T> task, Context ctx) throws Exception;
    }

    /** Creates the downstream payload for {@link Builder#sameKey}, or {@code null} to skip pushing. */
    @FunctionalInterface
    public interface PayloadFactory<T, C> {
        @Nullable C create(Task<T> task, Context ctx) throws Exception;
    }

    /** Creates a downstream {@link TaskDraft} for {@link Builder#push}, or {@code null} to skip pushing. */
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

    /** One step, run for a whole batch. */
    @FunctionalInterface
    private interface Node<T> {
        void run(Run<T> run);
    }

    /** One task's part of a step. */
    @FunctionalInterface
    private interface SlotStep<T> {
        void run(int slot, Task<T> task) throws Exception;
    }

    /** A step's work for the whole batch, given the slots of the tasks still active. */
    @FunctionalInterface
    private interface BulkStep {
        void run(List<Integer> slots) throws Exception;
    }

    private final List<String> stepNames;
    private final List<Node<T>> nodes;
    private final Set<Class<?>> requiredContexts;
    private final List<BatchContextRegistration<?>> localContexts;
    private final int defaultStepConcurrency;

    private Pipeline(
        List<String> stepNames,
        List<Node<T>> nodes,
        Set<Class<?>> requiredContexts,
        List<BatchContextRegistration<?>> localContexts,
        int defaultStepConcurrency
    ) {
        this.stepNames = stepNames;
        this.nodes = nodes;
        this.requiredContexts = requiredContexts;
        this.localContexts = localContexts;
        this.defaultStepConcurrency = defaultStepConcurrency;
    }

    /** Starts a pipeline builder for {@link PipelineHandler#pipeline(Builder)} or direct testing. */
    public static <T> Builder<T> builder() {
        return new Builder<>();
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
        if (batch.isEmpty()) {
            return Map.of();
        }
        if (localContexts.isEmpty()) {
            return runNodes(batch);
        }
        return handleWithLocalContexts(batch);
    }

    private Map<Long, Decision> runNodes(List<Task<T>> batch) {
        Run<T> run = new Run<>(batch, defaultStepConcurrency);
        for (Node<T> node : nodes) {
            node.run(run);
        }
        return run.result();
    }

    /**
     * Creates any pipeline-local {@link BatchContext}s that are not already bound on {@code batch}
     * (so standalone calls like {@code Pipeline.of(handler).handle(tasks)} behave like the engine,
     * while engine runs reuse the contexts {@code TopicWorker} already created and commits).
     */
    private Map<Long, Decision> handleWithLocalContexts(List<Task<T>> batch) {
        Task<T> first = batch.getFirst();
        List<BatchContextRegistration<?>> missing = new ArrayList<>();
        for (BatchContextRegistration<?> reg : localContexts) {
            boolean alreadyBound = reg.types().stream().allMatch(t -> first.findContext(t).isPresent());
            if (!alreadyBound) {
                missing.add(reg);
            }
        }
        if (missing.isEmpty()) {
            return runNodes(batch);
        }

        List<BatchContext> created = new ArrayList<>(missing.size());
        Map<Class<?>, Object> bound = new HashMap<>();
        try {
            String topic = first.topic();
            List<Task<T>> unmodifiableBatch = List.copyOf(batch);
            for (BatchContextRegistration<?> reg : missing) {
                BatchContext ctx = reg.create(topic, unmodifiableBatch);
                created.add(ctx);
                for (Class<?> type : reg.types()) {
                    if (first.findContext(type).isEmpty()) {
                        bound.put(type, ctx);
                    }
                }
            }
            Map<Class<?>, Object> unmodifiableBound = Collections.unmodifiableMap(bound);
            List<Task<T>> wrapped = new ArrayList<>(batch.size());
            for (Task<T> task : batch) {
                wrapped.add(new ContextTask<>(task, unmodifiableBound));
            }
            Map<Long, Decision> decisions = new LinkedHashMap<>(runNodes(wrapped));
            List<Task<T>> unmodifiableWrapped = Collections.unmodifiableList(wrapped);
            for (BatchContext ctx : created) {
                Map<Long, Decision> overrides = ctx.apply(unmodifiableWrapped, Collections.unmodifiableMap(decisions));
                if (overrides != null && !overrides.isEmpty()) {
                    for (Map.Entry<Long, Decision> entry : overrides.entrySet()) {
                        Decision existing = decisions.get(entry.getKey());
                        if (existing == null) {
                            throw new IllegalStateException(
                                "BatchContext.apply returned decision for unknown task id " + entry.getKey());
                        }
                        Decision override = Objects.requireNonNull(
                            entry.getValue(), "BatchContext.apply returned null Decision");
                        decisions.put(entry.getKey(), Decision.merge(existing, override));
                    }
                }
            }
            return Collections.unmodifiableMap(decisions);
        } catch (Throwable t) {
            Throwable cause = normalizeFailure(t);
            Decision retry = Decision.retry(cause);
            Map<Long, Decision> failed = LinkedHashMap.newLinkedHashMap(batch.size());
            for (Task<T> task : batch) {
                failed.put(task.id(), retry);
            }
            return Collections.unmodifiableMap(failed);
        } finally {
            closeContexts(created);
        }
    }

    private static void closeContexts(List<BatchContext> created) {
        for (int i = created.size() - 1; i >= 0; i--) {
            try {
                created.get(i).close();
            } catch (Exception _) {
                // Best-effort cleanup matching TopicWorker; errors during close are ignored.
            }
        }
    }

    private static Throwable normalizeFailure(Throwable t) {
        if (t instanceof VirtualMachineError fatal && !(t instanceof StackOverflowError)) {
            throw fatal;
        }
        if (t instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            return t;
        }
        if (Thread.currentThread().isInterrupted()) {
            InterruptedException wrapped = new InterruptedException("Pipeline interrupted");
            wrapped.initCause(t);
            return wrapped;
        }
        return t;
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

    /** Runs {@code body} with {@code task} as the current {@link TopicScope} and its task + step scopes open. */
    private static <R> R inScope(Task<?> task, String stepName, ScopedValue.CallableOp<R, Exception> body) throws Exception {
        try (VardeObserver.Scope taskScope = task.openScope();
             VardeObserver.Scope stepScope = task.openStepScope(stepName)) {
            try {
                return TopicScope.call(task, body);
            } catch (Throwable t) {
                stepScope.onError(t);
                taskScope.onError(t);
                throw t;
            }
        }
    }

    /** Fluent builder for pipeline steps and contexts. */
    public static final class Builder<T> {
        private final List<String> stepNames = new ArrayList<>();
        private final List<Node<T>> nodes = new ArrayList<>();
        private final Set<Class<?>> requiredContexts = new LinkedHashSet<>();
        private final List<BatchContextRegistration<?>> localContexts = new ArrayList<>();
        private final int[] stepCounter;
        private int defaultStepConcurrency = DEFAULT_STEP_CONCURRENCY;
        private boolean hasBatchCommit;

        private Builder() {
            this(new int[]{0});
        }

        private Builder(int[] stepCounter) {
            this.stepCounter = stepCounter;
        }

        /**
         * Sets the default per-batch concurrency cap for {@link #withEachConcurrent} and
         * {@link #doEachConcurrent} steps that do not specify an explicit limit (defaults to
         * {@link Pipeline#DEFAULT_STEP_CONCURRENCY}).
         */
        public Builder<T> stepConcurrency(int maxConcurrency) {
            this.defaultStepConcurrency = requirePositiveConcurrency(maxConcurrency);
            return this;
        }

        private String defaultStepName() {
            return "step-" + (stepCounter[0] + 1);
        }

        private Builder<T> add(String name, Node<T> node) {
            stepNames.add(requireStepName(name));
            stepCounter[0]++;
            nodes.add(node);
            return this;
        }

        /** Adds an unnamed per-task step (default name {@code step-<n>}). */
        public Builder<T> withEach(TaskStep<T> step) {
            return withEach(defaultStepName(), step);
        }

        /**
         * Adds a named per-task step. A task continues on {@link Decision.Success} and leaves the
         * pipeline on any other decision. An exception retries only that task.
         */
        public Builder<T> withEach(String name, TaskStep<T> step) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(step, "step");
            return add(stepName, run -> run.each(stepName, (slot, task) ->
                run.applyDecision(slot, stepName, step.run(task, run.context()))));
        }

        /** Adds an unnamed void per-task step (default name {@code step-<n>}). */
        public Builder<T> doEach(TaskAction<T> action) {
            return doEach(defaultStepName(), action);
        }

        /**
         * Adds a named per-task step that performs work or registers context and always continues
         * unless it throws (an exception retries only that task).
         */
        public Builder<T> doEach(String name, TaskAction<T> action) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(action, "action");
            return add(stepName, run -> run.each(stepName, (_, task) ->
                action.run(task, run.context())));
        }

        /**
         * Adds an unnamed concurrent per-task step bounded by the pipeline's {@link #stepConcurrency(int)}
         * (default {@link Pipeline#DEFAULT_STEP_CONCURRENCY}).
         */
        public Builder<T> withEachConcurrent(TaskStep<T> step) {
            return withEachConcurrentInternal(defaultStepName(), 0, step);
        }

        /** Named variant of {@link #withEachConcurrent(TaskStep)}. */
        public Builder<T> withEachConcurrent(String name, TaskStep<T> step) {
            return withEachConcurrentInternal(requireStepName(name), 0, step);
        }

        /** Concurrent per-task step with an explicit per-batch concurrency limit {@code maxConcurrency}. */
        public Builder<T> withEachConcurrent(int maxConcurrency, TaskStep<T> step) {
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
        public Builder<T> withEachConcurrent(String name, int maxConcurrency, TaskStep<T> step) {
            return withEachConcurrentInternal(
                requireStepName(name), requirePositiveConcurrency(maxConcurrency), step);
        }

        private Builder<T> withEachConcurrentInternal(String stepName, int limit, TaskStep<T> step) {
            Objects.requireNonNull(step, "step");
            return add(stepName, run -> run.eachConcurrent(stepName, limit, (slot, task) ->
                run.applyDecision(slot, stepName, step.run(task, run.context()))));
        }

        /**
         * Adds an unnamed concurrent void per-task step bounded by the pipeline's
         * {@link #stepConcurrency(int)} (default {@link Pipeline#DEFAULT_STEP_CONCURRENCY}).
         */
        public Builder<T> doEachConcurrent(TaskAction<T> action) {
            return doEachConcurrentInternal(defaultStepName(), 0, action);
        }

        /** Named variant of {@link #doEachConcurrent(TaskAction)}. */
        public Builder<T> doEachConcurrent(String name, TaskAction<T> action) {
            return doEachConcurrentInternal(requireStepName(name), 0, action);
        }

        /** Concurrent void per-task step with an explicit per-batch concurrency limit {@code maxConcurrency}. */
        public Builder<T> doEachConcurrent(int maxConcurrency, TaskAction<T> action) {
            return doEachConcurrentInternal(defaultStepName(), requirePositiveConcurrency(maxConcurrency), action);
        }

        /**
         * Adds a named void per-task step that runs active tasks concurrently on virtual threads,
         * capped at {@code maxConcurrency} tasks in flight per batch.
         *
         * <p>See {@link #withEachConcurrent(String, int, TaskStep)} for thread-safety notes.
         */
        public Builder<T> doEachConcurrent(String name, int maxConcurrency, TaskAction<T> action) {
            return doEachConcurrentInternal(
                requireStepName(name), requirePositiveConcurrency(maxConcurrency), action);
        }

        private Builder<T> doEachConcurrentInternal(String stepName, int limit, TaskAction<T> action) {
            Objects.requireNonNull(action, "action");
            return add(stepName, run -> run.eachConcurrent(stepName, limit, (_, task) ->
                action.run(task, run.context())));
        }

        /** Adds an unnamed batch-wide step (default name {@code step-<n>}). */
        public Builder<T> with(BatchStep<T> step) {
            return with(defaultStepName(), step);
        }

        /**
         * Adds a named batch-wide step receiving all still-active tasks. Any active task omitted
         * from the returned map, or mapped to {@link Decision.Success}, continues; any other
         * decision stops that task. An exception retries every task still active.
         */
        public Builder<T> with(String name, BatchStep<T> step) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(step, "step");
            return add(stepName, run -> run.bulk(stepName, slots -> {
                List<Task<T>> active = new ArrayList<>(slots.size());
                for (int slot : slots) {
                    active.add(run.task(slot));
                }
                Map<Long, Decision> out = step.run(Collections.unmodifiableList(active), run.context());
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
        public Builder<T> prefetch(BatchAction<T> action) {
            return prefetch(defaultStepName(), action);
        }

        /**
         * Adds a named batch-wide prefetch or preparation step that runs once for all still-active
         * tasks. An exception retries every task still active.
         */
        public Builder<T> prefetch(String name, BatchAction<T> action) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(action, "action");
            return add(stepName, run -> run.bulk(stepName, slots -> {
                List<Task<T>> active = new ArrayList<>(slots.size());
                for (int slot : slots) {
                    active.add(run.task(slot));
                }
                action.run(Collections.unmodifiableList(active), run.context());
            }));
        }

        /**
         * Runs two or more parallel branches concurrently on virtual threads over the active batch.
         *
         * <p>Each branch declares its own sequential chain of steps (including batch steps such as
         * {@link Branch#prefetch} and {@link Branch#with}, per-task steps, or nested
         * {@link Branch#parallel}). A failure or non-success decision in one branch does not abort
         * sibling branches. After all branches complete, per-task decisions merge via
         * {@link Decision#merge} and the step that produced the winning decision is recorded for
         * observability; tasks that succeeded in every branch continue to the next step.
         *
         * <p>{@link Context}, {@link BatchSender}, and {@link Task} hooks/pushes are thread-safe;
         * any custom {@link BatchContext} called from parallel branches must also be thread-safe.
         */
        @SafeVarargs
        public final Builder<T> parallel(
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
        public Builder<T> parallel(List<Consumer<Branch<T>>> branches) {
            Objects.requireNonNull(branches, "branches");
            if (branches.size() < 2) {
                throw new IllegalArgumentException("parallel requires at least 2 branches");
            }
            int[] branchCounter = {stepCounter[0]};
            List<Branch<T>> built = new ArrayList<>(branches.size());
            for (Consumer<Branch<T>> consumer : branches) {
                Objects.requireNonNull(consumer, "branch");
                Branch<T> branch = new Branch<>(branchCounter);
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
            List<List<Node<T>>> branchNodes = new ArrayList<>(built.size());
            for (Branch<T> branch : built) {
                stepNames.addAll(branch.steps.stepNames);
                requiredContexts.addAll(branch.steps.requiredContexts);
                if (branch.steps.hasBatchCommit) {
                    hasBatchCommit = true;
                }
                branchNodes.add(List.copyOf(branch.steps.nodes));
            }
            stepCounter[0] = branchCounter[0];
            List<List<Node<T>>> immutableBranches = List.copyOf(branchNodes);
            nodes.add(run -> run.parallel(immutableBranches));
            return this;
        }

        /**
         * Hands a message to the batch's {@code sender} for each active task. The sender sends all
         * messages with one call after every task in the batch is decided, leaving out tasks that
         * did not end in {@link Decision.Success}.
         */
        public <M> Builder<T> sendAtEnd(Class<? extends BatchSender<M>> sender, MessageFactory<T, M> message) {
            Objects.requireNonNull(sender, "sender");
            return sendAtEnd("send:" + sender.getSimpleName(), sender, message);
        }

        /** Named variant of {@link #sendAtEnd(Class, MessageFactory)}. */
        public <M> Builder<T> sendAtEnd(String name, Class<? extends BatchSender<M>> sender, MessageFactory<T, M> message) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(sender, "sender");
            Objects.requireNonNull(message, "message");
            requiredContexts.add(sender);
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
        public Builder<T> deduplicate() {
            return deduplicate("deduplicate");
        }

        /** Named variant of {@link #deduplicate()}. */
        public Builder<T> deduplicate(String name) {
            return deduplicateBy(name, (task, _) -> task.identifier());
        }

        /**
         * Deduplicates active tasks in the batch by a derived key, keeping the latest active task
         * (highest {@link Task#id()}) for each non-null key and marking older duplicates
         * {@link Decision#filtered(String)}.
         */
        public Builder<T> deduplicateBy(KeyExtractor<T> key) {
            return deduplicateBy(defaultStepName(), key);
        }

        /** Named variant of {@link #deduplicateBy(KeyExtractor)}. */
        public Builder<T> deduplicateBy(String name, KeyExtractor<T> key) {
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
        public Builder<T> skipIf(TaskPredicate<T> predicate) {
            String stepName = defaultStepName();
            return skipIf(stepName, stepName, predicate);
        }

        /** Named variant of {@link #skipIf(TaskPredicate)}; uses {@code name} as the filter detail. */
        public Builder<T> skipIf(String name, TaskPredicate<T> predicate) {
            String stepName = requireStepName(name);
            return skipIf(stepName, stepName, predicate);
        }

        /** Named variant of {@link #skipIf(TaskPredicate)} with an explicit filter detail {@code reason}. */
        public Builder<T> skipIf(String name, String reason, TaskPredicate<T> predicate) {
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
        public Builder<T> sameKey(Class<? extends KeyTopicSpec> topic) {
            Objects.requireNonNull(topic, "topic");
            String topicName = SpecResolver.resolveTopic(topic).name();
            return sameKey("push:" + topicName, topic);
        }

        /** Named variant of {@link #sameKey(Class)}. */
        public Builder<T> sameKey(String name, Class<? extends KeyTopicSpec> topic) {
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
        public <C> Builder<T> sameKey(Class<? extends TopicSpec<C>> topic, PayloadFactory<T, C> payload) {
            Objects.requireNonNull(topic, "topic");
            String topicName = SpecResolver.resolveTopic(topic).name();
            return sameKey("push:" + topicName, topic, payload);
        }

        /** Named variant of {@link #sameKey(Class, PayloadFactory)}. */
        public <C> Builder<T> sameKey(String name, Class<? extends TopicSpec<C>> topic, PayloadFactory<T, C> payload) {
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
        public <C> Builder<T> push(DraftFactory<T, C> draft) {
            return push(defaultStepName(), draft);
        }

        /** Named variant of {@link #push(DraftFactory)}. */
        public <C> Builder<T> push(String name, DraftFactory<T, C> draft) {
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
        public Builder<T> onCommit(CommitStep<T> step) {
            return onCommit(defaultStepName(), step);
        }

        /** Named variant of {@link #onCommit(CommitStep)}. */
        public Builder<T> onCommit(String name, CommitStep<T> step) {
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
        public Builder<T> onCommitBatch(BatchCommitStep<T> step) {
            return onCommitBatch(defaultStepName(), step);
        }

        /** Named variant of {@link #onCommitBatch(BatchCommitStep)}. */
        public Builder<T> onCommitBatch(String name, BatchCommitStep<T> step) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(step, "step");
            hasBatchCommit = true;
            return add(stepName, run -> run.bulk(stepName, slots -> {
                Map<Long, Task<T>> eligible = LinkedHashMap.newLinkedHashMap(slots.size());
                for (int slot : slots) {
                    Task<T> task = run.task(slot);
                    eligible.put(task.id(), task);
                }
                BatchCommitCoordinator coordinator = run.task(slots.getFirst()).context(BatchCommitCoordinator.class);
                coordinator.stage(step, Collections.unmodifiableMap(eligible), run.context());
            }));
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
            localContexts.add(Objects.requireNonNull(registration, "registration"));
            return this;
        }

        /**
         * Declares that this pipeline requires a {@link BatchContext} bound to {@code type}.
         * {@link Varde#start()} fails fast if no engine-level or pipeline-local registration provides it.
         */
        public Builder<T> requireContext(Class<?> type) {
            requiredContexts.add(Objects.requireNonNull(type, "type"));
            return this;
        }

        /** Builds the immutable {@link Pipeline}. Requires at least one step. */
        public Pipeline<T> build() {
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
                    BatchCommitCoordinator.class,
                    (_, _) -> new BatchCommitCoordinator()));
            }
            return new Pipeline<>(
                List.copyOf(stepNames),
                List.copyOf(nodes),
                Collections.unmodifiableSet(new LinkedHashSet<>(requiredContexts)),
                List.copyOf(contexts),
                defaultStepConcurrency
            );
        }
    }

    /**
     * Fluent builder for a single branch inside {@link Builder#parallel(Consumer, Consumer, Consumer[])}.
     *
     * <p>A branch declares its own sequential chain of steps and cannot be mutated after the enclosing
     * {@code parallel(...)} call returns.
     */
    public static final class Branch<T> {
        private final Builder<T> steps;
        private boolean closed;

        private Branch(int[] stepCounter) {
            this.steps = new Builder<>(stepCounter);
        }

        private void close() {
            closed = true;
        }

        private void ensureOpen() {
            if (closed) {
                throw new IllegalStateException("Parallel branch is already closed");
            }
        }

        /** Adds an unnamed per-task step; see {@link Builder#withEach(TaskStep)}. */
        public Branch<T> withEach(TaskStep<T> step) {
            ensureOpen();
            steps.withEach(step);
            return this;
        }

        /** Adds a named per-task step; see {@link Builder#withEach(String, TaskStep)}. */
        public Branch<T> withEach(String name, TaskStep<T> step) {
            ensureOpen();
            steps.withEach(name, step);
            return this;
        }

        /** Adds an unnamed void per-task step; see {@link Builder#doEach(TaskAction)}. */
        public Branch<T> doEach(TaskAction<T> action) {
            ensureOpen();
            steps.doEach(action);
            return this;
        }

        /** Adds a named void per-task step; see {@link Builder#doEach(String, TaskAction)}. */
        public Branch<T> doEach(String name, TaskAction<T> action) {
            ensureOpen();
            steps.doEach(name, action);
            return this;
        }

        /** Adds an unnamed concurrent per-task step; see {@link Builder#withEachConcurrent(TaskStep)}. */
        public Branch<T> withEachConcurrent(TaskStep<T> step) {
            ensureOpen();
            steps.withEachConcurrent(step);
            return this;
        }

        /** Adds a named concurrent per-task step; see {@link Builder#withEachConcurrent(String, TaskStep)}. */
        public Branch<T> withEachConcurrent(String name, TaskStep<T> step) {
            ensureOpen();
            steps.withEachConcurrent(name, step);
            return this;
        }

        /** Adds an unnamed concurrent per-task step with an explicit cap; see {@link Builder#withEachConcurrent(int, TaskStep)}. */
        public Branch<T> withEachConcurrent(int maxConcurrency, TaskStep<T> step) {
            ensureOpen();
            steps.withEachConcurrent(maxConcurrency, step);
            return this;
        }

        /** Adds a named concurrent per-task step with an explicit cap; see {@link Builder#withEachConcurrent(String, int, TaskStep)}. */
        public Branch<T> withEachConcurrent(String name, int maxConcurrency, TaskStep<T> step) {
            ensureOpen();
            steps.withEachConcurrent(name, maxConcurrency, step);
            return this;
        }

        /** Adds an unnamed concurrent void per-task step; see {@link Builder#doEachConcurrent(TaskAction)}. */
        public Branch<T> doEachConcurrent(TaskAction<T> action) {
            ensureOpen();
            steps.doEachConcurrent(action);
            return this;
        }

        /** Adds a named concurrent void per-task step; see {@link Builder#doEachConcurrent(String, TaskAction)}. */
        public Branch<T> doEachConcurrent(String name, TaskAction<T> action) {
            ensureOpen();
            steps.doEachConcurrent(name, action);
            return this;
        }

        /** Adds an unnamed concurrent void per-task step with an explicit cap; see {@link Builder#doEachConcurrent(int, TaskAction)}. */
        public Branch<T> doEachConcurrent(int maxConcurrency, TaskAction<T> action) {
            ensureOpen();
            steps.doEachConcurrent(maxConcurrency, action);
            return this;
        }

        /** Adds a named concurrent void per-task step with an explicit cap; see {@link Builder#doEachConcurrent(String, int, TaskAction)}. */
        public Branch<T> doEachConcurrent(String name, int maxConcurrency, TaskAction<T> action) {
            ensureOpen();
            steps.doEachConcurrent(name, maxConcurrency, action);
            return this;
        }

        /** Adds an unnamed batch-wide decision step; see {@link Builder#with(BatchStep)}. */
        public Branch<T> with(BatchStep<T> step) {
            ensureOpen();
            steps.with(step);
            return this;
        }

        /** Adds a named batch-wide decision step; see {@link Builder#with(String, BatchStep)}. */
        public Branch<T> with(String name, BatchStep<T> step) {
            ensureOpen();
            steps.with(name, step);
            return this;
        }

        /** Adds an unnamed batch-wide prefetch step; see {@link Builder#prefetch(BatchAction)}. */
        public Branch<T> prefetch(BatchAction<T> action) {
            ensureOpen();
            steps.prefetch(action);
            return this;
        }

        /** Adds a named batch-wide prefetch step; see {@link Builder#prefetch(String, BatchAction)}. */
        public Branch<T> prefetch(String name, BatchAction<T> action) {
            ensureOpen();
            steps.prefetch(name, action);
            return this;
        }

        /** Runs nested parallel branches concurrently; see {@link Builder#parallel(Consumer, Consumer, Consumer[])}. */
        @SafeVarargs
        public final Branch<T> parallel(
            Consumer<Branch<T>> first,
            Consumer<Branch<T>> second,
            Consumer<Branch<T>>... additional
        ) {
            ensureOpen();
            Objects.requireNonNull(first, "first");
            Objects.requireNonNull(second, "second");
            Objects.requireNonNull(additional, "additional");
            List<Consumer<Branch<T>>> branches = new ArrayList<>(2 + additional.length);
            branches.add(first);
            branches.add(second);
            for (Consumer<Branch<T>> branch : additional) {
                branches.add(branch);
            }
            steps.parallel(branches);
            return this;
        }

        /** Runs nested parallel branches concurrently; see {@link Builder#parallel(List)}. */
        public Branch<T> parallel(List<Consumer<Branch<T>>> branches) {
            ensureOpen();
            steps.parallel(branches);
            return this;
        }

        /** Stages a message on {@code sender} for each active task; see {@link Builder#sendAtEnd(Class, MessageFactory)}. */
        public <M> Branch<T> sendAtEnd(Class<? extends BatchSender<M>> sender, MessageFactory<T, M> message) {
            ensureOpen();
            steps.sendAtEnd(sender, message);
            return this;
        }

        /** Named variant of {@link #sendAtEnd(Class, MessageFactory)}; see {@link Builder#sendAtEnd(String, Class, MessageFactory)}. */
        public <M> Branch<T> sendAtEnd(String name, Class<? extends BatchSender<M>> sender, MessageFactory<T, M> message) {
            ensureOpen();
            steps.sendAtEnd(name, sender, message);
            return this;
        }

        /** Deduplicates active tasks by identifier; see {@link Builder#deduplicate()}. */
        public Branch<T> deduplicate() {
            ensureOpen();
            steps.deduplicate();
            return this;
        }

        /** Named variant of {@link #deduplicate()}; see {@link Builder#deduplicate(String)}. */
        public Branch<T> deduplicate(String name) {
            ensureOpen();
            steps.deduplicate(name);
            return this;
        }

        /** Deduplicates active tasks by a derived key; see {@link Builder#deduplicateBy(KeyExtractor)}. */
        public Branch<T> deduplicateBy(KeyExtractor<T> key) {
            ensureOpen();
            steps.deduplicateBy(key);
            return this;
        }

        /** Named variant of {@link #deduplicateBy(KeyExtractor)}; see {@link Builder#deduplicateBy(String, KeyExtractor)}. */
        public Branch<T> deduplicateBy(String name, KeyExtractor<T> key) {
            ensureOpen();
            steps.deduplicateBy(name, key);
            return this;
        }

        /** Filters out active tasks matching {@code predicate}; see {@link Builder#skipIf(TaskPredicate)}. */
        public Branch<T> skipIf(TaskPredicate<T> predicate) {
            ensureOpen();
            steps.skipIf(predicate);
            return this;
        }

        /** Named variant of {@link #skipIf(TaskPredicate)}; see {@link Builder#skipIf(String, TaskPredicate)}. */
        public Branch<T> skipIf(String name, TaskPredicate<T> predicate) {
            ensureOpen();
            steps.skipIf(name, predicate);
            return this;
        }

        /** Filters out active tasks matching {@code predicate} with {@code reason}; see {@link Builder#skipIf(String, String, TaskPredicate)}. */
        public Branch<T> skipIf(String name, String reason, TaskPredicate<T> predicate) {
            ensureOpen();
            steps.skipIf(name, reason, predicate);
            return this;
        }

        /** Stages a key-only downstream push; see {@link Builder#sameKey(Class)}. */
        public Branch<T> sameKey(Class<? extends KeyTopicSpec> topic) {
            ensureOpen();
            steps.sameKey(topic);
            return this;
        }

        /** Named variant of {@link #sameKey(Class)}; see {@link Builder#sameKey(String, Class)}. */
        public Branch<T> sameKey(String name, Class<? extends KeyTopicSpec> topic) {
            ensureOpen();
            steps.sameKey(name, topic);
            return this;
        }

        /** Stages a downstream push reusing each task's identifier; see {@link Builder#sameKey(Class, PayloadFactory)}. */
        public <C> Branch<T> sameKey(Class<? extends TopicSpec<C>> topic, PayloadFactory<T, C> payload) {
            ensureOpen();
            steps.sameKey(topic, payload);
            return this;
        }

        /** Named variant of {@link #sameKey(Class, PayloadFactory)}; see {@link Builder#sameKey(String, Class, PayloadFactory)}. */
        public <C> Branch<T> sameKey(String name, Class<? extends TopicSpec<C>> topic, PayloadFactory<T, C> payload) {
            ensureOpen();
            steps.sameKey(name, topic, payload);
            return this;
        }

        /** Stages a custom downstream draft; see {@link Builder#push(DraftFactory)}. */
        public <C> Branch<T> push(DraftFactory<T, C> draft) {
            ensureOpen();
            steps.push(draft);
            return this;
        }

        /** Named variant of {@link #push(DraftFactory)}; see {@link Builder#push(String, DraftFactory)}. */
        public <C> Branch<T> push(String name, DraftFactory<T, C> draft) {
            ensureOpen();
            steps.push(name, draft);
            return this;
        }

        /** Registers a per-task commit hook; see {@link Builder#onCommit(CommitStep)}. */
        public Branch<T> onCommit(CommitStep<T> step) {
            ensureOpen();
            steps.onCommit(step);
            return this;
        }

        /** Named variant of {@link #onCommit(CommitStep)}; see {@link Builder#onCommit(String, CommitStep)}. */
        public Branch<T> onCommit(String name, CommitStep<T> step) {
            ensureOpen();
            steps.onCommit(name, step);
            return this;
        }

        /** Registers a batch-level commit step; see {@link Builder#onCommitBatch(BatchCommitStep)}. */
        public Branch<T> onCommitBatch(BatchCommitStep<T> step) {
            ensureOpen();
            steps.onCommitBatch(step);
            return this;
        }

        /** Named variant of {@link #onCommitBatch(BatchCommitStep)}; see {@link Builder#onCommitBatch(String, BatchCommitStep)}. */
        public Branch<T> onCommitBatch(String name, BatchCommitStep<T> step) {
            ensureOpen();
            steps.onCommitBatch(name, step);
            return this;
        }

        /** Declares a required {@link BatchContext} type checked at {@link Varde#start()}; see {@link Builder#requireContext(Class)}. */
        public Branch<T> requireContext(Class<?> type) {
            ensureOpen();
            steps.requireContext(type);
            return this;
        }

        /** Applies a reusable branch fragment. */
        public Branch<T> apply(Consumer<Branch<T>> configurer) {
            ensureOpen();
            Objects.requireNonNull(configurer, "configurer").accept(this);
            return this;
        }
    }

    /**
     * Fluent builder returned by {@link Pipeline#forTopic(Class)} that configures {@link TopicOptions}
     * and pipeline steps in one place, returning a {@link PipelineHandler}.
     */
    public static final class TopicBuilder<T> {
        private final Class<? extends TopicSpec<T>> topic;
        private final Builder<T> steps = new Builder<>();
        private Consumer<TopicOptions.Builder> optionsConfigurer = _ -> {};

        private TopicBuilder(Class<? extends TopicSpec<T>> topic) {
            this.topic = topic;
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

        /** Adds an unnamed per-task step; see {@link Builder#withEach(TaskStep)}. */
        public TopicBuilder<T> withEach(TaskStep<T> step) {
            steps.withEach(step);
            return this;
        }

        /** Adds a named per-task step; see {@link Builder#withEach(String, TaskStep)}. */
        public TopicBuilder<T> withEach(String name, TaskStep<T> step) {
            steps.withEach(name, step);
            return this;
        }

        /** Adds an unnamed void per-task step; see {@link Builder#doEach(TaskAction)}. */
        public TopicBuilder<T> doEach(TaskAction<T> action) {
            steps.doEach(action);
            return this;
        }

        /** Adds a named void per-task step; see {@link Builder#doEach(String, TaskAction)}. */
        public TopicBuilder<T> doEach(String name, TaskAction<T> action) {
            steps.doEach(name, action);
            return this;
        }

        /** Sets the default per-batch concurrency cap for concurrent steps; see {@link Builder#stepConcurrency(int)}. */
        public TopicBuilder<T> stepConcurrency(int maxConcurrency) {
            steps.stepConcurrency(maxConcurrency);
            return this;
        }

        /** Adds an unnamed concurrent per-task step; see {@link Builder#withEachConcurrent(TaskStep)}. */
        public TopicBuilder<T> withEachConcurrent(TaskStep<T> step) {
            steps.withEachConcurrent(step);
            return this;
        }

        /** Adds a named concurrent per-task step; see {@link Builder#withEachConcurrent(String, TaskStep)}. */
        public TopicBuilder<T> withEachConcurrent(String name, TaskStep<T> step) {
            steps.withEachConcurrent(name, step);
            return this;
        }

        /** Adds a concurrent per-task step with a custom cap; see {@link Builder#withEachConcurrent(int, TaskStep)}. */
        public TopicBuilder<T> withEachConcurrent(int maxConcurrency, TaskStep<T> step) {
            steps.withEachConcurrent(maxConcurrency, step);
            return this;
        }

        /** Adds a named concurrent per-task step with a custom cap; see {@link Builder#withEachConcurrent(String, int, TaskStep)}. */
        public TopicBuilder<T> withEachConcurrent(String name, int maxConcurrency, TaskStep<T> step) {
            steps.withEachConcurrent(name, maxConcurrency, step);
            return this;
        }

        /** Adds an unnamed concurrent void per-task step; see {@link Builder#doEachConcurrent(TaskAction)}. */
        public TopicBuilder<T> doEachConcurrent(TaskAction<T> action) {
            steps.doEachConcurrent(action);
            return this;
        }

        /** Adds a named concurrent void per-task step; see {@link Builder#doEachConcurrent(String, TaskAction)}. */
        public TopicBuilder<T> doEachConcurrent(String name, TaskAction<T> action) {
            steps.doEachConcurrent(name, action);
            return this;
        }

        /** Adds a concurrent void per-task step with a custom cap; see {@link Builder#doEachConcurrent(int, TaskAction)}. */
        public TopicBuilder<T> doEachConcurrent(int maxConcurrency, TaskAction<T> action) {
            steps.doEachConcurrent(maxConcurrency, action);
            return this;
        }

        /** Adds a named concurrent void per-task step with a custom cap; see {@link Builder#doEachConcurrent(String, int, TaskAction)}. */
        public TopicBuilder<T> doEachConcurrent(String name, int maxConcurrency, TaskAction<T> action) {
            steps.doEachConcurrent(name, maxConcurrency, action);
            return this;
        }

        /** Adds an unnamed batch-wide step; see {@link Builder#with(BatchStep)}. */
        public TopicBuilder<T> with(BatchStep<T> step) {
            steps.with(step);
            return this;
        }

        /** Adds a named batch-wide step; see {@link Builder#with(String, BatchStep)}. */
        public TopicBuilder<T> with(String name, BatchStep<T> step) {
            steps.with(name, step);
            return this;
        }

        /** Adds an unnamed batch-wide prefetch step; see {@link Builder#prefetch(BatchAction)}. */
        public TopicBuilder<T> prefetch(BatchAction<T> action) {
            steps.prefetch(action);
            return this;
        }

        /** Adds a named batch-wide prefetch step; see {@link Builder#prefetch(String, BatchAction)}. */
        public TopicBuilder<T> prefetch(String name, BatchAction<T> action) {
            steps.prefetch(name, action);
            return this;
        }

        /** Runs two or more parallel branches concurrently; see {@link Builder#parallel(Consumer, Consumer, Consumer[])}. */
        @SafeVarargs
        public final TopicBuilder<T> parallel(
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
            steps.parallel(branches);
            return this;
        }

        /** Runs two or more parallel branches concurrently; see {@link Builder#parallel(List)}. */
        public TopicBuilder<T> parallel(List<Consumer<Branch<T>>> branches) {
            steps.parallel(branches);
            return this;
        }

        /** Stages a message on {@code sender} for each active task; see {@link Builder#sendAtEnd(Class, MessageFactory)}. */
        public <M> TopicBuilder<T> sendAtEnd(Class<? extends BatchSender<M>> sender, MessageFactory<T, M> message) {
            steps.sendAtEnd(sender, message);
            return this;
        }

        /** Named variant of {@link #sendAtEnd(Class, MessageFactory)}; see {@link Builder#sendAtEnd(String, Class, MessageFactory)}. */
        public <M> TopicBuilder<T> sendAtEnd(String name, Class<? extends BatchSender<M>> sender, MessageFactory<T, M> message) {
            steps.sendAtEnd(name, sender, message);
            return this;
        }

        /** Deduplicates active tasks by identifier; see {@link Builder#deduplicate()}. */
        public TopicBuilder<T> deduplicate() {
            steps.deduplicate();
            return this;
        }

        /** Named variant of {@link #deduplicate()}; see {@link Builder#deduplicate(String)}. */
        public TopicBuilder<T> deduplicate(String name) {
            steps.deduplicate(name);
            return this;
        }

        /** Deduplicates active tasks by a derived key; see {@link Builder#deduplicateBy(KeyExtractor)}. */
        public TopicBuilder<T> deduplicateBy(KeyExtractor<T> key) {
            steps.deduplicateBy(key);
            return this;
        }

        /** Named variant of {@link #deduplicateBy(KeyExtractor)}; see {@link Builder#deduplicateBy(String, KeyExtractor)}. */
        public TopicBuilder<T> deduplicateBy(String name, KeyExtractor<T> key) {
            steps.deduplicateBy(name, key);
            return this;
        }

        /** Filters out active tasks matching {@code predicate}; see {@link Builder#skipIf(TaskPredicate)}. */
        public TopicBuilder<T> skipIf(TaskPredicate<T> predicate) {
            steps.skipIf(predicate);
            return this;
        }

        /** Named variant of {@link #skipIf(TaskPredicate)}; see {@link Builder#skipIf(String, TaskPredicate)}. */
        public TopicBuilder<T> skipIf(String name, TaskPredicate<T> predicate) {
            steps.skipIf(name, predicate);
            return this;
        }

        /** Named variant of {@link #skipIf(TaskPredicate)} with a custom reason; see {@link Builder#skipIf(String, String, TaskPredicate)}. */
        public TopicBuilder<T> skipIf(String name, String reason, TaskPredicate<T> predicate) {
            steps.skipIf(name, reason, predicate);
            return this;
        }

        /** Stages a downstream key-only task with the same identifier; see {@link Builder#sameKey(Class)}. */
        public TopicBuilder<T> sameKey(Class<? extends KeyTopicSpec> topic) {
            steps.sameKey(topic);
            return this;
        }

        /** Named variant of {@link #sameKey(Class)}; see {@link Builder#sameKey(String, Class)}. */
        public TopicBuilder<T> sameKey(String name, Class<? extends KeyTopicSpec> topic) {
            steps.sameKey(name, topic);
            return this;
        }

        /** Stages a downstream task with the same identifier and a derived payload; see {@link Builder#sameKey(Class, PayloadFactory)}. */
        public <C> TopicBuilder<T> sameKey(Class<? extends TopicSpec<C>> topic, PayloadFactory<T, C> payload) {
            steps.sameKey(topic, payload);
            return this;
        }

        /** Named variant of {@link #sameKey(Class, PayloadFactory)}; see {@link Builder#sameKey(String, Class, PayloadFactory)}. */
        public <C> TopicBuilder<T> sameKey(String name, Class<? extends TopicSpec<C>> topic, PayloadFactory<T, C> payload) {
            steps.sameKey(name, topic, payload);
            return this;
        }

        /** Stages a downstream {@link TaskDraft} for each active task; see {@link Builder#push(DraftFactory)}. */
        public <C> TopicBuilder<T> push(DraftFactory<T, C> draft) {
            steps.push(draft);
            return this;
        }

        /** Named variant of {@link #push(DraftFactory)}; see {@link Builder#push(String, DraftFactory)}. */
        public <C> TopicBuilder<T> push(String name, DraftFactory<T, C> draft) {
            steps.push(name, draft);
            return this;
        }

        /** Registers a per-task JDBC commit hook; see {@link Builder#onCommit(CommitStep)}. */
        public TopicBuilder<T> onCommit(CommitStep<T> step) {
            steps.onCommit(step);
            return this;
        }

        /** Named variant of {@link #onCommit(CommitStep)}; see {@link Builder#onCommit(String, CommitStep)}. */
        public TopicBuilder<T> onCommit(String name, CommitStep<T> step) {
            steps.onCommit(name, step);
            return this;
        }

        /** Registers batch-level JDBC commit work; see {@link Builder#onCommitBatch(BatchCommitStep)}. */
        public TopicBuilder<T> onCommitBatch(BatchCommitStep<T> step) {
            steps.onCommitBatch(step);
            return this;
        }

        /** Named variant of {@link #onCommitBatch(BatchCommitStep)}; see {@link Builder#onCommitBatch(String, BatchCommitStep)}. */
        public TopicBuilder<T> onCommitBatch(String name, BatchCommitStep<T> step) {
            steps.onCommitBatch(name, step);
            return this;
        }

        /** Applies a reusable pipeline fragment; see {@link Builder#apply(Consumer)}. */
        public TopicBuilder<T> apply(Consumer<Builder<T>> configurer) {
            steps.apply(configurer);
            return this;
        }

        /** Registers a pipeline-local {@link BatchContext}; see {@link Builder#context(Class, BatchContextRegistration.Factory)}. */
        public <C extends BatchContext> TopicBuilder<T> context(
            Class<? super C> type,
            BatchContextRegistration.Factory<C> factory
        ) {
            steps.context(type, factory);
            return this;
        }

        /** Registers a pipeline-local {@link BatchContextRegistration}; see {@link Builder#context(BatchContextRegistration)}. */
        public TopicBuilder<T> context(BatchContextRegistration<?> registration) {
            steps.context(registration);
            return this;
        }

        /** Declares a required {@link BatchContext} type checked at {@link Varde#start()}; see {@link Builder#requireContext(Class)}. */
        public TopicBuilder<T> requireContext(Class<?> type) {
            steps.requireContext(type);
            return this;
        }

        /** Builds a {@link PipelineHandler} bound to the configured {@link TopicSpec}. */
        public PipelineHandler<T> build() {
            Pipeline<T> built = steps.build();
            Consumer<TopicOptions.Builder> configurer = optionsConfigurer;
            return new BoundPipelineHandler<>(topic, configurer, built);
        }
    }

    private static final class BoundPipelineHandler<T> implements PipelineHandler<T> {
        private final Class<? extends TopicSpec<T>> topic;
        private final Consumer<TopicOptions.Builder> optionsConfigurer;
        private final Pipeline<T> pipeline;

        private BoundPipelineHandler(
            Class<? extends TopicSpec<T>> topic,
            Consumer<TopicOptions.Builder> optionsConfigurer,
            Pipeline<T> pipeline
        ) {
            this.topic = topic;
            this.optionsConfigurer = optionsConfigurer;
            this.pipeline = pipeline;
        }

        @Override
        public Pipeline<T> pipeline(Builder<T> steps) {
            return pipeline;
        }

        @Override
        public void configure(TopicOptions.Builder options) {
            optionsConfigurer.accept(options);
        }

        @Override
        public Class<? extends TopicSpec<T>> topicSpec() {
            return topic;
        }
    }

    private static final class ContextTask<T> extends ForwardingTask<T> {
        private final Task<T> delegate;
        private final Map<Class<?>, Object> localContexts;

        private ContextTask(Task<T> delegate, Map<Class<?>, Object> localContexts) {
            this.delegate = delegate;
            this.localContexts = localContexts;
        }

        @Override
        protected Task<T> delegate() {
            return delegate;
        }

        @Override
        public <C> Optional<C> findContext(Class<C> type) {
            Objects.requireNonNull(type, "type");
            Optional<C> existing = delegate.findContext(type);
            if (existing.isPresent()) {
                return existing;
            }
            Object ctx = localContexts.get(type);
            return ctx != null ? Optional.of(type.cast(ctx)) : Optional.empty();
        }
    }

    private static final class BatchCommitCoordinator implements BatchContext {
        private final List<StagedBatchCommit<?>> staged = new CopyOnWriteArrayList<>();

        <T> void stage(BatchCommitStep<T> step, Map<Long, Task<T>> eligible, Context context) {
            staged.add(new StagedBatchCommit<>(step, eligible, context));
        }

        @Override
        public @Nullable CommitHook onCommit(List<? extends Task<?>> succeeded) {
            if (staged.isEmpty() || succeeded.isEmpty()) {
                return null;
            }
            List<CommitHook> hooks = null;
            for (StagedBatchCommit<?> entry : staged) {
                CommitHook hook = entry.hookFor(succeeded);
                if (hook != null) {
                    if (hooks == null) {
                        hooks = new ArrayList<>(staged.size());
                    }
                    hooks.add(hook);
                }
            }
            if (hooks == null) {
                return null;
            }
            List<CommitHook> toRun = hooks;
            return conn -> {
                for (CommitHook hook : toRun) {
                    hook.onCommit(conn);
                }
            };
        }

        private record StagedBatchCommit<T>(BatchCommitStep<T> step, Map<Long, Task<T>> eligible, Context context) {
            @Nullable CommitHook hookFor(List<? extends Task<?>> succeeded) {
                List<Task<T>> matching = null;
                for (Task<?> task : succeeded) {
                    Task<T> typed = eligible.get(task.id());
                    if (typed != null) {
                        if (matching == null) {
                            matching = new ArrayList<>(succeeded.size());
                        }
                        matching.add(typed);
                    }
                }
                if (matching == null) {
                    return null;
                }
                List<Task<T>> view = Collections.unmodifiableList(matching);
                return conn -> step.run(conn, view, context);
            }
        }
    }

    /** One batch on its way through the steps: each task's decision once it stops, and latest success detail. */
    private static final class Run<T> {
        private final List<Task<T>> tasks;
        private final Context context;
        private final int defaultStepConcurrency;
        private final boolean forked;
        private final @Nullable Decision[] decisions;
        private final @Nullable String[] decisionSteps;
        private final Decision.@Nullable Success[] lastSuccess;

        private Run(List<Task<T>> batch, int defaultStepConcurrency) {
            this.tasks = List.copyOf(batch);
            this.context = new Context(this.tasks);
            this.defaultStepConcurrency = defaultStepConcurrency;
            this.forked = false;
            this.decisions = new Decision[tasks.size()];
            this.decisionSteps = new String[tasks.size()];
            this.lastSuccess = new Decision.Success[tasks.size()];
        }

        private Run(Run<T> parent) {
            this.tasks = parent.tasks;
            this.context = parent.context;
            this.defaultStepConcurrency = parent.defaultStepConcurrency;
            this.forked = true;
            this.decisions = Arrays.copyOf(parent.decisions, parent.decisions.length);
            this.decisionSteps = new String[tasks.size()];
            this.lastSuccess = new Decision.Success[tasks.size()];
        }

        Task<T> task(int slot) {
            return tasks.get(slot);
        }

        Context context() {
            return context;
        }

        void applyDecision(int slot, String stepName, @Nullable Decision decision) {
            if (decision == null) {
                throw new VardeException("Pipeline step '" + stepName + "' returned null for task " + tasks.get(slot).id());
            }
            if (decision instanceof Decision.Success s) {
                if (s.detail() != null) {
                    lastSuccess[slot] = s;
                }
            } else {
                recordDecision(slot, stepName, decision);
            }
        }

        private void recordDecision(int slot, @Nullable String stepName, Decision decision) {
            decisions[slot] = decision;
            if (stepName != null) {
                decisionSteps[slot] = stepName;
                if (!forked) {
                    tasks.get(slot).recordOutcomeStep(stepName);
                }
            }
        }

        /** Runs {@code branches} concurrently on virtual threads and merges their decisions via {@link Decision#merge}. */
        void parallel(List<List<Node<T>>> branches) {
            boolean[] activeMask = new boolean[decisions.length];
            boolean anyActive = false;
            for (int slot = 0; slot < decisions.length; slot++) {
                if (active(slot)) {
                    activeMask[slot] = true;
                    anyActive = true;
                }
            }
            if (!anyActive) {
                return;
            }
            List<Run<T>> branchRuns = new ArrayList<>(branches.size());
            for (int i = 0; i < branches.size(); i++) {
                branchRuns.add(new Run<>(this));
            }
            InterruptedException interrupted = null;
            Throwable unexpected = null;
            try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<?>> futures = new ArrayList<>(branches.size());
                for (int i = 0; i < branches.size(); i++) {
                    Run<T> branchRun = branchRuns.get(i);
                    List<Node<T>> branchNodes = branches.get(i);
                    futures.add(exec.submit(() -> {
                        for (Node<T> node : branchNodes) {
                            node.run(branchRun);
                        }
                    }));
                }
                for (Future<?> future : futures) {
                    try {
                        future.get();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        exec.shutdownNow();
                        interrupted = e;
                        break;
                    } catch (ExecutionException e) {
                        Throwable cause = e.getCause();
                        if (cause instanceof Error error) {
                            exec.shutdownNow();
                            throw error;
                        }
                        if (unexpected == null) {
                            unexpected = cause != null ? cause : e;
                        }
                    }
                }
            }
            for (int slot = 0; slot < decisions.length; slot++) {
                if (!activeMask[slot]) {
                    continue;
                }
                Decision merged = null;
                @Nullable String mergedStep = null;
                Decision.@Nullable Success detail = null;
                for (Run<T> branchRun : branchRuns) {
                    Decision d = branchRun.decisions[slot];
                    if (d == null) {
                        Decision.Success s = branchRun.lastSuccess[slot];
                        if (detail == null && s != null) {
                            detail = s;
                        }
                        continue;
                    }
                    String s = branchRun.decisionSteps[slot];
                    if (merged == null) {
                        merged = d;
                        mergedStep = s;
                    } else {
                        Decision next = Decision.merge(merged, d);
                        if (!next.equals(merged)) {
                            merged = next;
                            mergedStep = s;
                        }
                    }
                }
                if (merged != null) {
                    recordDecision(slot, mergedStep, merged);
                } else if (interrupted != null) {
                    recordDecision(slot, null, Decision.retry(interrupted));
                } else if (unexpected != null) {
                    recordDecision(slot, null, Decision.retry(normalizeFailure(unexpected)));
                } else if (detail != null) {
                    lastSuccess[slot] = detail;
                }
            }
        }

        /** Runs {@code step} for each active task inside that task's scopes; a failure decides only that task. */
        void each(String stepName, SlotStep<T> step) {
            for (int slot = 0; slot < decisions.length; slot++) {
                if (!active(slot)) {
                    continue;
                }
                runSlot(slot, stepName, step);
            }
        }

        /**
         * Runs {@code step} concurrently on virtual threads for all active tasks, bounded to at most
         * {@code explicitLimit > 0 ? explicitLimit : defaultStepConcurrency} tasks in flight.
         */
        void eachConcurrent(String stepName, int explicitLimit, SlotStep<T> step) {
            List<Integer> slots = new ArrayList<>(decisions.length);
            for (int slot = 0; slot < decisions.length; slot++) {
                if (active(slot)) {
                    slots.add(slot);
                }
            }
            if (slots.isEmpty()) {
                return;
            }
            int limit = explicitLimit > 0 ? explicitLimit : defaultStepConcurrency;
            if (slots.size() == 1 || limit == 1) {
                for (int slot : slots) {
                    if (active(slot)) {
                        runSlot(slot, stepName, step);
                    }
                }
                return;
            }
            Semaphore permits = new Semaphore(Math.min(limit, slots.size()));
            List<Future<?>> futures = new ArrayList<>(slots.size());
            try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int slot : slots) {
                    futures.add(exec.submit(() -> {
                        try {
                            permits.acquire();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            fail(slot, stepName, e);
                            return;
                        }
                        try {
                            runSlot(slot, stepName, step);
                        } finally {
                            permits.release();
                        }
                    }));
                }
                for (int i = 0; i < futures.size(); i++) {
                    try {
                        futures.get(i).get();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        exec.shutdownNow();
                        for (int slot : slots) {
                            if (decisions[slot] == null) {
                                fail(slot, stepName, e);
                            }
                        }
                        return;
                    } catch (ExecutionException e) {
                        Throwable cause = e.getCause();
                        if (cause instanceof Error error) {
                            exec.shutdownNow();
                            throw error;
                        }
                        fail(slots.get(i), stepName, cause != null ? cause : e);
                    }
                }
            }
        }

        private void runSlot(int slot, String stepName, SlotStep<T> step) {
            Task<T> task = tasks.get(slot);
            try {
                inScope(task, stepName, () -> {
                    step.run(slot, task);
                    return true;
                });
            } catch (Throwable t) {
                fail(slot, stepName, t);
            }
        }

        /** Runs {@code step} once for all active tasks, if there are any; a failure decides all of them. */
        void bulk(String stepName, BulkStep step) {
            List<Integer> slots = new ArrayList<>(decisions.length);
            for (int slot = 0; slot < decisions.length; slot++) {
                if (active(slot)) {
                    slots.add(slot);
                }
            }
            if (slots.isEmpty()) {
                return;
            }
            try (VardeObserver.Scope stepScope = tasks.get(slots.getFirst()).openStepScope(stepName)) {
                try {
                    step.run(Collections.unmodifiableList(slots));
                } catch (Throwable t) {
                    stepScope.onError(t);
                    for (int slot : slots) {
                        if (decisions[slot] == null) {
                            fail(slot, stepName, t);
                        }
                    }
                }
            }
        }

        private boolean active(int slot) {
            if (decisions[slot] != null) {
                return false;
            }
            if (Thread.currentThread().isInterrupted()) {
                decisions[slot] = Decision.retry(new InterruptedException("Pipeline interrupted"));
                return false;
            }
            if (tasks.get(slot).isCancelRequested()) {
                decisions[slot] = Decision.cancelled();
                return false;
            }
            return true;
        }

        private void fail(int slot, String stepName, Throwable t) {
            recordDecision(slot, stepName, Decision.retry(normalizeFailure(t)));
        }

        private Map<Long, Decision> result() {
            Map<Long, Decision> result = LinkedHashMap.newLinkedHashMap(decisions.length);
            for (int slot = 0; slot < decisions.length; slot++) {
                Decision d = decisions[slot];
                if (d == null) {
                    d = lastSuccess[slot] != null ? lastSuccess[slot] : Decision.success();
                }
                result.put(tasks.get(slot).id(), d);
            }
            return result;
        }
    }
}
