package io.github.khopland.varde.workflow;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

import io.github.khopland.varde.KeyTopicSpec;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;

import org.jspecify.annotations.Nullable;

/**
 * The compiled durable pipeline of a {@link WorkflowHandler}, built with {@link #builder()} or
 * {@link #forSpec(Class)}.
 *
 * <p>Mirrors {@link io.github.khopland.varde.Pipeline} in structure and batch processing, with every
 * durable step checkpointed in Postgres ({@code varde.workflow_event}) under its unique step path.
 * Claimed runs in a batch coalesce as they advance through the pipeline, sharing bulk lookups,
 * bulk external calls, and bulk fenced checkpoint commits.
 *
 * @param <I> workflow input type
 * @param <O> workflow output type ({@link Void} for workflows without a result)
 */
public final class Workflow<I, O> {

    /**
     * The deterministic idempotency key of the workflow step running on this thread, or empty outside a step.
     */
    public static Optional<String> currentIdempotencyKey() {
        return WorkflowScope.currentIdempotencyKey();
    }

    /**
     * Type-safe key distinguishing multiple values of the same Java type or generic types in {@link Context}.
     *
     * @param <C> value type
     */
    public static final class Key<C> {
        private final String name;
        private final Class<C> rawClass;
        private final TypeRef<C> typeRef;

        private Key(String name, Class<C> rawClass, TypeRef<C> typeRef) {
            this.name = requireNonBlank(name, "name");
            this.rawClass = Objects.requireNonNull(rawClass, "rawClass");
            this.typeRef = Objects.requireNonNull(typeRef, "typeRef");
        }

        public static <C> Key<C> of(String name, Class<C> type) {
            Objects.requireNonNull(type, "type");
            return new Key<>(name, type, TypeRef.of(type));
        }

        @SuppressWarnings("unchecked")
        public static <C> Key<C> of(String name, TypeRef<C> type) {
            Objects.requireNonNull(type, "type");
            Class<C> raw = (Class<C>) CheckpointValues.rawClass(type.type());
            return new Key<>(name, raw, type);
        }

        public String name() {
            return name;
        }

        public Class<C> rawClass() {
            return rawClass;
        }

        public TypeRef<C> typeRef() {
            return typeRef;
        }

        @Override
        public boolean equals(@Nullable Object o) {
            return this == o || (o instanceof Key<?> other && name.equals(other.name) && rawClass.equals(other.rawClass));
        }

        @Override
        public int hashCode() {
            return 31 * rawClass.hashCode() + name.hashCode();
        }

        @Override
        public String toString() {
            return rawClass.getSimpleName() + "[" + name + "]";
        }
    }

    /**
     * Per-run handle passed to workflow steps (mirrors {@link io.github.khopland.varde.Task} in {@code Pipeline}).
     *
     * @param <I> workflow input type
     */
    public interface Run<I> {
        UUID id();

        String workflowName();

        String businessKey();

        int generation();

        int workflowVersion();

        @Nullable I input();

        /** Deterministic key {@code "<workflow>/<runId>[/g<gen>]/<stepPath>"} for external idempotency. */
        String idempotencyKey();

        /** Engine clock time for this step execution. */
        Instant now();

        /** Deterministic UUID for this step execution. */
        UUID uuid();

        boolean isCancelRequested();

        Optional<String> cancelReason();
    }

    /**
     * Per-batch and per-run context passed to every workflow step (mirrors {@code Pipeline.Context}).
     *
     * <p>Batch-wide values (populated by {@code prefetch}) live in memory for the current activation.
     * Per-run values (produced by durable steps or registered via {@link #register(Run, Class, Object)})
     * are persisted in Postgres with the step's checkpoint and restored automatically on later activations.
     */
    public static final class Context {

        record Slot(Class<?> type, @Nullable String qualifier) {
            String describe() {
                return qualifier == null
                    ? type.getName()
                    : type.getName() + " (qualifier '" + qualifier + "')";
            }

            String requireCall(@Nullable String runArg) {
                String args = qualifier == null
                    ? type.getSimpleName() + ".class"
                    : type.getSimpleName() + ".class, \"" + qualifier + "\"";
                return runArg == null ? "require(" + args + ")" : "require(" + runArg + ", " + args + ")";
            }
        }

        @FunctionalInterface
        interface StatePublisher {
            void publish(UUID runId, Class<?> stateType, @Nullable Object value);
        }

        private final String workflowName;
        private final Set<UUID> runIds;
        private final StatePublisher statePublisher;
        private final ConcurrentHashMap<Slot, Object> batchValues;
        private final ConcurrentHashMap<UUID, ConcurrentHashMap<Slot, Object>> runValues;
        private final ConcurrentHashMap<UUID, List<ExtraSlot>> pendingExtraSlots;
        private final @Nullable Map<Slot, Object> scopedOverrides;

        record ExtraSlot(Slot slot, TypeRef<?> typeRef, Object value) {}

        Context(String workflowName, Set<UUID> runIds, StatePublisher statePublisher) {
            this.workflowName = Objects.requireNonNull(workflowName, "workflowName");
            this.runIds = Set.copyOf(runIds);
            this.statePublisher = Objects.requireNonNull(statePublisher, "statePublisher");
            this.batchValues = new ConcurrentHashMap<>();
            this.runValues = new ConcurrentHashMap<>();
            this.pendingExtraSlots = new ConcurrentHashMap<>();
            this.scopedOverrides = null;
        }

        private Context(Context parent, Map<Slot, Object> scopedOverrides) {
            this.workflowName = parent.workflowName;
            this.runIds = parent.runIds;
            this.statePublisher = parent.statePublisher;
            this.batchValues = parent.batchValues;
            this.runValues = parent.runValues;
            this.pendingExtraSlots = parent.pendingExtraSlots;
            this.scopedOverrides = Map.copyOf(scopedOverrides);
        }

        Context withScopedOverride(Slot slot, Object value) {
            Map<Slot, Object> merged = scopedOverrides != null ? new LinkedHashMap<>(scopedOverrides) : new LinkedHashMap<>();
            merged.put(slot, value);
            return new Context(this, merged);
        }

        // ---- Batch-wide ephemeral slots (prefetch) ----

        public <C> void register(Class<C> type, C value) {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(value, "value");
            registerBatchSlot(new Slot(type, null), value);
        }

        public <C> void register(Class<C> type, String qualifier, C value) {
            Objects.requireNonNull(type, "type");
            String q = requireNonBlank(qualifier, "qualifier");
            Objects.requireNonNull(value, "value");
            registerBatchSlot(new Slot(type, q), value);
        }

        public <C> void register(Key<C> key, C value) {
            Objects.requireNonNull(key, "key");
            register(key.rawClass(), key.name(), value);
        }

        private void registerBatchSlot(Slot slot, Object value) {
            batchValues.put(slot, value);
        }

        public <C> Optional<C> probe(Class<C> type) {
            Objects.requireNonNull(type, "type");
            Object val = batchValues.get(new Slot(type, null));
            return val != null ? Optional.of(type.cast(val)) : Optional.empty();
        }

        public <C> Optional<C> probe(Class<C> type, String qualifier) {
            Objects.requireNonNull(type, "type");
            Object val = batchValues.get(new Slot(type, requireNonBlank(qualifier, "qualifier")));
            return val != null ? Optional.of(type.cast(val)) : Optional.empty();
        }

        @SuppressWarnings("unchecked")
        public <C> Optional<C> probe(Key<C> key) {
            Objects.requireNonNull(key, "key");
            Object val = batchValues.get(new Slot(key.rawClass(), key.name()));
            return val != null ? Optional.of((C) val) : Optional.empty();
        }

        public <C> C require(Class<C> type) {
            return probe(type).orElseThrow(() -> missingBatch(new Slot(type, null)));
        }

        public <C> C require(Class<C> type, String qualifier) {
            String q = requireNonBlank(qualifier, "qualifier");
            return probe(type, q).orElseThrow(() -> missingBatch(new Slot(type, q)));
        }

        public <C> C require(Key<C> key) {
            Objects.requireNonNull(key, "key");
            return probe(key).orElseThrow(() -> missingBatch(new Slot(key.rawClass(), key.name())));
        }

        private IllegalStateException missingBatch(Slot slot) {
            for (ConcurrentHashMap<Slot, Object> perRun : runValues.values()) {
                if (perRun.containsKey(slot)) {
                    return new IllegalStateException(
                        "No batch context registered for " + slot.describe() + " on workflow '" + workflowName
                            + "', but it is registered per-run; use " + slot.requireCall("run"));
                }
            }
            return new IllegalStateException(
                "No context registered for " + slot.describe() + " on workflow '" + workflowName + "'");
        }

        // ---- Per-run durable slots ----

        public <C> void register(Run<?> run, Class<C> type, C value) {
            Objects.requireNonNull(run, "run");
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(value, "value");
            registerRunSlot(run.id(), new Slot(type, null), TypeRef.of(type), value, true);
        }

        public <C> void register(Run<?> run, Class<C> type, String qualifier, C value) {
            Objects.requireNonNull(run, "run");
            Objects.requireNonNull(type, "type");
            String q = requireNonBlank(qualifier, "qualifier");
            Objects.requireNonNull(value, "value");
            registerRunSlot(run.id(), new Slot(type, q), TypeRef.of(type), value, true);
        }

        public <C> void register(Run<?> run, Key<C> key, C value) {
            Objects.requireNonNull(run, "run");
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(value, "value");
            registerRunSlot(run.id(), new Slot(key.rawClass(), key.name()), key.typeRef(), value, true);
        }

        void putRestored(UUID runId, Slot slot, Object value) {
            runValues.computeIfAbsent(runId, _ -> new ConcurrentHashMap<>()).put(slot, value);
        }

        void registerRunSlot(UUID runId, Slot slot, TypeRef<?> typeRef, Object value, boolean trackExtra) {
            if (!runIds.contains(runId)) {
                throw new IllegalArgumentException("Run " + runId + " does not belong to this batch");
            }
            runValues.computeIfAbsent(runId, _ -> new ConcurrentHashMap<>()).put(slot, value);
            if (trackExtra) {
                pendingExtraSlots.computeIfAbsent(runId, _ -> java.util.Collections.synchronizedList(new ArrayList<>()))
                    .add(new ExtraSlot(slot, typeRef, value));
            }
        }

        List<ExtraSlot> drainExtraSlots(UUID runId) {
            List<ExtraSlot> extras = pendingExtraSlots.remove(runId);
            return extras == null ? List.of() : List.copyOf(extras);
        }

        void clearExtraSlots(UUID runId) {
            pendingExtraSlots.remove(runId);
        }

        public <C> Optional<C> probe(Run<?> run, Class<C> type) {
            Objects.requireNonNull(run, "run");
            Objects.requireNonNull(type, "type");
            return probeRunSlot(run.id(), type, new Slot(type, null));
        }

        public <C> Optional<C> probe(Run<?> run, Class<C> type, String qualifier) {
            Objects.requireNonNull(run, "run");
            Objects.requireNonNull(type, "type");
            return probeRunSlot(run.id(), type, new Slot(type, requireNonBlank(qualifier, "qualifier")));
        }

        @SuppressWarnings("unchecked")
        public <C> Optional<C> probe(Run<?> run, Key<C> key) {
            Objects.requireNonNull(run, "run");
            Objects.requireNonNull(key, "key");
            Slot slot = new Slot(key.rawClass(), key.name());
            if (scopedOverrides != null && scopedOverrides.containsKey(slot)) {
                return Optional.of((C) scopedOverrides.get(slot));
            }
            ConcurrentHashMap<Slot, Object> perRun = runValues.get(run.id());
            if (perRun == null) {
                return Optional.empty();
            }
            Object val = perRun.get(slot);
            return val != null ? Optional.of((C) val) : Optional.empty();
        }

        private <C> Optional<C> probeRunSlot(UUID runId, Class<C> type, Slot slot) {
            if (scopedOverrides != null && scopedOverrides.containsKey(slot)) {
                return Optional.of(type.cast(scopedOverrides.get(slot)));
            }
            ConcurrentHashMap<Slot, Object> perRun = runValues.get(runId);
            if (perRun == null) {
                return Optional.empty();
            }
            Object val = perRun.get(slot);
            return val != null ? Optional.of(type.cast(val)) : Optional.empty();
        }

        public <C> C require(Run<?> run, Class<C> type) {
            return probe(run, type).orElseThrow(() -> missingRun(run.id(), new Slot(type, null)));
        }

        public <C> C require(Run<?> run, Class<C> type, String qualifier) {
            String q = requireNonBlank(qualifier, "qualifier");
            return probe(run, type, q).orElseThrow(() -> missingRun(run.id(), new Slot(type, q)));
        }

        public <C> C require(Run<?> run, Key<C> key) {
            Objects.requireNonNull(key, "key");
            return probe(run, key).orElseThrow(() -> missingRun(run.id(), new Slot(key.rawClass(), key.name())));
        }

        private IllegalStateException missingRun(UUID runId, Slot slot) {
            if (batchValues.containsKey(slot)) {
                return new IllegalStateException(
                    "No per-run context registered for " + slot.describe() + " on run " + runId
                        + ", but it is registered batch-wide; use " + slot.requireCall(null));
            }
            return new IllegalStateException(
                "No context registered for " + slot.describe() + " on run " + runId);
        }

        // ---- Live queryable state ----

        @SuppressWarnings("unchecked")
        public void publish(Run<?> run, Object value) {
            Objects.requireNonNull(run, "run");
            Objects.requireNonNull(value, "value");
            publish(run, (Class<Object>) value.getClass(), value);
        }

        public <V> void publish(Run<?> run, Class<V> stateType, @Nullable V value) {
            Objects.requireNonNull(run, "run");
            Objects.requireNonNull(stateType, "stateType");
            statePublisher.publish(run.id(), stateType, value);
        }

        public void clearState(Run<?> run, Class<?> stateType) {
            publish(run, stateType, null);
        }
    }

    // -------------------------------------------------------------------------
    // Functional step interfaces
    // -------------------------------------------------------------------------

    @FunctionalInterface
    public interface RunStep<I, V> {
        @Nullable V run(Run<I> run, Context ctx) throws Exception;
    }

    @FunctionalInterface
    public interface RunAction<I> {
        void run(Run<I> run, Context ctx) throws Exception;
    }

    @FunctionalInterface
    public interface RunDecision<I> {
        WorkflowDecision run(Run<I> run, Context ctx) throws Exception;
    }

    @FunctionalInterface
    public interface RunPredicate<I> {
        boolean test(Run<I> run, Context ctx) throws Exception;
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

    @FunctionalInterface
    public interface BatchStep<I, V> {
        Map<UUID, V> run(List<Run<I>> runs, Context ctx) throws Exception;
    }

    @FunctionalInterface
    public interface BatchAction<I> {
        void run(List<Run<I>> runs, Context ctx) throws Exception;
    }

    @FunctionalInterface
    public interface BatchDecision<I> {
        Map<UUID, WorkflowDecision> run(List<Run<I>> runs, Context ctx) throws Exception;
    }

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
        boolean test(Run<I> run, @Nullable S signal);
    }

    // -------------------------------------------------------------------------
    // Compiled workflow state
    // -------------------------------------------------------------------------

    private final List<WorkflowNodes.Node<I>> nodes;
    private final @Nullable RunStep<I, O> outputExtractor;
    private final List<StepDescriptor> stepGraph;
    private final Map<String, WorkflowNodes.CompensationSpec<I>> compensationsByPath;

    private Workflow(
        List<WorkflowNodes.Node<I>> nodes,
        @Nullable RunStep<I, O> outputExtractor
    ) {
        this.nodes = List.copyOf(nodes);
        this.outputExtractor = outputExtractor;
        List<StepDescriptor> graph = new ArrayList<>(nodes.size());
        Map<String, WorkflowNodes.CompensationSpec<I>> comps = new LinkedHashMap<>();
        validateAndIndex(this.nodes, "", graph, comps, new HashSet<>());
        this.stepGraph = List.copyOf(graph);
        this.compensationsByPath = Map.copyOf(comps);
    }

    List<WorkflowNodes.Node<I>> nodes() {
        return nodes;
    }

    @Nullable RunStep<I, O> outputExtractor() {
        return outputExtractor;
    }

    /** Static step graph of this workflow, for inspection and UI rendering. */
    public List<StepDescriptor> stepGraph() {
        return stepGraph;
    }

    WorkflowNodes.@Nullable CompensationSpec<I> compensationFor(String stepPath) {
        WorkflowNodes.CompensationSpec<I> direct = compensationsByPath.get(stepPath);
        if (direct != null) {
            return direct;
        }
        // Normalize dynamic forEachParallel indices like "items[3]/ship" -> "items[*]/ship"
        String normalized = stepPath.replaceAll("\\[\\d+]", "[*]");
        return compensationsByPath.get(normalized);
    }

    private void validateAndIndex(
        List<WorkflowNodes.Node<I>> list,
        String prefix,
        List<StepDescriptor> outGraph,
        Map<String, WorkflowNodes.CompensationSpec<I>> comps,
        Set<String> seenPaths
    ) {
        Set<String> childStartNames = new HashSet<>();
        for (WorkflowNodes.Node<I> node : list) {
            String path = prefix.isEmpty() ? node.name() : prefix + "/" + node.name();
            if (!seenPaths.add(path)) {
                throw new IllegalArgumentException("Duplicate workflow step path: '" + path + "'");
            }
            outGraph.add(node.describe(path));
            if (node.compensation() != null) {
                comps.put(path, node.compensation());
            }
            if (node instanceof WorkflowNodes.ChildNode<?, ?, ?> cn && !cn.awaitImmediately) {
                childStartNames.add(cn.name());
            }
            if (node instanceof WorkflowNodes.AwaitChildNode<?> ac && !childStartNames.contains(ac.startChildStepName)) {
                throw new IllegalArgumentException(
                    "awaitChild step '" + path + "' references unknown startChild step '" + ac.startChildStepName + "'");
            }
            if (node instanceof WorkflowNodes.WhenNode<I> wn) {
                validateAndIndex(wn.thenNodes, path + "/then", new ArrayList<>(), comps, seenPaths);
                validateAndIndex(wn.elseNodes, path + "/else", new ArrayList<>(), comps, seenPaths);
            } else if (node instanceof WorkflowNodes.ParallelNode<I> pn) {
                for (int i = 0; i < pn.branches.size(); i++) {
                    validateAndIndex(pn.branches.get(i), path + "/" + i, new ArrayList<>(), comps, seenPaths);
                }
            } else if (node instanceof WorkflowNodes.ForEachParallelNode<I, ?, ?> fn) {
                validateAndIndex(fn.bodyNodes, path + "[*]", new ArrayList<>(), comps, seenPaths);
            }
        }
    }

    // -------------------------------------------------------------------------
    // Entry points
    // -------------------------------------------------------------------------

    public static <I, O> Builder<I, O> builder() {
        return new Builder<>();
    }

    /**
     * Starts a fluent builder that configures {@link WorkflowOptions} and steps for {@code spec},
     * returning a {@link WorkflowHandler} ready for {@link VardeWorkflows.Builder#handler} or Spring
     * {@code @Bean} auto-discovery (mirrors {@code Pipeline.forTopic(Class)}).
     */
    public static <I, O> SpecBuilder<I, O> forSpec(Class<? extends WorkflowSpec<I, O>> spec) {
        Objects.requireNonNull(spec, "spec");
        WorkflowDescriptor.resolve(spec);
        return new SpecBuilder<>(spec);
    }

    /** Compiles a {@link WorkflowHandler}'s steps for inspection or in-memory testing. */
    public static <I, O> Workflow<I, O> of(WorkflowHandler<I, O> handler) {
        Objects.requireNonNull(handler, "handler");
        return Objects.requireNonNull(handler.workflow(builder()), "WorkflowHandler.workflow() returned null");
    }

    /** Creates an in-memory {@link WorkflowRunner} for unit testing {@code handler} without Postgres. */
    public static <I, O> WorkflowRunner<I, O> runner(WorkflowHandler<I, O> handler) {
        Objects.requireNonNull(handler, "handler");
        Class<?> specClass = handler.workflowSpec() != null ? handler.workflowSpec() : handler.getClass();
        String name = WorkflowDescriptor.resolveRaw(specClass).name();
        return new WorkflowRunner<>(name, of(handler));
    }

    // -------------------------------------------------------------------------
    // Builders
    // -------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    public abstract static class StepBuilder<I, SELF extends StepBuilder<I, SELF>> {
        final List<WorkflowNodes.Node<I>> nodes = new ArrayList<>();
        private int publishCounter;

        StepBuilder() {}

        final SELF self() {
            return (SELF) this;
        }

        // ---- Per-run durable steps ----

        public <V> SELF step(String name, Class<V> resultType, RunStep<I, V> fn) {
            Objects.requireNonNull(resultType, "resultType");
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.PerRunStep<>(
                requireStepName(name), WorkflowNodes.OutputSlot.of(resultType), fn, false, 0));
            return self();
        }

        public <V> SELF step(String name, Key<V> key, RunStep<I, V> fn) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.PerRunStep<>(
                requireStepName(name), WorkflowNodes.OutputSlot.of(key), fn, false, 0));
            return self();
        }

        public SELF doStep(String name, RunAction<I> fn) {
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.PerRunStep<I, Void>(
                requireStepName(name), null, (run, ctx) -> {
                    fn.run(run, ctx);
                    return null;
                }, false, 0));
            return self();
        }

        public <V> SELF stepConcurrent(String name, Class<V> resultType, RunStep<I, V> fn) {
            return stepConcurrent(name, 0, resultType, fn);
        }

        public <V> SELF stepConcurrent(String name, int maxConcurrency, Class<V> resultType, RunStep<I, V> fn) {
            Objects.requireNonNull(resultType, "resultType");
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.PerRunStep<>(
                requireStepName(name), WorkflowNodes.OutputSlot.of(resultType), fn, true, maxConcurrency));
            return self();
        }

        public <V> SELF stepConcurrent(String name, Key<V> key, RunStep<I, V> fn) {
            return stepConcurrent(name, 0, key, fn);
        }

        public <V> SELF stepConcurrent(String name, int maxConcurrency, Key<V> key, RunStep<I, V> fn) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.PerRunStep<>(
                requireStepName(name), WorkflowNodes.OutputSlot.of(key), fn, true, maxConcurrency));
            return self();
        }

        public SELF doStepConcurrent(String name, RunAction<I> fn) {
            return doStepConcurrent(name, 0, fn);
        }

        public SELF doStepConcurrent(String name, int maxConcurrency, RunAction<I> fn) {
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.PerRunStep<I, Void>(
                requireStepName(name), null, (run, ctx) -> {
                    fn.run(run, ctx);
                    return null;
                }, true, maxConcurrency));
            return self();
        }

        public SELF with(String name, RunDecision<I> fn) {
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.DecisionStep<>(requireStepName(name), fn));
            return self();
        }

        // ---- Batch steps ----

        /** Ephemeral per-activation batch prefetch (not persisted to Postgres). */
        public SELF prefetch(String name, BatchAction<I> fn) {
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.PrefetchNode<>(requireStepName(name), fn));
            return self();
        }

        /** Durable batch step: runs once for all runs at this step and persists each run's result. */
        public <V> SELF stepBatch(String name, Class<V> resultType, BatchStep<I, V> fn) {
            Objects.requireNonNull(resultType, "resultType");
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.BatchStepNode<>(
                requireStepName(name), WorkflowNodes.OutputSlot.of(resultType), fn));
            return self();
        }

        public <V> SELF stepBatch(String name, Key<V> key, BatchStep<I, V> fn) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.BatchStepNode<>(
                requireStepName(name), WorkflowNodes.OutputSlot.of(key), fn));
            return self();
        }

        public SELF doBatch(String name, BatchAction<I> fn) {
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.BatchStepNode<I, Void>(
                requireStepName(name), null, (runs, ctx) -> {
                    fn.run(runs, ctx);
                    return Map.of();
                }));
            return self();
        }

        public SELF withBatch(String name, BatchDecision<I> fn) {
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.BatchDecisionNode<>(requireStepName(name), fn));
            return self();
        }

        // ---- Transactional steps ----

        public <V> SELF transact(String name, Class<V> resultType, RunTxStep<I, V> fn) {
            Objects.requireNonNull(resultType, "resultType");
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.TransactStep<>(
                requireStepName(name), WorkflowNodes.OutputSlot.of(resultType), fn));
            return self();
        }

        public <V> SELF transact(String name, Key<V> key, RunTxStep<I, V> fn) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.TransactStep<>(
                requireStepName(name), WorkflowNodes.OutputSlot.of(key), fn));
            return self();
        }

        public SELF transactVoid(String name, RunTxAction<I> fn) {
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.TransactStep<I, Void>(
                requireStepName(name), null, (conn, run, ctx) -> {
                    fn.run(conn, run, ctx);
                    return null;
                }));
            return self();
        }

        public <V> SELF transactBatch(String name, Class<V> resultType, BatchTxStep<I, V> fn) {
            Objects.requireNonNull(resultType, "resultType");
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.TransactBatchStep<>(
                requireStepName(name), WorkflowNodes.OutputSlot.of(resultType), fn));
            return self();
        }

        public <V> SELF transactBatch(String name, Key<V> key, BatchTxStep<I, V> fn) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.TransactBatchStep<>(
                requireStepName(name), WorkflowNodes.OutputSlot.of(key), fn));
            return self();
        }

        public SELF transactBatchVoid(String name, BatchTxAction<I> fn) {
            Objects.requireNonNull(fn, "fn");
            nodes.add(new WorkflowNodes.TransactBatchStep<I, Void>(
                requireStepName(name), null, (conn, runs, ctx) -> {
                    fn.run(conn, runs, ctx);
                    return Map.of();
                }));
            return self();
        }

        // ---- Timers ----

        public SELF sleep(String name, Duration duration) {
            Objects.requireNonNull(duration, "duration");
            if (duration.isNegative()) {
                throw new IllegalArgumentException("duration must not be negative");
            }
            nodes.add(new WorkflowNodes.SleepNode<>(requireStepName(name), (_, _) -> duration, null));
            return self();
        }

        public SELF sleep(String name, RunStep<I, Duration> durationFn) {
            Objects.requireNonNull(durationFn, "durationFn");
            nodes.add(new WorkflowNodes.SleepNode<>(requireStepName(name), durationFn, null));
            return self();
        }

        public SELF sleepUntil(String name, RunStep<I, Instant> targetFn) {
            Objects.requireNonNull(targetFn, "targetFn");
            nodes.add(new WorkflowNodes.SleepNode<>(requireStepName(name), null, targetFn));
            return self();
        }

        // ---- Signals & waits ----

        public <S> SELF await(String name, Class<S> signalType) {
            return await(name, signalType, (Duration) null);
        }

        public <S> SELF await(String name, Class<S> signalType, @Nullable Duration timeout) {
            Objects.requireNonNull(signalType, "signalType");
            if (timeout != null && timeout.isNegative()) {
                throw new IllegalArgumentException("timeout must not be negative");
            }
            nodes.add(new WorkflowNodes.AwaitSignalNode<>(
                requireStepName(name), signalType, WorkflowNodes.OutputSlot.of(signalType), timeout));
            return self();
        }

        public <S> SELF await(String name, Key<S> key, Class<S> signalType, @Nullable Duration timeout) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(signalType, "signalType");
            if (timeout != null && timeout.isNegative()) {
                throw new IllegalArgumentException("timeout must not be negative");
            }
            nodes.add(new WorkflowNodes.AwaitSignalNode<>(
                requireStepName(name), signalType, WorkflowNodes.OutputSlot.of(key), timeout));
            return self();
        }

        /**
         * Configures a typed signal wait with full type inference for {@code where}, {@code timeout},
         * {@code onTimeout}, and {@code storeAs}.
         */
        public <S> SELF await(String name, Class<S> signalType, Consumer<AwaitBuilder<I, S>> configurer) {
            String stepName = requireStepName(name);
            Objects.requireNonNull(signalType, "signalType");
            Objects.requireNonNull(configurer, "configurer");
            AwaitBuilder<I, S> ab = new AwaitBuilder<>(signalType);
            configurer.accept(ab);
            WorkflowNodes.AwaitSignalNode<I, S> node = new WorkflowNodes.AwaitSignalNode<>(
                stepName, signalType, ab.outputSlot, ab.timeout);
            node.filter = ab.filter;
            node.onTimeout = ab.onTimeout;
            nodes.add(node);
            return self();
        }

        public SELF awaitAny(String name, Wait... waits) {
            return awaitAny(name, List.of(Objects.requireNonNull(waits, "waits")));
        }

        public SELF awaitAny(String name, List<Wait> waits) {
            Objects.requireNonNull(waits, "waits");
            if (waits.isEmpty()) {
                throw new IllegalArgumentException("awaitAny requires at least one Wait");
            }
            nodes.add(new WorkflowNodes.AwaitAnyNode<>(
                requireStepName(name), WorkflowNodes.OutputSlot.of(WaitResult.class), waits));
            return self();
        }

        public SELF awaitAny(String name, Key<WaitResult> key, List<Wait> waits) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(waits, "waits");
            if (waits.isEmpty()) {
                throw new IllegalArgumentException("awaitAny requires at least one Wait");
            }
            nodes.add(new WorkflowNodes.AwaitAnyNode<>(
                requireStepName(name), WorkflowNodes.OutputSlot.of(key), waits));
            return self();
        }

        // ---- Control flow ----

        public SELF when(String name, RunPredicate<I> condition, Consumer<BranchBuilder<I>> thenBranch) {
            Objects.requireNonNull(condition, "condition");
            Objects.requireNonNull(thenBranch, "thenBranch");
            BranchBuilder<I> tb = new BranchBuilder<>();
            thenBranch.accept(tb);
            nodes.add(new WorkflowNodes.WhenNode<>(requireStepName(name), condition, tb.nodes));
            return self();
        }

        public SELF when(
            String name,
            RunPredicate<I> condition,
            Consumer<BranchBuilder<I>> thenBranch,
            Consumer<BranchBuilder<I>> elseBranch
        ) {
            Objects.requireNonNull(condition, "condition");
            Objects.requireNonNull(thenBranch, "thenBranch");
            Objects.requireNonNull(elseBranch, "elseBranch");
            BranchBuilder<I> tb = new BranchBuilder<>();
            thenBranch.accept(tb);
            BranchBuilder<I> eb = new BranchBuilder<>();
            elseBranch.accept(eb);
            WorkflowNodes.WhenNode<I> wn = new WorkflowNodes.WhenNode<>(requireStepName(name), condition, tb.nodes);
            wn.elseNodes = List.copyOf(eb.nodes);
            nodes.add(wn);
            return self();
        }

        public SELF otherwise(Consumer<BranchBuilder<I>> elseBranch) {
            Objects.requireNonNull(elseBranch, "elseBranch");
            WorkflowNodes.Node<I> last = requireLastNode("otherwise");
            if (!(last instanceof WorkflowNodes.WhenNode<I> wn)) {
                throw new IllegalStateException("otherwise() can only follow a when() step");
            }
            BranchBuilder<I> eb = new BranchBuilder<>();
            elseBranch.accept(eb);
            wn.elseNodes = List.copyOf(eb.nodes);
            return self();
        }

        @SafeVarargs
        public final SELF parallel(String name, Consumer<BranchBuilder<I>>... branches) {
            Objects.requireNonNull(branches, "branches");
            if (branches.length < 2) {
                throw new IllegalArgumentException("parallel requires at least two branches");
            }
            List<List<WorkflowNodes.Node<I>>> built = new ArrayList<>(branches.length);
            for (Consumer<BranchBuilder<I>> branch : branches) {
                Objects.requireNonNull(branch, "branch");
                BranchBuilder<I> bb = new BranchBuilder<>();
                branch.accept(bb);
                built.add(bb.nodes);
            }
            nodes.add(new WorkflowNodes.ParallelNode<>(requireStepName(name), built, false));
            return self();
        }

        @SafeVarargs
        public final SELF race(String name, Consumer<BranchBuilder<I>>... branches) {
            Objects.requireNonNull(branches, "branches");
            if (branches.length < 2) {
                throw new IllegalArgumentException("race requires at least two branches");
            }
            List<List<WorkflowNodes.Node<I>>> built = new ArrayList<>(branches.length);
            for (Consumer<BranchBuilder<I>> branch : branches) {
                Objects.requireNonNull(branch, "branch");
                BranchBuilder<I> bb = new BranchBuilder<>();
                branch.accept(bb);
                built.add(bb.nodes);
            }
            nodes.add(new WorkflowNodes.ParallelNode<>(requireStepName(name), built, true));
            return self();
        }

        /**
         * Durable fan-out over a dynamic list of items. Each item is registered in {@link Context} under
         * {@code itemType} for its scoped iteration ({@code "<name>[i]"}), and runs concurrently on virtual threads.
         */
        public <A> SELF forEachParallel(
            String name,
            RunStep<I, List<A>> itemsFn,
            Class<A> itemType,
            Consumer<BranchBuilder<I>> body
        ) {
            return forEachParallel(name, 0, itemsFn, itemType, body);
        }

        public <A> SELF forEachParallel(
            String name,
            int maxConcurrency,
            RunStep<I, List<A>> itemsFn,
            Class<A> itemType,
            Consumer<BranchBuilder<I>> body
        ) {
            Objects.requireNonNull(itemsFn, "itemsFn");
            Objects.requireNonNull(itemType, "itemType");
            Objects.requireNonNull(body, "body");
            BranchBuilder<I> bb = new BranchBuilder<>();
            body.accept(bb);
            nodes.add(new WorkflowNodes.ForEachParallelNode<I, A, Void>(
                requireStepName(name), itemsFn, itemType, null, null, null, maxConcurrency, bb.nodes));
            return self();
        }

        /**
         * Durable fan-out over a dynamic list of items, binding each item under {@code itemKey} (avoiding
         * shadowing any outer context value of the same class).
         */
        public <A> SELF forEachParallel(
            String name,
            RunStep<I, List<A>> itemsFn,
            Key<A> itemKey,
            Consumer<BranchBuilder<I>> body
        ) {
            return forEachParallel(name, 0, itemsFn, itemKey, body);
        }

        public <A> SELF forEachParallel(
            String name,
            int maxConcurrency,
            RunStep<I, List<A>> itemsFn,
            Key<A> itemKey,
            Consumer<BranchBuilder<I>> body
        ) {
            Objects.requireNonNull(itemsFn, "itemsFn");
            Objects.requireNonNull(itemKey, "itemKey");
            Objects.requireNonNull(body, "body");
            BranchBuilder<I> bb = new BranchBuilder<>();
            body.accept(bb);
            nodes.add(new WorkflowNodes.ForEachParallelNode<I, A, Void>(
                requireStepName(name), itemsFn, itemKey.rawClass(), itemKey.name(), null, null, maxConcurrency, bb.nodes));
            return self();
        }

        /**
         * Durable fan-out/fan-in: maps each item in {@code itemsFn} concurrently on virtual threads,
         * checkpointing each item's work and collecting the results in input order under {@code resultKey}.
         */
        public <A, B> SELF mapParallel(
            String name,
            RunStep<I, List<A>> itemsFn,
            Key<A> itemKey,
            Key<List<B>> resultKey,
            RunStep<I, B> mapper
        ) {
            return mapParallel(name, 0, itemsFn, itemKey, resultKey, mapper);
        }

        public <A, B> SELF mapParallel(
            String name,
            int maxConcurrency,
            RunStep<I, List<A>> itemsFn,
            Key<A> itemKey,
            Key<List<B>> resultKey,
            RunStep<I, B> mapper
        ) {
            Objects.requireNonNull(itemsFn, "itemsFn");
            Objects.requireNonNull(itemKey, "itemKey");
            Objects.requireNonNull(resultKey, "resultKey");
            Objects.requireNonNull(mapper, "mapper");
            nodes.add(new WorkflowNodes.ForEachParallelNode<>(
                requireStepName(name), itemsFn, itemKey.rawClass(), itemKey.name(),
                resultKey, mapper, maxConcurrency, List.of()));
            return self();
        }

        public SELF continueAsNew(String name, RunStep<I, Object> nextInputFn) {
            Objects.requireNonNull(nextInputFn, "nextInputFn");
            nodes.add(new WorkflowNodes.ContinueAsNewNode<>(requireStepName(name), nextInputFn));
            return self();
        }

        // ---- Child workflows ----

        public <CI, CO> SELF child(
            String name,
            Class<? extends WorkflowSpec<CI, CO>> childSpec,
            RunStep<I, CI> inputFn
        ) {
            return child(name, childSpec, ChildOptions.defaults(), inputFn);
        }

        @SuppressWarnings("unchecked")
        public <CI, CO> SELF child(
            String name,
            Class<? extends WorkflowSpec<CI, CO>> childSpec,
            ChildOptions options,
            RunStep<I, CI> inputFn
        ) {
            WorkflowDescriptor<CI, CO> desc = WorkflowDescriptor.resolve(childSpec);
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(inputFn, "inputFn");
            Class<?> rawOut = CheckpointValues.rawClass(desc.outputType().type());
            WorkflowNodes.OutputSlot slot = rawOut == Void.class
                ? null
                : new WorkflowNodes.OutputSlot(rawOut, desc.outputType(), null);
            nodes.add(new WorkflowNodes.ChildNode<>(
                requireStepName(name), desc, inputFn, options, true, slot));
            return self();
        }

        public <CI, CO> SELF child(
            String name,
            Key<CO> key,
            Class<? extends WorkflowSpec<CI, CO>> childSpec,
            ChildOptions options,
            RunStep<I, CI> inputFn
        ) {
            WorkflowDescriptor<CI, CO> desc = WorkflowDescriptor.resolve(childSpec);
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(inputFn, "inputFn");
            nodes.add(new WorkflowNodes.ChildNode<>(
                requireStepName(name), desc, inputFn, options, true, WorkflowNodes.OutputSlot.of(key)));
            return self();
        }

        public <CI, CO> SELF startChild(
            String name,
            Class<? extends WorkflowSpec<CI, CO>> childSpec,
            RunStep<I, CI> inputFn
        ) {
            return startChild(name, childSpec, ChildOptions.defaults(), inputFn);
        }

        public <CI, CO> SELF startChild(
            String name,
            Class<? extends WorkflowSpec<CI, CO>> childSpec,
            ChildOptions options,
            RunStep<I, CI> inputFn
        ) {
            WorkflowDescriptor<CI, CO> desc = WorkflowDescriptor.resolve(childSpec);
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(inputFn, "inputFn");
            nodes.add(new WorkflowNodes.ChildNode<>(
                requireStepName(name), desc, inputFn, options, false, null));
            return self();
        }

        public <CO> SELF awaitChild(String name, String startChildStepName, Class<CO> outputType) {
            Objects.requireNonNull(outputType, "outputType");
            nodes.add(new WorkflowNodes.AwaitChildNode<>(
                requireStepName(name), requireStepName(startChildStepName),
                outputType == Void.class ? null : WorkflowNodes.OutputSlot.of(outputType)));
            return self();
        }

        public <CO> SELF awaitChild(String name, String startChildStepName, Key<CO> key) {
            Objects.requireNonNull(key, "key");
            nodes.add(new WorkflowNodes.AwaitChildNode<>(
                requireStepName(name), requireStepName(startChildStepName), WorkflowNodes.OutputSlot.of(key)));
            return self();
        }

        public SELF awaitChild(String name, String startChildStepName) {
            nodes.add(new WorkflowNodes.AwaitChildNode<>(
                requireStepName(name), requireStepName(startChildStepName), null));
            return self();
        }

        // ---- Task dispatch ----

        public <T> SELF sameKey(String name, Class<? extends TopicSpec<T>> topic, RunStep<I, T> payloadFn) {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(payloadFn, "payloadFn");
            nodes.add(new WorkflowNodes.PushTaskNode<>(requireStepName(name), (run, ctx) -> {
                T payload = payloadFn.run(run, ctx);
                return payload == null ? null : TaskDraft.of(topic, run.businessKey(), payload);
            }));
            return self();
        }

        public SELF sameKey(String name, Class<? extends KeyTopicSpec> topic) {
            Objects.requireNonNull(topic, "topic");
            nodes.add(new WorkflowNodes.PushTaskNode<>(requireStepName(name), (run, _) ->
                TaskDraft.of(topic, run.businessKey())));
            return self();
        }

        public SELF push(String name, RunStep<I, TaskDraft<?>> draftFn) {
            Objects.requireNonNull(draftFn, "draftFn");
            nodes.add(new WorkflowNodes.PushTaskNode<>(requireStepName(name), draftFn));
            return self();
        }

        // ---- Live state ----

        public SELF publish(Object value) {
            Objects.requireNonNull(value, "value");
            return publish("__publish_" + ++publishCounter, (_, _) -> value);
        }

        public SELF publish(String name, RunStep<I, Object> valueFn) {
            Objects.requireNonNull(valueFn, "valueFn");
            nodes.add(new WorkflowNodes.PublishStateNode<>(requireStepName(name), null, valueFn));
            return self();
        }

        public SELF clearState(Class<?> stateType) {
            Objects.requireNonNull(stateType, "stateType");
            nodes.add(new WorkflowNodes.PublishStateNode<>("__clear_" + ++publishCounter, stateType, null));
            return self();
        }

        // ---- Composition ----

        public SELF apply(Consumer<SELF> fragment) {
            Objects.requireNonNull(fragment, "fragment");
            fragment.accept(self());
            return self();
        }

        // ---- Modifiers on the preceding step ----

        public SELF retry(RetryPolicy policy) {
            Objects.requireNonNull(policy, "policy");
            WorkflowNodes.Node<I> last = requireLastNode("retry");
            updateOptions(last, o -> o.toBuilder().retryPolicy(policy).build());
            return self();
        }

        public SELF timeout(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            WorkflowNodes.Node<I> last = requireLastNode("timeout");
            updateOptions(last, o -> o.toBuilder().timeout(timeout).build());
            return self();
        }

        public SELF onError(RunErrorHandler<I> handler) {
            Objects.requireNonNull(handler, "handler");
            WorkflowNodes.Node<I> last = requireLastNode("onError");
            switch (last) {
                case WorkflowNodes.PerRunStep<I, ?> s -> s.errorHandler = handler;
                case WorkflowNodes.DecisionStep<I> s -> s.errorHandler = handler;
                case WorkflowNodes.BatchStepNode<I, ?> s -> s.errorHandler = handler;
                case WorkflowNodes.BatchDecisionNode<I> s -> s.errorHandler = handler;
                case WorkflowNodes.TransactStep<I, ?> s -> s.errorHandler = handler;
                case WorkflowNodes.TransactBatchStep<I, ?> s -> s.errorHandler = handler;
                default -> throw new IllegalStateException("onError() is not supported on " + last.kindLabel());
            }
            return self();
        }

        public SELF compensate(String compensationName, RunAction<I> undo) {
            String cname = requireStepName(compensationName);
            Objects.requireNonNull(undo, "undo");
            WorkflowNodes.Node<I> last = requireLastNode("compensate");
            WorkflowNodes.CompensationSpec<I> spec = new WorkflowNodes.CompensationSpec<>(cname, undo);
            switch (last) {
                case WorkflowNodes.PerRunStep<I, ?> s -> s.compensation = spec;
                case WorkflowNodes.DecisionStep<I> s -> s.compensation = spec;
                case WorkflowNodes.BatchStepNode<I, ?> s -> s.compensation = spec;
                case WorkflowNodes.BatchDecisionNode<I> s -> s.compensation = spec;
                case WorkflowNodes.TransactStep<I, ?> s -> s.compensation = spec;
                case WorkflowNodes.TransactBatchStep<I, ?> s -> s.compensation = spec;
                case WorkflowNodes.ChildNode<I, ?, ?> s -> s.compensation = spec;
                default -> throw new IllegalStateException("compensate() is not supported on " + last.kindLabel());
            }
            return self();
        }

        public <S> SELF where(Class<S> signalType, SignalFilter<I, S> filter) {
            Objects.requireNonNull(signalType, "signalType");
            return where(filter);
        }

        @SuppressWarnings("unchecked")
        public <S> SELF where(SignalFilter<I, S> filter) {
            Objects.requireNonNull(filter, "filter");
            WorkflowNodes.Node<I> last = requireLastNode("where");
            if (!(last instanceof WorkflowNodes.AwaitSignalNode<?, ?> asn)) {
                throw new IllegalStateException("where() can only follow an await() step");
            }
            ((WorkflowNodes.AwaitSignalNode<I, S>) asn).filter = filter;
            return self();
        }

        public SELF onTimeout(RunDecision<I> handler) {
            Objects.requireNonNull(handler, "handler");
            WorkflowNodes.Node<I> last = requireLastNode("onTimeout");
            if (!(last instanceof WorkflowNodes.AwaitSignalNode<?, ?> asn)) {
                throw new IllegalStateException("onTimeout() can only follow an await() step");
            }
            ((WorkflowNodes.AwaitSignalNode<I, ?>) asn).onTimeout = handler;
            return self();
        }

        private WorkflowNodes.Node<I> requireLastNode(String modifier) {
            if (nodes.isEmpty()) {
                throw new IllegalStateException(modifier + "() must be called after a step");
            }
            return nodes.getLast();
        }

        private void updateOptions(WorkflowNodes.Node<I> node, java.util.function.UnaryOperator<StepOptions> fn) {
            switch (node) {
                case WorkflowNodes.PerRunStep<I, ?> s -> s.options = fn.apply(s.options);
                case WorkflowNodes.DecisionStep<I> s -> s.options = fn.apply(s.options);
                case WorkflowNodes.BatchStepNode<I, ?> s -> s.options = fn.apply(s.options);
                case WorkflowNodes.BatchDecisionNode<I> s -> s.options = fn.apply(s.options);
                case WorkflowNodes.TransactStep<I, ?> s -> s.options = fn.apply(s.options);
                case WorkflowNodes.TransactBatchStep<I, ?> s -> s.options = fn.apply(s.options);
                default -> throw new IllegalStateException("Step options are not supported on " + node.kindLabel());
            }
        }
    }

    /** Scoped type-safe configurator for {@link StepBuilder#await(String, Class, Consumer)}. */
    public static final class AwaitBuilder<I, S> {
        private WorkflowNodes.OutputSlot outputSlot;
        private @Nullable Duration timeout;
        private @Nullable SignalFilter<I, S> filter;
        private @Nullable RunDecision<I> onTimeout;

        private AwaitBuilder(Class<S> signalType) {
            this.outputSlot = WorkflowNodes.OutputSlot.of(signalType);
        }

        public AwaitBuilder<I, S> storeAs(Key<S> key) {
            this.outputSlot = WorkflowNodes.OutputSlot.of(Objects.requireNonNull(key, "key"));
            return this;
        }

        public AwaitBuilder<I, S> timeout(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isNegative()) {
                throw new IllegalArgumentException("timeout must not be negative");
            }
            this.timeout = timeout;
            return this;
        }

        public AwaitBuilder<I, S> where(SignalFilter<I, S> filter) {
            this.filter = Objects.requireNonNull(filter, "filter");
            return this;
        }

        public AwaitBuilder<I, S> onTimeout(RunDecision<I> handler) {
            this.onTimeout = Objects.requireNonNull(handler, "handler");
            return this;
        }
    }

    /** Sub-builder for {@code when}, {@code otherwise}, {@code parallel}, {@code race}, and {@code forEachParallel}. */
    public static final class BranchBuilder<I> extends StepBuilder<I, BranchBuilder<I>> {
        BranchBuilder() {}
    }

    /** Root workflow builder passed to {@link WorkflowHandler#workflow(Builder)}. */
    public static final class Builder<I, O> extends StepBuilder<I, Builder<I, O>> {
        Builder() {}

        /** Finishes the workflow, returning the per-run value stored under {@code outputType}. */
        public Workflow<I, O> returns(Class<O> outputType) {
            Objects.requireNonNull(outputType, "outputType");
            return new Workflow<>(nodes, (run, ctx) -> ctx.require(run, outputType));
        }

        /** Finishes the workflow, returning the per-run value stored under {@code key}. */
        public Workflow<I, O> returns(Key<O> key) {
            Objects.requireNonNull(key, "key");
            return new Workflow<>(nodes, (run, ctx) -> ctx.require(run, key));
        }

        /** Finishes the workflow, computing the output from {@code outputFn}. */
        public Workflow<I, O> returns(RunStep<I, O> outputFn) {
            Objects.requireNonNull(outputFn, "outputFn");
            return new Workflow<>(nodes, outputFn);
        }

        /** Finishes a void workflow (or one whose output is produced by {@link WorkflowDecision#complete}). */
        public Workflow<I, O> build() {
            return new Workflow<>(nodes, null);
        }
    }

    /** Fluent builder returned by {@link Workflow#forSpec(Class)}, producing a {@link WorkflowHandler}. */
    public static final class SpecBuilder<I, O> extends StepBuilder<I, SpecBuilder<I, O>> {
        private final Class<? extends WorkflowSpec<I, O>> spec;
        private Consumer<WorkflowOptions.Builder> optionsConfigurer = _ -> {};

        private SpecBuilder(Class<? extends WorkflowSpec<I, O>> spec) {
            this.spec = spec;
        }

        public SpecBuilder<I, O> configure(Consumer<WorkflowOptions.Builder> configurer) {
            Objects.requireNonNull(configurer, "configurer");
            Consumer<WorkflowOptions.Builder> prev = this.optionsConfigurer;
            this.optionsConfigurer = b -> {
                prev.accept(b);
                configurer.accept(b);
            };
            return this;
        }

        public WorkflowHandler<I, O> returns(Class<O> outputType) {
            Objects.requireNonNull(outputType, "outputType");
            Workflow<I, O> compiled = new Workflow<>(nodes, (run, ctx) -> ctx.require(run, outputType));
            return bind(compiled);
        }

        public WorkflowHandler<I, O> returns(Key<O> key) {
            Objects.requireNonNull(key, "key");
            Workflow<I, O> compiled = new Workflow<>(nodes, (run, ctx) -> ctx.require(run, key));
            return bind(compiled);
        }

        public WorkflowHandler<I, O> returns(RunStep<I, O> outputFn) {
            Objects.requireNonNull(outputFn, "outputFn");
            Workflow<I, O> compiled = new Workflow<>(nodes, outputFn);
            return bind(compiled);
        }

        public WorkflowHandler<I, O> build() {
            Workflow<I, O> compiled = new Workflow<>(nodes, null);
            return bind(compiled);
        }

        private WorkflowHandler<I, O> bind(Workflow<I, O> compiled) {
            Class<? extends WorkflowSpec<I, O>> boundSpec = this.spec;
            Consumer<WorkflowOptions.Builder> configurer = this.optionsConfigurer;
            return new WorkflowHandler<>() {
                @Override
                public Class<? extends WorkflowSpec<I, O>> workflowSpec() {
                    return boundSpec;
                }

                @Override
                public void configure(WorkflowOptions.Builder options) {
                    configurer.accept(options);
                }

                @Override
                public Workflow<I, O> workflow(Builder<I, O> steps) {
                    return compiled;
                }
            };
        }
    }

    private static String requireNonBlank(String value, String param) {
        Objects.requireNonNull(value, param);
        if (value.isBlank()) {
            throw new IllegalArgumentException(param + " must not be blank");
        }
        return value;
    }

    private static String requireStepName(String name) {
        requireNonBlank(name, "step name");
        if (name.indexOf('/') >= 0 || name.indexOf('[') >= 0 || name.indexOf(']') >= 0) {
            throw new IllegalArgumentException(
                "Step name '" + name + "' must not contain '/', '[' or ']'");
        }
        return name;
    }
}
