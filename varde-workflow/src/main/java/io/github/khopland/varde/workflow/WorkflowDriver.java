package io.github.khopland.varde.workflow;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;

import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.ExtensionJdbc;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * Batch driver for a {@link Workflow} durable pipeline: claims up to {@link WorkflowOptions#batchSize()}
 * ready runs on {@code workflow.<name>}, activates and loads them in bulk, and walks the compiled step
 * graph with wave coalescing and bulk fenced checkpoint commits.
 */
final class WorkflowDriver<I, O> implements BatchHandler<String> {

    private static final Logger log = LoggerFactory.getLogger(WorkflowDriver.class);

    private final WorkflowDefinition<I, O> def;
    private final Supplier<WorkflowRuntime> runtimeSupplier;
    private final WorkflowTestHooks hooks;
    private final Consumer<WorkflowRuntime> afterBatch;

    WorkflowDriver(
        WorkflowDefinition<I, O> def,
        Supplier<WorkflowRuntime> runtimeSupplier,
        WorkflowTestHooks hooks,
        Consumer<WorkflowRuntime> afterBatch
    ) {
        this.def = def;
        this.runtimeSupplier = runtimeSupplier;
        this.hooks = hooks;
        this.afterBatch = afterBatch;
    }

    @FunctionalInterface
    interface DecisionApplier<I> {
        void apply(RunState<I> st, WorkflowDecision decision, String stepPath) throws Exception;
    }

    @FunctionalInterface
    interface FailureHandler<I> {
        void failTerminal(RunState<I> st, WorkflowError error) throws Exception;
    }

    static final class RunState<I> {
        final Task<String> task;
        final WorkflowStore.Activation activation;
        final @Nullable I input;
        final Map<String, WorkflowStore.Event> events;
        final AtomicInteger ordinalCounter;
        final long startedNanos;

        volatile @Nullable Decision finalDecision;
        volatile WorkflowObserver.@Nullable ActivationOutcome observedOutcome;
        volatile boolean parked;
        volatile @Nullable Instant parkWakeAt;
        volatile boolean hasExplicitOutput;
        volatile @Nullable Object explicitOutput;

        RunState(
            Task<String> task,
            WorkflowStore.Activation activation,
            @Nullable I input,
            Map<String, WorkflowStore.Event> events,
            int maxOrdinal,
            long startedNanos
        ) {
            this.task = task;
            this.activation = activation;
            this.input = input;
            this.events = new ConcurrentHashMap<>(events);
            this.ordinalCounter = new AtomicInteger(maxOrdinal);
            this.startedNanos = startedNanos;
        }

        UUID runId() {
            return activation.runId();
        }

        boolean isActive() {
            return finalDecision == null && !parked;
        }

        int nextOrdinal() {
            return ordinalCounter.incrementAndGet();
        }

        void recordEvent(WorkflowStore.BatchEventWrite w) {
            events.put(w.stepPath(), new WorkflowStore.Event(
                w.stepPath(), w.ordinal(), w.kind(), w.name(), w.status(), w.attempt(),
                w.valueType(), w.contentType(), w.payload(), w.slotsJson(), w.error()
            ));
        }

        void markFenceLost() {
            this.finalDecision = Decision.success();
            this.observedOutcome = WorkflowObserver.ActivationOutcome.FENCE_LOST;
        }

        void markParked(@Nullable Instant wakeAt) {
            this.parked = true;
            if (wakeAt != null && (this.parkWakeAt == null || wakeAt.isBefore(this.parkWakeAt))) {
                this.parkWakeAt = wakeAt;
            }
        }

        Workflow.Run<I> runView(String workflowName, String stepPath, Instant now) {
            String key = activation.generation() == 0
                ? workflowName + "/" + activation.runId() + "/" + stepPath
                : workflowName + "/" + activation.runId() + "/g" + activation.generation() + "/" + stepPath;
            UUID deterministicUuid = UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8));
            return new DefaultRunView<>(
                activation.runId(),
                workflowName,
                activation.businessKey(),
                activation.generation(),
                activation.workflowVersion(),
                input,
                key,
                now,
                deterministicUuid,
                activation.cancelRequested(),
                Optional.ofNullable(activation.cancelReason())
            );
        }
    }

    private record DefaultRunView<I>(
        UUID id,
        String workflowName,
        String businessKey,
        int generation,
        int workflowVersion,
        @Nullable I input,
        String idempotencyKey,
        Instant now,
        UUID uuid,
        boolean isCancelRequested,
        Optional<String> cancelReason
    ) implements Workflow.Run<I> {}

    @Override
    public Map<Long, Decision> handle(List<Task<String>> tasks) throws Exception {
        WorkflowRuntime rt = runtimeSupplier.get();
        try {
            return executeBatch(rt, tasks);
        } finally {
            afterBatch.accept(rt);
        }
    }

    private Map<Long, Decision> executeBatch(WorkflowRuntime rt, List<Task<String>> tasks) throws Exception {
        Map<Long, Decision> decisions = new LinkedHashMap<>(tasks.size() * 2);
        Map<UUID, Task<String>> taskByRunId = new LinkedHashMap<>();
        List<UUID> runIds = new ArrayList<>(tasks.size());
        long batchStart = System.nanoTime();

        for (Task<String> task : tasks) {
            try {
                UUID runId = UUID.fromString(task.identifier());
                taskByRunId.put(runId, task);
                runIds.add(runId);
            } catch (IllegalArgumentException e) {
                decisions.put(task.id(), Decision.deadLetter(new IllegalArgumentException(
                    "Driver task identifier '" + task.identifier() + "' is not a run id", e)));
            }
        }
        if (runIds.isEmpty()) {
            return decisions;
        }

        WorkflowStore store = rt.store();
        WorkflowObserver observer = rt.observer();
        WorkflowStore.ActivatedBatch activated = store.activateBatchWithEvents(runIds, def.name(), rt.now());

        List<RunState<I>> allStates = new ArrayList<>(activated.activations().size());
        List<RunState<I>> forwardStates = new ArrayList<>();
        List<RunState<I>> compensatingStates = new ArrayList<>();
        List<RunState<I>> cancellingStates = new ArrayList<>();

        for (UUID runId : runIds) {
            Task<String> task = Objects.requireNonNull(taskByRunId.get(runId));
            WorkflowStore.Activation act = activated.activations().get(runId);
            if (act == null) {
                observer.onActivationCompleted(def.name(), runId, 0L, WorkflowObserver.ActivationOutcome.SKIPPED,
                    System.nanoTime() - batchStart);
                decisions.put(task.id(), Decision.success());
                continue;
            }
            I input;
            try {
                input = decodeInput(rt, act);
            } catch (CheckpointException e) {
                markStuck(rt, act, e);
                observer.onActivationCompleted(def.name(), runId, act.activation(),
                    WorkflowObserver.ActivationOutcome.STUCK, System.nanoTime() - batchStart);
                decisions.put(task.id(), Decision.deadLetter(e));
                continue;
            }
            Map<String, WorkflowStore.Event> events = activated.eventsByRun().getOrDefault(runId, Map.of());
            int maxOrd = activated.maxOrdinalByRun().getOrDefault(runId, 0);
            RunState<I> st = new RunState<>(task, act, input, events, maxOrd, System.nanoTime());
            allStates.add(st);
            if (act.compensating()) {
                compensatingStates.add(st);
            } else if (act.cancelRequested()) {
                cancellingStates.add(st);
            } else {
                forwardStates.add(st);
            }
        }

        if (allStates.isEmpty()) {
            return decisions;
        }

        Set<UUID> batchRunIds = new java.util.HashSet<>();
        for (RunState<I> st : allStates) {
            batchRunIds.add(st.runId());
        }
        Map<UUID, RunState<I>> stateById = new HashMap<>();
        for (RunState<I> st : allStates) {
            stateById.put(st.runId(), st);
        }

        Workflow.Context ctx = new Workflow.Context(def.name(), batchRunIds, (rid, stateType, val) -> {
            RunState<I> target = stateById.get(rid);
            if (target != null) {
                publishStateNow(rt, target, stateType, val);
            }
        });

        // Restore persisted context slots for all activated runs
        for (RunState<I> st : allStates) {
            try {
                restoreContext(rt, st, def.workflow().nodes(), "", ctx);
            } catch (CheckpointException e) {
                markStuck(rt, st.activation, e);
                st.finalDecision = Decision.deadLetter(e);
                st.observedOutcome = WorkflowObserver.ActivationOutcome.STUCK;
            }
        }

        String prevFlow = MDC.get("varde.workflow");
        MDC.put("varde.workflow", def.name());
        try {
            // 1. Handle runs already compensating or cancelled
            for (RunState<I> st : compensatingStates) {
                if (st.isActive()) {
                    runCompensation(rt, st, ctx);
                }
            }
            for (RunState<I> st : cancellingStates) {
                if (st.isActive()) {
                    beginCancelOrComplete(rt, st, ctx);
                }
            }

            // 2. Wave-coalescing execution of forward runs
            List<RunState<I>> activeForward = forwardStates.stream().filter(RunState::isActive).toList();
            if (!activeForward.isEmpty()) {
                executeNodes(rt, def.workflow().nodes(), "", activeForward, ctx);
            }

            // 3. Bulk-park all parked runs
            Map<UUID, Long> toPark = new LinkedHashMap<>();
            List<RunState<I>> parkedStates = new ArrayList<>();
            for (RunState<I> st : allStates) {
                if (st.finalDecision == null && st.parked) {
                    toPark.put(st.runId(), st.activation.activation());
                    parkedStates.add(st);
                }
            }
            if (!toPark.isEmpty()) {
                Set<UUID> parkedOk = store.parkBatch(toPark, rt.now());
                Instant now = rt.now();
                for (RunState<I> st : parkedStates) {
                    if (!parkedOk.contains(st.runId())) {
                        st.markFenceLost();
                    } else {
                        if (st.parkWakeAt != null) {
                            Duration delay = Duration.between(now, st.parkWakeAt);
                            if (delay.isNegative()) {
                                delay = Duration.ZERO;
                            }
                            st.finalDecision = Decision.later(delay);
                        } else {
                            // Parked indefinitely until signal or child wakes it up
                            st.finalDecision = Decision.success();
                        }
                        st.observedOutcome = WorkflowObserver.ActivationOutcome.PARKED;
                    }
                }
            }

            // 4. Finish any remaining active forward runs as COMPLETED
            for (RunState<I> st : forwardStates) {
                if (st.isActive()) {
                    finishCompleted(rt, st, ctx);
                }
            }
        } finally {
            if (prevFlow == null) {
                MDC.remove("varde.workflow");
            } else {
                MDC.put("varde.workflow", prevFlow);
            }
            for (RunState<I> st : allStates) {
                Decision d = st.finalDecision != null ? st.finalDecision : Decision.success();
                decisions.put(st.task.id(), d);
                WorkflowObserver.ActivationOutcome out = st.observedOutcome != null
                    ? st.observedOutcome
                    : WorkflowObserver.ActivationOutcome.COMPLETED;
                observer.onActivationCompleted(
                    def.name(), st.runId(), st.activation.activation(), out,
                    System.nanoTime() - st.startedNanos);
            }
        }
        return decisions;
    }

    // -------------------------------------------------------------------------
    // Wave-coalescing step walker
    // -------------------------------------------------------------------------

    private void executeNodes(
        WorkflowRuntime rt,
        List<WorkflowNodes.Node<I>> nodes,
        String pathPrefix,
        List<RunState<I>> active,
        Workflow.Context ctx
    ) throws Exception {
        for (int idx = 0; idx < nodes.size(); idx++) {
            WorkflowNodes.Node<I> node = nodes.get(idx);
            List<RunState<I>> live = active.stream().filter(RunState::isActive).toList();
            if (live.isEmpty()) {
                return;
            }
            String stepPath = pathPrefix.isEmpty() ? node.name() : pathPrefix + "/" + node.name();
            switch (node) {
                case WorkflowNodes.PrefetchNode<I> pf -> executePrefetch(rt, pf, stepPath, nodes, idx, pathPrefix, live, ctx);
                case WorkflowNodes.PerRunStep<I, ?> ps -> executePerRunStep(rt, ps, stepPath, live, ctx);
                case WorkflowNodes.DecisionStep<I> ds -> executeDecisionStep(rt, ds, stepPath, live, ctx);
                case WorkflowNodes.BatchStepNode<I, ?> bs -> executeBatchStep(rt, bs, stepPath, live, ctx);
                case WorkflowNodes.BatchDecisionNode<I> bd -> executeBatchDecision(rt, bd, stepPath, live, ctx);
                case WorkflowNodes.TransactStep<I, ?> ts -> executeTransactStep(rt, ts, stepPath, live, ctx);
                case WorkflowNodes.TransactBatchStep<I, ?> tb -> executeTransactBatchStep(rt, tb, stepPath, live, ctx);
                case WorkflowNodes.SleepNode<I> sn -> WorkflowWaiter.executeSleep(rt, sn, stepPath, live, ctx, hooks, def.name());
                case WorkflowNodes.AwaitSignalNode<I, ?> an -> WorkflowWaiter.executeAwaitSignal(
                    rt, an, stepPath, live, ctx, hooks, def.name(), (st, dec, sp) -> applyDecision(rt, st, dec, sp, ctx));
                case WorkflowNodes.AwaitAnyNode<I> aa -> WorkflowWaiter.executeAwaitAny(rt, aa, stepPath, live, ctx, hooks, def.name());
                case WorkflowNodes.WhenNode<I> wn -> executeWhen(rt, wn, stepPath, live, ctx);
                case WorkflowNodes.ParallelNode<I> pn -> executeParallel(rt, pn, stepPath, live, ctx);
                case WorkflowNodes.ForEachParallelNode<I, ?, ?> fe -> executeForEachParallel(rt, fe, stepPath, live, ctx);
                case WorkflowNodes.ChildNode<I, ?, ?> cn -> WorkflowWaiter.executeChild(
                    rt, cn, stepPath, live, ctx, hooks, def.name(), (st, err) -> failOrCompensate(rt, st, err, ctx));
                case WorkflowNodes.AwaitChildNode<I> ac -> WorkflowWaiter.executeAwaitChild(
                    rt, ac, stepPath, pathPrefix, live, ctx, hooks, def.name(), (st, err) -> failOrCompensate(rt, st, err, ctx));
                case WorkflowNodes.PushTaskNode<I> pt -> executePushTask(rt, pt, stepPath, live, ctx);
                case WorkflowNodes.PublishStateNode<I> pub -> executePublishNode(rt, pub, stepPath, live, ctx);
                case WorkflowNodes.ContinueAsNewNode<I> can -> executeContinueAsNewNode(rt, can, stepPath, live, ctx);
            }
        }
    }

    // ---- Prefetch (ephemeral per-activation) ----

    private void executePrefetch(
        WorkflowRuntime rt,
        WorkflowNodes.PrefetchNode<I> node,
        String stepPath,
        List<WorkflowNodes.Node<I>> siblings,
        int idx,
        String pathPrefix,
        List<RunState<I>> live,
        Workflow.Context ctx
    ) throws Exception {
        // Run prefetch for all live runs that still have at least one incomplete step after this prefetch
        List<RunState<I>> needing = new ArrayList<>();
        for (RunState<I> st : live) {
            if (hasIncompleteAfter(st, siblings, idx + 1, pathPrefix)) {
                needing.add(st);
            }
        }
        if (needing.isEmpty()) {
            return;
        }
        Instant now = rt.now();
        List<Workflow.Run<I>> views = needing.stream().map(st -> st.runView(def.name(), stepPath, now)).toList();
        try {
            WorkflowScope.callInWorkflow(() -> {
                node.fn.run(views, ctx);
                return null;
            });
        } catch (Exception e) {
            for (RunState<I> st : needing) {
                handleStepFailure(rt, st, stepPath, e, StepOptions.defaults(), null, ctx);
            }
        }
    }

    private boolean hasIncompleteAfter(
        RunState<I> st,
        List<WorkflowNodes.Node<I>> siblings,
        int startIdx,
        String pathPrefix
    ) {
        for (int i = startIdx; i < siblings.size(); i++) {
            WorkflowNodes.Node<I> n = siblings.get(i);
            if (n instanceof WorkflowNodes.PrefetchNode<?>) {
                continue;
            }
            String p = pathPrefix.isEmpty() ? n.name() : pathPrefix + "/" + n.name();
            WorkflowStore.Event ev = st.events.get(p);
            if (ev == null || ev.status() == WorkflowStore.Event.STATUS_SKIPPED) {
                return true;
            }
        }
        return false;
    }

    // ---- Per-run step (sequential or concurrent) ----

    private <V> void executePerRunStep(
        WorkflowRuntime rt,
        WorkflowNodes.PerRunStep<I, V> node,
        String stepPath,
        List<RunState<I>> live,
        Workflow.Context ctx
    ) throws Exception {
        List<RunState<I>> todo = new ArrayList<>();
        for (RunState<I> st : live) {
            if (st.events.containsKey(stepPath)) {
                rt.observer().onStepCompleted(def.name(), st.runId(), stepPath, WorkflowObserver.StepOutcome.SKIPPED, 0L);
            } else {
                todo.add(st);
            }
        }
        if (todo.isEmpty()) {
            return;
        }

        List<StepCallResult<I, V>> results;
        if (node.concurrent && todo.size() > 1) {
            int maxConc = node.maxConcurrency > 0 ? node.maxConcurrency : def.options().stepConcurrency();
            results = runConcurrent(todo, maxConc, st -> invokePerRun(rt, st, stepPath, node.options,
                runView -> node.fn.run(runView, ctx)));
        } else {
            results = new ArrayList<>(todo.size());
            for (RunState<I> st : todo) {
                results.add(invokePerRun(rt, st, stepPath, node.options, runView -> node.fn.run(runView, ctx)));
            }
        }

        List<WorkflowStore.BatchEventWrite> writes = new ArrayList<>();
        List<StepCallResult<I, V>> succeeded = new ArrayList<>();
        Instant now = rt.now();

        for (StepCallResult<I, V> res : results) {
            RunState<I> st = res.state;
            if (res.error != null) {
                ctx.clearExtraSlots(st.runId());
                rt.observer().onStepCompleted(def.name(), st.runId(), stepPath, WorkflowObserver.StepOutcome.FAILED,
                    res.durationMs * 1_000_000L);
                handleStepFailure(rt, st, stepPath, res.error, node.options, node.errorHandler, ctx);
                continue;
            }
            try {
                CheckpointValues.Stored stored = encodeOutput(rt, stepPath, node.outputSlot, res.value);
                String slotsJson = ExtraSlotsCodec.encode(stepPath, ctx.drainExtraSlots(st.runId()),
                    rt.values(), rt.engineCodecs());
                writes.add(new WorkflowStore.BatchEventWrite(
                    st.runId(), st.activation.activation(), st.activation.generation(),
                    stepPath, st.nextOrdinal(), EventKind.STEP, node.name(),
                    WorkflowStore.Event.STATUS_OK, 1,
                    stored.valueType(), stored.contentType(), stored.payload(), slotsJson, null, res.durationMs
                ));
                succeeded.add(res);
            } catch (CheckpointException ce) {
                markStuck(rt, st.activation, ce);
                st.finalDecision = Decision.deadLetter(ce);
                st.observedOutcome = WorkflowObserver.ActivationOutcome.STUCK;
            }
        }

        if (!writes.isEmpty()) {
            Set<UUID> committed = rt.store().fencedInsertEventsBatch(writes, now);
            for (int i = 0; i < succeeded.size(); i++) {
                StepCallResult<I, V> res = succeeded.get(i);
                RunState<I> st = res.state;
                if (!committed.contains(st.runId())) {
                    st.markFenceLost();
                } else {
                    st.recordEvent(writes.get(i));
                    if (res.value != null && node.outputSlot != null) {
                        ctx.putRestored(st.runId(), node.outputSlot.toContextSlot(), res.value);
                    }
                    rt.observer().onStepCompleted(def.name(), st.runId(), stepPath,
                        WorkflowObserver.StepOutcome.SUCCEEDED, res.durationMs * 1_000_000L);
                    if (hooks.isArmed(def.name(), st.activation.businessKey())) {
                        st.finalDecision = Decision.retryAfter(Duration.ZERO,
                            new WorkflowTestHooks.SimulatedCrashException(stepPath));
                        st.observedOutcome = WorkflowObserver.ActivationOutcome.RETRIED;
                    }
                }
            }
        }
    }

    // ---- Per-run decision step ----

    private void executeDecisionStep(
        WorkflowRuntime rt,
        WorkflowNodes.DecisionStep<I> node,
        String stepPath,
        List<RunState<I>> live,
        Workflow.Context ctx
    ) throws Exception {
        List<RunState<I>> todo = live.stream().filter(st -> !st.events.containsKey(stepPath)).toList();
        if (todo.isEmpty()) {
            return;
        }
        Instant now = rt.now();
        List<WorkflowStore.BatchEventWrite> writes = new ArrayList<>();
        List<RunState<I>> continued = new ArrayList<>();

        for (RunState<I> st : todo) {
            var res = invokePerRun(rt, st, stepPath, node.options, runView -> node.fn.run(runView, ctx));
            if (res.error != null) {
                ctx.clearExtraSlots(st.runId());
                handleStepFailure(rt, st, stepPath, res.error, node.options, node.errorHandler, ctx);
                continue;
            }
            WorkflowDecision decision = res.value != null ? res.value : WorkflowDecision.continueWorkflow();
            if (decision instanceof WorkflowDecision.Continue) {
                String slotsJson = ExtraSlotsCodec.encode(stepPath, ctx.drainExtraSlots(st.runId()),
                    rt.values(), rt.engineCodecs());
                writes.add(new WorkflowStore.BatchEventWrite(
                    st.runId(), st.activation.activation(), st.activation.generation(),
                    stepPath, st.nextOrdinal(), EventKind.STEP, node.name(),
                    WorkflowStore.Event.STATUS_OK, 1,
                    null, CheckpointValues.VOID, new byte[0], slotsJson, null, res.durationMs
                ));
                continued.add(st);
            } else {
                applyDecision(rt, st, decision, stepPath, ctx);
            }
        }
        commitSimpleBatch(rt, writes, continued, now);
    }

    // ---- Batch durable step ----

    private <V> void executeBatchStep(
        WorkflowRuntime rt,
        WorkflowNodes.BatchStepNode<I, V> node,
        String stepPath,
        List<RunState<I>> live,
        Workflow.Context ctx
    ) throws Exception {
        List<RunState<I>> todo = new ArrayList<>();
        for (RunState<I> st : live) {
            if (st.events.containsKey(stepPath)) {
                rt.observer().onStepCompleted(def.name(), st.runId(), stepPath, WorkflowObserver.StepOutcome.SKIPPED, 0L);
            } else {
                todo.add(st);
            }
        }
        if (todo.isEmpty()) {
            return;
        }
        Instant now = rt.now();
        List<Workflow.Run<I>> views = todo.stream().map(st -> st.runView(def.name(), stepPath, now)).toList();
        long t0 = System.nanoTime();
        Map<UUID, V> results;
        try {
            Map<UUID, V> res = runWithTimeout(node.options.timeout(),
                () -> WorkflowScope.callInWorkflow(() -> node.fn.run(views, ctx)));
            results = res != null ? res : Map.of();
        } catch (Throwable err) {
            int durMs = (int) TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
            for (RunState<I> st : todo) {
                ctx.clearExtraSlots(st.runId());
                rt.observer().onStepCompleted(def.name(), st.runId(), stepPath, WorkflowObserver.StepOutcome.FAILED,
                    durMs * 1_000_000L);
                handleStepFailure(rt, st, stepPath, err, node.options, node.errorHandler, ctx);
            }
            return;
        }

        int durMs = (int) TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        List<WorkflowStore.BatchEventWrite> writes = new ArrayList<>(todo.size());
        List<RunState<I>> okRuns = new ArrayList<>(todo.size());
        List<@Nullable V> okVals = new ArrayList<>(todo.size());

        for (RunState<I> st : todo) {
            V val = results.get(st.runId());
            try {
                CheckpointValues.Stored stored = encodeOutput(rt, stepPath, node.outputSlot, val);
                String slotsJson = ExtraSlotsCodec.encode(stepPath, ctx.drainExtraSlots(st.runId()),
                    rt.values(), rt.engineCodecs());
                writes.add(new WorkflowStore.BatchEventWrite(
                    st.runId(), st.activation.activation(), st.activation.generation(),
                    stepPath, st.nextOrdinal(), EventKind.STEP, node.name(),
                    WorkflowStore.Event.STATUS_OK, 1,
                    stored.valueType(), stored.contentType(), stored.payload(), slotsJson, null, durMs
                ));
                okRuns.add(st);
                okVals.add(val);
            } catch (CheckpointException ce) {
                markStuck(rt, st.activation, ce);
                st.finalDecision = Decision.deadLetter(ce);
                st.observedOutcome = WorkflowObserver.ActivationOutcome.STUCK;
            }
        }

        if (!writes.isEmpty()) {
            Set<UUID> committed = rt.store().fencedInsertEventsBatch(writes, rt.now());
            for (int i = 0; i < okRuns.size(); i++) {
                RunState<I> st = okRuns.get(i);
                if (!committed.contains(st.runId())) {
                    st.markFenceLost();
                } else {
                    st.recordEvent(writes.get(i));
                    V val = okVals.get(i);
                    if (val != null && node.outputSlot != null) {
                        ctx.putRestored(st.runId(), node.outputSlot.toContextSlot(), val);
                    }
                    rt.observer().onStepCompleted(def.name(), st.runId(), stepPath,
                        WorkflowObserver.StepOutcome.SUCCEEDED, durMs * 1_000_000L);
                    if (hooks.isArmed(def.name(), st.activation.businessKey())) {
                        st.finalDecision = Decision.retryAfter(Duration.ZERO,
                            new WorkflowTestHooks.SimulatedCrashException(stepPath));
                        st.observedOutcome = WorkflowObserver.ActivationOutcome.RETRIED;
                    }
                }
            }
        }
    }

    // ---- Batch decision step ----

    private void executeBatchDecision(
        WorkflowRuntime rt,
        WorkflowNodes.BatchDecisionNode<I> node,
        String stepPath,
        List<RunState<I>> live,
        Workflow.Context ctx
    ) throws Exception {
        List<RunState<I>> todo = live.stream().filter(st -> !st.events.containsKey(stepPath)).toList();
        if (todo.isEmpty()) {
            return;
        }
        Instant now = rt.now();
        List<Workflow.Run<I>> views = todo.stream().map(st -> st.runView(def.name(), stepPath, now)).toList();
        long t0 = System.nanoTime();
        Map<UUID, WorkflowDecision> decisions;
        try {
            decisions = runWithTimeout(node.options.timeout(),
                () -> WorkflowScope.callInWorkflow(() -> node.fn.run(views, ctx)));
            if (decisions == null) {
                decisions = Map.of();
            }
        } catch (Throwable err) {
            for (RunState<I> st : todo) {
                ctx.clearExtraSlots(st.runId());
                handleStepFailure(rt, st, stepPath, err, node.options, node.errorHandler, ctx);
            }
            return;
        }
        int durMs = (int) TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        List<WorkflowStore.BatchEventWrite> writes = new ArrayList<>();
        List<RunState<I>> continued = new ArrayList<>();
        for (RunState<I> st : todo) {
            WorkflowDecision d = decisions.getOrDefault(st.runId(), WorkflowDecision.continueWorkflow());
            if (d instanceof WorkflowDecision.Continue) {
                String slotsJson = ExtraSlotsCodec.encode(stepPath, ctx.drainExtraSlots(st.runId()),
                    rt.values(), rt.engineCodecs());
                writes.add(new WorkflowStore.BatchEventWrite(
                    st.runId(), st.activation.activation(), st.activation.generation(),
                    stepPath, st.nextOrdinal(), EventKind.STEP, node.name(),
                    WorkflowStore.Event.STATUS_OK, 1,
                    null, CheckpointValues.VOID, new byte[0], slotsJson, null, durMs
                ));
                continued.add(st);
            } else {
                applyDecision(rt, st, d, stepPath, ctx);
            }
        }
        commitSimpleBatch(rt, writes, continued, rt.now());
    }

    // ---- Transactional steps (per-run and batch with 1-by-1 fallback) ----

    private <V> void executeTransactStep(
        WorkflowRuntime rt,
        WorkflowNodes.TransactStep<I, V> node,
        String stepPath,
        List<RunState<I>> live,
        Workflow.Context ctx
    ) throws Exception {
        for (RunState<I> st : live) {
            if (!st.isActive() || st.events.containsKey(stepPath)) {
                continue;
            }
            Instant now = rt.now();
            Workflow.Run<I> runView = st.runView(def.name(), stepPath, now);
            long t0 = System.nanoTime();
            try (Connection conn = rt.dataSource().getConnection()) {
                boolean prevAuto = conn.getAutoCommit();
                conn.setAutoCommit(false);
                try {
                    rt.store().lockRun(conn, st.runId(), st.activation.activation());
                    V val = WorkflowScope.callInStep(runView.idempotencyKey(), () -> node.fn.run(conn, runView, ctx));
                    int durMs = (int) TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                    CheckpointValues.Stored stored = encodeOutput(rt, stepPath, node.outputSlot, val);
                    String slotsJson = ExtraSlotsCodec.encode(stepPath, ctx.drainExtraSlots(st.runId()),
                        rt.values(), rt.engineCodecs());
                    WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                        st.runId(), st.activation.activation(), st.activation.generation(),
                        stepPath, st.nextOrdinal(), EventKind.TRANSACT, node.name(),
                        WorkflowStore.Event.STATUS_OK, 1,
                        stored.valueType(), stored.contentType(), stored.payload(), slotsJson, null, durMs
                    );
                    rt.store().fenceOnConnection(conn, st.runId(), st.activation.activation(), now);
                    rt.store().insertEventOnConnection(conn, w, now);
                    conn.commit();
                    st.recordEvent(w);
                    if (val != null && node.outputSlot != null) {
                        ctx.putRestored(st.runId(), node.outputSlot.toContextSlot(), val);
                    }
                    rt.observer().onStepCompleted(def.name(), st.runId(), stepPath,
                        WorkflowObserver.StepOutcome.SUCCEEDED, durMs * 1_000_000L);
                    if (hooks.isArmed(def.name(), st.activation.businessKey())) {
                        st.finalDecision = Decision.retryAfter(Duration.ZERO,
                            new WorkflowTestHooks.SimulatedCrashException(stepPath));
                        st.observedOutcome = WorkflowObserver.ActivationOutcome.RETRIED;
                    }
                } catch (FenceLostException lost) {
                    ExtensionJdbc.rollbackQuietly(conn, lost);
                    st.markFenceLost();
                } catch (CheckpointException ce) {
                    ExtensionJdbc.rollbackQuietly(conn, ce);
                    markStuck(rt, st.activation, ce);
                    st.finalDecision = Decision.deadLetter(ce);
                    st.observedOutcome = WorkflowObserver.ActivationOutcome.STUCK;
                } catch (Throwable err) {
                    ExtensionJdbc.rollbackQuietly(conn, err);
                    ctx.clearExtraSlots(st.runId());
                    handleStepFailure(rt, st, stepPath, err, node.options, node.errorHandler, ctx);
                } finally {
                    ExtensionJdbc.restoreAutoCommit(conn, prevAuto);
                }
            }
        }
    }

    private <V> void executeTransactBatchStep(
        WorkflowRuntime rt,
        WorkflowNodes.TransactBatchStep<I, V> node,
        String stepPath,
        List<RunState<I>> live,
        Workflow.Context ctx
    ) throws Exception {
        List<RunState<I>> todo = live.stream().filter(st -> !st.events.containsKey(stepPath)).toList();
        if (todo.isEmpty()) {
            return;
        }
        // Try batch transaction first; if it fails with >1 run, fall back to 1-by-1 (mirrors Pipeline.onCommitBatch)
        if (tryTransactBatch(rt, node, stepPath, todo, ctx)) {
            return;
        }
        if (todo.size() == 1) {
            return;
        }
        for (RunState<I> st : todo) {
            if (st.isActive()) {
                tryTransactBatch(rt, node, stepPath, List.of(st), ctx);
            }
        }
    }

    private <V> boolean tryTransactBatch(
        WorkflowRuntime rt,
        WorkflowNodes.TransactBatchStep<I, V> node,
        String stepPath,
        List<RunState<I>> subset,
        Workflow.Context ctx
    ) throws Exception {
        Instant now = rt.now();
        List<Workflow.Run<I>> views = subset.stream().map(st -> st.runView(def.name(), stepPath, now)).toList();
        long t0 = System.nanoTime();
        try (Connection conn = rt.dataSource().getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                List<RunState<I>> lockOrder = subset.size() > 1
                    ? subset.stream().sorted(Comparator.comparing(RunState::runId)).toList()
                    : subset;
                for (RunState<I> st : lockOrder) {
                    rt.store().lockRun(conn, st.runId(), st.activation.activation());
                }
                Map<UUID, V> results = WorkflowScope.callInWorkflow(() -> node.fn.run(conn, views, ctx));
                if (results == null) {
                    results = Map.of();
                }
                int durMs = (int) TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                List<WorkflowStore.BatchEventWrite> writes = new ArrayList<>(subset.size());
                for (RunState<I> st : subset) {
                    V val = results.get(st.runId());
                    CheckpointValues.Stored stored = encodeOutput(rt, stepPath, node.outputSlot, val);
                    String slotsJson = ExtraSlotsCodec.encode(stepPath, ctx.drainExtraSlots(st.runId()),
                        rt.values(), rt.engineCodecs());
                    WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                        st.runId(), st.activation.activation(), st.activation.generation(),
                        stepPath, st.nextOrdinal(), EventKind.TRANSACT, node.name(),
                        WorkflowStore.Event.STATUS_OK, 1,
                        stored.valueType(), stored.contentType(), stored.payload(), slotsJson, null, durMs
                    );
                    rt.store().fenceOnConnection(conn, st.runId(), st.activation.activation(), now);
                    rt.store().insertEventOnConnection(conn, w, now);
                    writes.add(w);
                }
                conn.commit();
                for (int i = 0; i < subset.size(); i++) {
                    RunState<I> st = subset.get(i);
                    st.recordEvent(writes.get(i));
                    V val = results.get(st.runId());
                    if (val != null && node.outputSlot != null) {
                        ctx.putRestored(st.runId(), node.outputSlot.toContextSlot(), val);
                    }
                    rt.observer().onStepCompleted(def.name(), st.runId(), stepPath,
                        WorkflowObserver.StepOutcome.SUCCEEDED, durMs * 1_000_000L);
                    if (hooks.isArmed(def.name(), st.activation.businessKey())) {
                        st.finalDecision = Decision.retryAfter(Duration.ZERO,
                            new WorkflowTestHooks.SimulatedCrashException(stepPath));
                        st.observedOutcome = WorkflowObserver.ActivationOutcome.RETRIED;
                    }
                }
                return true;
            } catch (Throwable err) {
                ExtensionJdbc.rollbackQuietly(conn, err);
                for (RunState<I> st : subset) {
                    ctx.clearExtraSlots(st.runId());
                }
                if (subset.size() > 1) {
                    return false; // caller will fall back to 1-by-1
                }
                RunState<I> single = subset.getFirst();
                if (err instanceof FenceLostException) {
                    single.markFenceLost();
                } else if (err instanceof CheckpointException ce) {
                    markStuck(rt, single.activation, ce);
                    single.finalDecision = Decision.deadLetter(ce);
                    single.observedOutcome = WorkflowObserver.ActivationOutcome.STUCK;
                } else {
                    handleStepFailure(rt, single, stepPath, err, node.options, node.errorHandler, ctx);
                }
                return true;
            } finally {
                ExtensionJdbc.restoreAutoCommit(conn, prevAuto);
            }
        }
    }

    // ---- Branching (when / otherwise) ----

    private void executeWhen(
        WorkflowRuntime rt,
        WorkflowNodes.WhenNode<I> node,
        String stepPath,
        List<RunState<I>> live,
        Workflow.Context ctx
    ) throws Exception {
        Instant now = rt.now();
        List<WorkflowStore.BatchEventWrite> writes = new ArrayList<>();
        List<RunState<I>> newlyDecided = new ArrayList<>();
        Map<UUID, Boolean> branchChoice = new HashMap<>();

        for (RunState<I> st : live) {
            WorkflowStore.Event existing = st.events.get(stepPath);
            if (existing != null && existing.payload() != null) {
                branchChoice.put(st.runId(), "1".equals(new String(existing.payload(), StandardCharsets.UTF_8)));
                continue;
            }
            Workflow.Run<I> runView = st.runView(def.name(), stepPath, now);
            try {
                boolean taken = WorkflowScope.callInStep(runView.idempotencyKey(), () -> node.condition.test(runView, ctx));
                branchChoice.put(st.runId(), taken);
                byte[] bytes = (taken ? "1" : "0").getBytes(StandardCharsets.UTF_8);
                writes.add(new WorkflowStore.BatchEventWrite(
                    st.runId(), st.activation.activation(), st.activation.generation(),
                    stepPath, st.nextOrdinal(), EventKind.BRANCH, node.name(),
                    WorkflowStore.Event.STATUS_OK, 1,
                    null, "text/plain", bytes, null, null, 0
                ));
                newlyDecided.add(st);
            } catch (Exception e) {
                handleStepFailure(rt, st, stepPath, e, StepOptions.defaults(), null, ctx);
            }
        }
        commitSimpleBatch(rt, writes, newlyDecided, now);

        List<RunState<I>> thenRuns = new ArrayList<>();
        List<RunState<I>> elseRuns = new ArrayList<>();
        for (RunState<I> st : live) {
            if (!st.isActive()) {
                continue;
            }
            if (Boolean.TRUE.equals(branchChoice.get(st.runId()))) {
                thenRuns.add(st);
            } else {
                elseRuns.add(st);
            }
        }
        if (!thenRuns.isEmpty() && !node.thenNodes.isEmpty()) {
            executeNodes(rt, node.thenNodes, stepPath + "/then", thenRuns, ctx);
        }
        if (!elseRuns.isEmpty() && !node.elseNodes.isEmpty()) {
            executeNodes(rt, node.elseNodes, stepPath + "/else", elseRuns, ctx);
        }
    }

    // ---- Parallel & Race ----

    private void executeParallel(
        WorkflowRuntime rt,
        WorkflowNodes.ParallelNode<I> node,
        String stepPath,
        List<RunState<I>> live,
        Workflow.Context ctx
    ) throws Exception {
        for (RunState<I> st : live) {
            if (!st.isActive() || st.events.containsKey(stepPath)) {
                continue;
            }
            int branchCount = node.branches.size();
            try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<Boolean>> futures = new ArrayList<>(branchCount);
                for (int i = 0; i < branchCount; i++) {
                    final int idx = i;
                    final List<WorkflowNodes.Node<I>> branchNodes = node.branches.get(idx);
                    final String branchPrefix = stepPath + "/" + idx;
                    futures.add(exec.submit(() -> {
                        executeNodes(rt, branchNodes, branchPrefix, List.of(st), ctx);
                        return st.isActive();
                    }));
                }
                if (node.race) {
                    int winner = -1;
                    for (int i = 0; i < branchCount; i++) {
                        if (futures.get(i).get()) {
                            winner = i;
                            break;
                        }
                    }
                    for (Future<Boolean> f : futures) {
                        f.cancel(true);
                    }
                    if (winner >= 0 && st.isActive()) {
                        byte[] bytes = Integer.toString(winner).getBytes(StandardCharsets.UTF_8);
                        WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                            st.runId(), st.activation.activation(), st.activation.generation(),
                            stepPath, st.nextOrdinal(), EventKind.PARALLEL, node.name(),
                            WorkflowStore.Event.STATUS_OK, 1,
                            null, "text/plain", bytes, null, null, 0
                        );
                        rt.store().fencedInsertEvent(w, rt.now());
                        st.recordEvent(w);
                    }
                } else {
                    for (Future<Boolean> f : futures) {
                        f.get();
                    }
                    if (st.isActive()) {
                        WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                            st.runId(), st.activation.activation(), st.activation.generation(),
                            stepPath, st.nextOrdinal(), EventKind.PARALLEL, node.name(),
                            WorkflowStore.Event.STATUS_OK, 1,
                            null, CheckpointValues.VOID, new byte[0], null, null, 0
                        );
                        rt.store().fencedInsertEvent(w, rt.now());
                        st.recordEvent(w);
                    }
                }
            } catch (FenceLostException lost) {
                st.markFenceLost();
            }
        }
    }

    // ---- ForEachParallel ----

    @SuppressWarnings("unchecked")
    private <A, B> void executeForEachParallel(
        WorkflowRuntime rt,
        WorkflowNodes.ForEachParallelNode<I, A, B> node,
        String stepPath,
        List<RunState<I>> live,
        Workflow.Context ctx
    ) throws Exception {
        for (RunState<I> st : live) {
            if (!st.isActive() || st.events.containsKey(stepPath)) {
                continue;
            }
            Instant now = rt.now();
            String itemsPath = stepPath + "/items";
            List<A> items;
            WorkflowStore.Event itemsEv = st.events.get(itemsPath);
            if (itemsEv != null && itemsEv.contentType() != null && itemsEv.payload() != null) {
                java.lang.reflect.Type listType = parameterizedListType(node.itemType);
                items = (List<A>) rt.values().decode(
                    itemsPath,
                    new CheckpointValues.Stored(itemsEv.valueType(), itemsEv.contentType(), itemsEv.payload()),
                    CheckpointValues.Declared.exact(listType),
                    rt.engineCodecs()
                );
                if (items == null) {
                    items = List.of();
                }
            } else {
                Workflow.Run<I> runView = st.runView(def.name(), itemsPath, now);
                items = WorkflowScope.callInStep(runView.idempotencyKey(), () -> node.itemsFn.run(runView, ctx));
                if (items == null) {
                    items = List.of();
                }
                java.lang.reflect.Type listType = parameterizedListType(node.itemType);
                CheckpointValues.Stored stored = rt.values().encode(
                    itemsPath, items, CheckpointValues.Declared.exact(listType), rt.engineCodecs());
                WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                    st.runId(), st.activation.activation(), st.activation.generation(),
                    itemsPath, st.nextOrdinal(), EventKind.STEP, node.name() + "/items",
                    WorkflowStore.Event.STATUS_OK, 1,
                    stored.valueType(), stored.contentType(), stored.payload(), null, null, 0
                );
                rt.store().fencedInsertEvent(w, now);
                st.recordEvent(w);
            }

            List<@Nullable B> mappedResults = node.resultKey != null ? new ArrayList<>(items.size()) : null;
            if (mappedResults != null) {
                for (int i = 0; i < items.size(); i++) {
                    mappedResults.add(null);
                }
            }

            if (!items.isEmpty()) {
                int maxConc = node.maxConcurrency > 0 ? node.maxConcurrency : def.options().stepConcurrency();
                Semaphore sem = new Semaphore(maxConc);
                Workflow.Context.Slot itemSlot = new Workflow.Context.Slot(node.itemType, node.itemQualifier);
                try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
                    List<Future<Void>> futures = new ArrayList<>(items.size());
                    for (int i = 0; i < items.size(); i++) {
                        final int idx = i;
                        final A item = items.get(idx);
                        final String iterPrefix = stepPath + "[" + idx + "]";
                        futures.add(exec.submit(() -> {
                            sem.acquire();
                            try {
                                Workflow.Context iterCtx = item != null
                                    ? ctx.withScopedOverride(itemSlot, item)
                                    : ctx;
                                if (!node.bodyNodes.isEmpty()) {
                                    executeNodes(rt, node.bodyNodes, iterPrefix, List.of(st), iterCtx);
                                }
                                Workflow.RunStep<I, B> outFn = node.itemOutputFn;
                                if (outFn != null && mappedResults != null && st.isActive()) {
                                    Workflow.Run<I> itemRun = st.runView(def.name(), iterPrefix + "/map", rt.now());
                                    B val = WorkflowScope.callInStep(itemRun.idempotencyKey(), () -> outFn.run(itemRun, iterCtx));
                                    synchronized (mappedResults) {
                                        mappedResults.set(idx, val);
                                    }
                                }
                                return null;
                            } finally {
                                sem.release();
                            }
                        }));
                    }
                    for (Future<Void> f : futures) {
                        f.get();
                    }
                }
            }
            if (st.isActive()) {
                CheckpointValues.Stored stored;
                Workflow.Key<List<B>> resKey = node.resultKey;
                if (resKey != null && mappedResults != null) {
                    stored = rt.values().encode(
                        stepPath, mappedResults,
                        CheckpointValues.Declared.exact(resKey.typeRef().type()),
                        rt.engineCodecs()
                    );
                    ctx.putRestored(st.runId(), new Workflow.Context.Slot(resKey.rawClass(), resKey.name()),
                        List.copyOf(mappedResults));
                } else {
                    stored = CheckpointValues.voidResult();
                }
                WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                    st.runId(), st.activation.activation(), st.activation.generation(),
                    stepPath, st.nextOrdinal(), EventKind.PARALLEL, node.name(),
                    WorkflowStore.Event.STATUS_OK, 1,
                    stored.valueType(), stored.contentType(), stored.payload(), null, null, 0
                );
                rt.store().fencedInsertEvent(w, rt.now());
                st.recordEvent(w);
            }
        }
    }

    private static java.lang.reflect.Type parameterizedListType(Class<?> itemType) {
        return new java.lang.reflect.ParameterizedType() {
            @Override public java.lang.reflect.Type[] getActualTypeArguments() { return new java.lang.reflect.Type[]{itemType}; }
            @Override public java.lang.reflect.Type getRawType() { return List.class; }
            @Override public java.lang.reflect.@Nullable Type getOwnerType() { return null; }
        };
    }

    // ---- Push task ----

    private void executePushTask(
        WorkflowRuntime rt,
        WorkflowNodes.PushTaskNode<I> node,
        String stepPath,
        List<RunState<I>> live,
        Workflow.Context ctx
    ) throws Exception {
        for (RunState<I> st : live) {
            if (!st.isActive() || st.events.containsKey(stepPath)) {
                continue;
            }
            Instant now = rt.now();
            Workflow.Run<I> runView = st.runView(def.name(), stepPath, now);
            TaskDraft<?> draft;
            try {
                draft = WorkflowScope.callInStep(runView.idempotencyKey(), () -> node.draftFn.run(runView, ctx));
            } catch (Exception e) {
                handleStepFailure(rt, st, stepPath, e, StepOptions.defaults(), null, ctx);
                continue;
            }
            Varde.Pusher pusher = null;
            try (Connection conn = rt.dataSource().getConnection()) {
                boolean prevAuto = conn.getAutoCommit();
                conn.setAutoCommit(false);
                try {
                    rt.store().lockRun(conn, st.runId(), st.activation.activation());
                    if (draft != null) {
                        pusher = rt.varde().on(conn);
                        pusher.push(draft);
                    }
                    WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                        st.runId(), st.activation.activation(), st.activation.generation(),
                        stepPath, st.nextOrdinal(), EventKind.PUSH, node.name(),
                        WorkflowStore.Event.STATUS_OK, 1,
                        null, CheckpointValues.VOID, new byte[0], null, null, 0
                    );
                    rt.store().fenceOnConnection(conn, st.runId(), st.activation.activation(), now);
                    rt.store().insertEventOnConnection(conn, w, now);
                    conn.commit();
                    st.recordEvent(w);
                } catch (FenceLostException lost) {
                    ExtensionJdbc.rollbackQuietly(conn, lost);
                    st.markFenceLost();
                    continue;
                } catch (Throwable t) {
                    ExtensionJdbc.rollbackQuietly(conn, t);
                    throw t;
                } finally {
                    ExtensionJdbc.restoreAutoCommit(conn, prevAuto);
                }
            }
            if (pusher != null) {
                pusher.afterCommit();
            }
        }
    }

    // ---- Publish live state ----

    private void executePublishNode(
        WorkflowRuntime rt,
        WorkflowNodes.PublishStateNode<I> node,
        String stepPath,
        List<RunState<I>> live,
        Workflow.Context ctx
    ) throws Exception {
        for (RunState<I> st : live) {
            if (!st.isActive() || st.events.containsKey(stepPath)) {
                continue;
            }
            Instant now = rt.now();
            try {
                if (node.clearType != null) {
                    publishStateNow(rt, st, node.clearType, null);
                } else if (node.valueFn != null) {
                    Workflow.Run<I> runView = st.runView(def.name(), stepPath, now);
                    Object val = WorkflowScope.callInStep(runView.idempotencyKey(), () -> node.valueFn.run(runView, ctx));
                    if (val != null) {
                        publishStateNow(rt, st, val.getClass(), val);
                    }
                }
                WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                    st.runId(), st.activation.activation(), st.activation.generation(),
                    stepPath, st.nextOrdinal(), EventKind.STATE, node.name(),
                    WorkflowStore.Event.STATUS_OK, 1,
                    null, CheckpointValues.VOID, new byte[0], null, null, 0
                );
                rt.store().fencedInsertEvent(w, now);
                st.recordEvent(w);
            } catch (FenceLostException lost) {
                st.markFenceLost();
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void publishStateNow(WorkflowRuntime rt, RunState<I> st, Class<?> stateType, @Nullable Object value) {
        String stateKey = SpecResolver.resolveName(stateType);
        Instant now = rt.now();
        try {
            if (value == null) {
                rt.store().fencedDeleteState(st.runId(), st.activation.activation(), stateKey, now);
            } else {
                PayloadCodec<Object> codec = (PayloadCodec<Object>) rt.engineCodecs().codecFor(io.github.khopland.varde.TypeRef.of(stateType));
                if (codec == null) {
                    throw new CheckpointException("No PayloadCodec registered for state type " + stateType.getName());
                }
                rt.store().fencedUpsertState(
                    st.runId(), st.activation.activation(), stateKey, codec.contentType(), codec.encode(value), now);
            }
        } catch (SQLException e) {
            throw new io.github.khopland.varde.VardeException("Failed to publish state '" + stateKey + "'", e);
        }
    }

    // ---- Continue-as-new ----

    private void executeContinueAsNewNode(
        WorkflowRuntime rt,
        WorkflowNodes.ContinueAsNewNode<I> node,
        String stepPath,
        List<RunState<I>> live,
        Workflow.Context ctx
    ) throws Exception {
        for (RunState<I> st : live) {
            if (!st.isActive()) {
                continue;
            }
            Instant now = rt.now();
            Workflow.Run<I> runView = st.runView(def.name(), stepPath, now);
            Object nextInput = WorkflowScope.callInStep(runView.idempotencyKey(), () -> node.nextInputFn.run(runView, ctx));
            doContinueAsNew(rt, st, nextInput);
        }
    }

    private void doContinueAsNew(WorkflowRuntime rt, RunState<I> st, @Nullable Object nextInput) throws SQLException {
        Instant now = rt.now();
        CheckpointValues.Stored encoded = rt.values().encode(
            "input of workflow '" + def.name() + "'",
            nextInput,
            CheckpointValues.Declared.exact(def.inputType().type()),
            rt.engineCodecs()
        );
        Instant dedupCutoff = now.minus(def.options().retention());
        Varde.Pusher pusher;
        try (Connection conn = rt.dataSource().getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                boolean ok = rt.store().continueAsNew(
                    conn, st.runId(), st.activation.activation(), st.activation.generation() + 1,
                    encoded.contentType(), encoded.payload(), now, dedupCutoff);
                if (!ok) {
                    conn.rollback();
                    st.markFenceLost();
                    return;
                }
                pusher = rt.varde().on(conn);
                WorkflowWaiter.enqueueDriverTask(pusher, def.topicName(), st.runId(), StartOptions.defaults(), now);
                conn.commit();
            } catch (Throwable t) {
                ExtensionJdbc.rollbackQuietly(conn, t);
                throw t;
            } finally {
                ExtensionJdbc.restoreAutoCommit(conn, prevAuto);
            }
        }
        pusher.afterCommit();
        st.finalDecision = Decision.success();
        st.observedOutcome = WorkflowObserver.ActivationOutcome.CONTINUED_AS_NEW;
    }

    // -------------------------------------------------------------------------
    // Decisions, Failures, Retries, Finishing, and Compensation
    // -------------------------------------------------------------------------

    private void applyDecision(
        WorkflowRuntime rt,
        RunState<I> st,
        WorkflowDecision decision,
        String stepPath,
        Workflow.Context ctx
    ) throws Exception {
        switch (decision) {
            case WorkflowDecision.Continue _ -> {}
            case WorkflowDecision.Complete(Object out) -> {
                st.hasExplicitOutput = true;
                st.explicitOutput = out;
                finishCompleted(rt, st, ctx);
            }
            case WorkflowDecision.Fail(WorkflowError err) -> failOrCompensate(rt, st, err, ctx);
            case WorkflowDecision.RetryAfter(Duration delay, String reason) -> {
                st.finalDecision = Decision.retryAfter(delay, new RuntimeException(reason != null ? reason : "Retry requested at " + stepPath));
                st.observedOutcome = WorkflowObserver.ActivationOutcome.RETRIED;
            }
            case WorkflowDecision.ContinueAsNew(Object nextInput) -> doContinueAsNew(rt, st, nextInput);
        }
    }

    private void handleStepFailure(
        WorkflowRuntime rt,
        RunState<I> st,
        String stepPath,
        Throwable error,
        StepOptions stepOptions,
        Workflow.@Nullable RunErrorHandler<I> errorHandler,
        Workflow.Context ctx
    ) throws Exception {
        if (error instanceof FenceLostException) {
            st.markFenceLost();
            return;
        }
        if (error instanceof CheckpointException ce) {
            markStuck(rt, st.activation, ce);
            st.finalDecision = Decision.deadLetter(ce);
            st.observedOutcome = WorkflowObserver.ActivationOutcome.STUCK;
            return;
        }
        RetryPolicy policy = stepOptions.retryPolicy() != null ? stepOptions.retryPolicy() : def.options().retryPolicy();
        WorkflowError wfErr = WorkflowError.of(error);

        RetryPolicy.FailureKind kind = policy.classify(error);
        boolean nonRetryable = kind == RetryPolicy.FailureKind.DEAD_LETTER;
        int increment = kind == RetryPolicy.FailureKind.NOT_COUNTED ? 0 : 1;
        int attempts;
        try {
            attempts = rt.store().recordFailure(st.runId(), st.activation.activation(), increment, wfErr, rt.now());
        } catch (FenceLostException lost) {
            st.markFenceLost();
            return;
        }

        boolean exhausted = nonRetryable || (policy.maxAttempts() > 0 && attempts >= policy.maxAttempts());
        if (!exhausted) {
            Duration delay = backoff(policy, Math.max(1, attempts));
            st.finalDecision = Decision.retryAfter(delay, error);
            st.observedOutcome = WorkflowObserver.ActivationOutcome.RETRIED;
            return;
        }

        if (errorHandler != null) {
            Workflow.Run<I> runView = st.runView(def.name(), stepPath, rt.now());
            WorkflowDecision d = WorkflowScope.callInStep(runView.idempotencyKey(), () -> errorHandler.handle(runView, ctx, wfErr));
            applyDecision(rt, st, d, stepPath, ctx);
            return;
        }

        failOrCompensate(rt, st, wfErr, ctx);
    }

    private void failOrCompensate(WorkflowRuntime rt, RunState<I> st, WorkflowError error, Workflow.Context ctx)
        throws Exception {
        if (hasPendingCompensations(st)) {
            if (!rt.store().beginCompensation(st.runId(), st.activation.activation(), error, rt.now())) {
                st.markFenceLost();
                return;
            }
            runCompensation(rt, st, ctx, error, false);
        } else {
            finishTerminal(rt, st, RunStatus.FAILED, null, error, WorkflowObserver.ActivationOutcome.FAILED);
        }
    }

    private void beginCancelOrComplete(WorkflowRuntime rt, RunState<I> st, Workflow.Context ctx) throws Exception {
        if (hasPendingCompensations(st)) {
            if (!rt.store().beginCompensation(st.runId(), st.activation.activation(), null, rt.now())) {
                st.markFenceLost();
                return;
            }
            runCompensation(rt, st, ctx, null, true);
        } else {
            finishTerminal(rt, st, RunStatus.CANCELLED, null, null, WorkflowObserver.ActivationOutcome.CANCELLED);
        }
    }

    private boolean hasPendingCompensations(RunState<I> st) {
        for (WorkflowStore.Event ev : st.events.values()) {
            if (ev.kind() == EventKind.COMPENSATION || ev.status() != WorkflowStore.Event.STATUS_OK) {
                continue;
            }
            WorkflowNodes.CompensationSpec<I> comp = def.workflow().compensationFor(ev.stepPath());
            if (comp != null && !st.events.containsKey("comp/" + ev.stepPath())) {
                return true;
            }
        }
        return false;
    }

    private void runCompensation(WorkflowRuntime rt, RunState<I> st, Workflow.Context ctx) throws Exception {
        runCompensation(rt, st, ctx, st.activation.error(), st.activation.cancelRequested());
    }

    private void runCompensation(
        WorkflowRuntime rt,
        RunState<I> st,
        Workflow.Context ctx,
        @Nullable WorkflowError originalError,
        boolean cancelled
    ) throws Exception {
        List<WorkflowStore.Event> completed = st.events.values().stream()
            .filter(e -> e.kind() != EventKind.COMPENSATION && e.status() == WorkflowStore.Event.STATUS_OK)
            .sorted(Comparator.comparingInt(WorkflowStore.Event::ordinal).reversed())
            .toList();

        for (WorkflowStore.Event ev : completed) {
            WorkflowNodes.CompensationSpec<I> comp = def.workflow().compensationFor(ev.stepPath());
            if (comp == null) {
                continue;
            }
            String compPath = "comp/" + ev.stepPath();
            if (st.events.containsKey(compPath)) {
                continue;
            }
            Instant now = rt.now();
            Workflow.Run<I> runView = st.runView(def.name(), compPath, now);
            long t0 = System.nanoTime();
            try {
                WorkflowScope.callInStep(runView.idempotencyKey(), () -> {
                    comp.action().run(runView, ctx);
                    return null;
                });
                int durMs = (int) TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                    st.runId(), st.activation.activation(), st.activation.generation(),
                    compPath, st.nextOrdinal(), EventKind.COMPENSATION, comp.name(),
                    WorkflowStore.Event.STATUS_OK, 1,
                    null, CheckpointValues.VOID, new byte[0], null, null, durMs
                );
                rt.store().fencedInsertEvent(w, now);
                st.recordEvent(w);
            } catch (FenceLostException lost) {
                st.markFenceLost();
                return;
            } catch (Exception e) {
                WorkflowError err = WorkflowError.of(e);
                RetryPolicy policy = def.options().retryPolicy();
                int attempts = rt.store().recordFailure(st.runId(), st.activation.activation(), 1, err, rt.now());
                if (policy.maxAttempts() > 0 && attempts >= policy.maxAttempts()) {
                    rt.store().compensationFailed(st.runId(), st.activation.activation(), err, rt.now());
                    st.finalDecision = Decision.deadLetter(e);
                    st.observedOutcome = WorkflowObserver.ActivationOutcome.COMPENSATION_FAILED;
                } else {
                    st.finalDecision = Decision.retryAfter(backoff(policy, attempts), e);
                    st.observedOutcome = WorkflowObserver.ActivationOutcome.RETRIED;
                }
                return;
            }
        }

        if (cancelled) {
            finishTerminal(rt, st, RunStatus.CANCELLED, null, null, WorkflowObserver.ActivationOutcome.CANCELLED);
        } else {
            finishTerminal(rt, st, RunStatus.FAILED, null, originalError, WorkflowObserver.ActivationOutcome.FAILED);
        }
    }

    private void finishCompleted(WorkflowRuntime rt, RunState<I> st, Workflow.Context ctx) throws Exception {
        Object output;
        Workflow.RunStep<I, O> extractor = def.workflow().outputExtractor();
        if (st.hasExplicitOutput) {
            output = st.explicitOutput;
        } else if (extractor != null) {
            Workflow.Run<I> runView = st.runView(def.name(), "__return", rt.now());
            output = WorkflowScope.callInStep(runView.idempotencyKey(), () -> extractor.run(runView, ctx));
        } else {
            output = null;
        }
        CheckpointValues.Stored stored;
        try {
            stored = rt.values().encode(
                "output of workflow '" + def.name() + "'",
                output,
                CheckpointValues.Declared.exact(def.outputType().type()),
                rt.engineCodecs()
            );
        } catch (CheckpointException ce) {
            markStuck(rt, st.activation, ce);
            st.finalDecision = Decision.deadLetter(ce);
            st.observedOutcome = WorkflowObserver.ActivationOutcome.STUCK;
            return;
        }
        finishTerminal(rt, st, RunStatus.COMPLETED, stored, null, WorkflowObserver.ActivationOutcome.COMPLETED);
    }

    private void finishTerminal(
        WorkflowRuntime rt,
        RunState<I> st,
        RunStatus status,
        CheckpointValues.@Nullable Stored output,
        @Nullable WorkflowError error,
        WorkflowObserver.ActivationOutcome observed
    ) throws SQLException {
        Instant now = rt.now();
        Instant expiresAt = now.plus(def.options().retention());
        Varde.Pusher pusher = null;
        try (Connection conn = rt.dataSource().getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                WorkflowStore.FinishedParent fp = rt.store().finish(
                    conn, st.runId(), st.activation.activation(), status,
                    output != null ? output.contentType() : null,
                    output != null ? output.payload() : null,
                    error, now, expiresAt
                );
                if (fp == null) {
                    conn.rollback();
                    st.markFenceLost();
                    return;
                }
                if (fp.parentId() != null && fp.parentWorkflow() != null && fp.parentStatus() == RunStatus.WAITING) {
                    pusher = rt.varde().on(conn);
                    WorkflowWaiter.enqueueDriverTask(
                        pusher, WorkflowDefinition.TOPIC_PREFIX + fp.parentWorkflow(),
                        fp.parentId(), StartOptions.defaults(), now);
                }
                conn.commit();
            } catch (Throwable t) {
                ExtensionJdbc.rollbackQuietly(conn, t);
                throw t;
            } finally {
                ExtensionJdbc.restoreAutoCommit(conn, prevAuto);
            }
        }
        if (pusher != null) {
            pusher.afterCommit();
        }
        st.finalDecision = Decision.success();
        st.observedOutcome = observed;
    }

    // -------------------------------------------------------------------------
    // Helpers: context restoration, encoding, concurrency, timeouts
    // -------------------------------------------------------------------------

    private void restoreContext(
        WorkflowRuntime rt,
        RunState<I> st,
        List<WorkflowNodes.Node<I>> nodes,
        String pathPrefix,
        Workflow.Context ctx
    ) {
        for (WorkflowNodes.Node<I> node : nodes) {
            String stepPath = pathPrefix.isEmpty() ? node.name() : pathPrefix + "/" + node.name();
            WorkflowStore.Event ev = st.events.get(stepPath);
            if (ev != null && ev.status() == WorkflowStore.Event.STATUS_OK) {
                WorkflowNodes.OutputSlot slot = outputSlotOf(node);
                if (slot != null && ev.contentType() != null && ev.payload() != null) {
                    if (node instanceof WorkflowNodes.AwaitAnyNode<?>) {
                        Object payload = rt.values().decode(
                            stepPath,
                            new CheckpointValues.Stored(ev.valueType(), ev.contentType(), ev.payload()),
                            CheckpointValues.Declared.NONE,
                            rt.engineCodecs()
                        );
                        ctx.putRestored(st.runId(), slot.toContextSlot(), new WaitResult.Signalled(ev.name(), payload));
                    } else {
                        Object val = rt.values().decode(
                            stepPath,
                            new CheckpointValues.Stored(ev.valueType(), ev.contentType(), ev.payload()),
                            CheckpointValues.Declared.ofReturnType(slot.typeRef().type()),
                            rt.engineCodecs()
                        );
                        if (val != null) {
                            ctx.putRestored(st.runId(), slot.toContextSlot(), val);
                        }
                    }
                }
                ExtraSlotsCodec.decodeInto(stepPath, ev.slotsJson(), st.runId(), ctx, rt.values(), rt.engineCodecs());
            } else if (ev != null && ev.status() == WorkflowStore.Event.STATUS_TIMED_OUT
                && node instanceof WorkflowNodes.AwaitAnyNode<?> aan && ev.payload() != null) {
                Instant deadline = Instant.ofEpochMilli(Long.parseLong(new String(ev.payload(), StandardCharsets.UTF_8)));
                ctx.putRestored(st.runId(), aan.outputSlot.toContextSlot(), new WaitResult.TimedOut(deadline));
            }
            if (node instanceof WorkflowNodes.WhenNode<I> wn) {
                restoreContext(rt, st, wn.thenNodes, stepPath + "/then", ctx);
                restoreContext(rt, st, wn.elseNodes, stepPath + "/else", ctx);
            } else if (node instanceof WorkflowNodes.ParallelNode<I> pn) {
                for (int i = 0; i < pn.branches.size(); i++) {
                    restoreContext(rt, st, pn.branches.get(i), stepPath + "/" + i, ctx);
                }
            }
        }
    }

    private static WorkflowNodes.@Nullable OutputSlot outputSlotOf(WorkflowNodes.Node<?> node) {
        return switch (node) {
            case WorkflowNodes.PerRunStep<?, ?> s -> s.outputSlot;
            case WorkflowNodes.BatchStepNode<?, ?> s -> s.outputSlot;
            case WorkflowNodes.TransactStep<?, ?> s -> s.outputSlot;
            case WorkflowNodes.TransactBatchStep<?, ?> s -> s.outputSlot;
            case WorkflowNodes.AwaitSignalNode<?, ?> s -> s.outputSlot;
            case WorkflowNodes.AwaitAnyNode<?> s -> s.outputSlot;
            case WorkflowNodes.ChildNode<?, ?, ?> s -> s.outputSlot;
            case WorkflowNodes.AwaitChildNode<?> s -> s.outputSlot;
            case WorkflowNodes.ForEachParallelNode<?, ?, ?> fe ->
                fe.resultKey != null ? WorkflowNodes.OutputSlot.of(fe.resultKey) : null;
            default -> null;
        };
    }

    private void commitSimpleBatch(
        WorkflowRuntime rt,
        List<WorkflowStore.BatchEventWrite> writes,
        List<RunState<I>> runs,
        Instant now
    ) throws SQLException {
        if (writes.isEmpty()) {
            return;
        }
        Set<UUID> committed = rt.store().fencedInsertEventsBatch(writes, now);
        for (int i = 0; i < runs.size(); i++) {
            RunState<I> st = runs.get(i);
            if (!committed.contains(st.runId())) {
                st.markFenceLost();
            } else {
                st.recordEvent(writes.get(i));
            }
        }
    }

    private record StepCallResult<I, V>(RunState<I> state, @Nullable V value, @Nullable Throwable error, int durationMs) {}

    private <V> StepCallResult<I, V> invokePerRun(
        WorkflowRuntime rt,
        RunState<I> st,
        String stepPath,
        StepOptions options,
        ThrowingFunction<Workflow.Run<I>, V> fn
    ) {
        Workflow.Run<I> runView = st.runView(def.name(), stepPath, rt.now());
        WorkflowObserver.Scope scope = rt.observer().openStepScope(def.name(), st.runId(), stepPath);
        long t0 = System.nanoTime();
        try {
            V val = runWithTimeout(options.timeout(),
                () -> WorkflowScope.callInStep(runView.idempotencyKey(), () -> fn.apply(runView)));
            int durMs = (int) TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
            return new StepCallResult<>(st, val, null, durMs);
        } catch (Throwable err) {
            scope.onError(err);
            int durMs = (int) TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
            return new StepCallResult<>(st, null, err, durMs);
        } finally {
            scope.close();
        }
    }

    @FunctionalInterface
    private interface ThrowingFunction<A, R> {
        @Nullable R apply(A arg) throws Exception;
    }

    private <V> List<StepCallResult<I, V>> runConcurrent(
        List<RunState<I>> todo,
        int maxConcurrency,
        java.util.function.Function<RunState<I>, StepCallResult<I, V>> fn
    ) throws Exception {
        Semaphore sem = new Semaphore(Math.max(1, maxConcurrency));
        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<StepCallResult<I, V>>> futures = new ArrayList<>(todo.size());
            for (RunState<I> st : todo) {
                futures.add(exec.submit(() -> {
                    sem.acquire();
                    try {
                        return fn.apply(st);
                    } finally {
                        sem.release();
                    }
                }));
            }
            List<StepCallResult<I, V>> out = new ArrayList<>(todo.size());
            for (Future<StepCallResult<I, V>> f : futures) {
                out.add(f.get());
            }
            return out;
        }
    }

    private static <V> @Nullable V runWithTimeout(@Nullable Duration timeout, Callable<@Nullable V> task) throws Exception {
        if (timeout == null) {
            return task.call();
        }
        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<@Nullable V> f = exec.submit(task);
            try {
                return f.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                f.cancel(true);
                throw new TimeoutException("Step timed out after " + timeout);
            } catch (java.util.concurrent.ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof Exception ex) {
                    throw ex;
                }
                if (cause instanceof Error err) {
                    throw err;
                }
                throw new RuntimeException(cause);
            }
        }
    }

    private CheckpointValues.Stored encodeOutput(
        WorkflowRuntime rt,
        String stepPath,
        WorkflowNodes.@Nullable OutputSlot slot,
        @Nullable Object value
    ) {
        if (slot == null) {
            return CheckpointValues.voidResult();
        }
        return rt.values().encode(
            stepPath,
            value,
            CheckpointValues.Declared.ofReturnType(slot.typeRef().type()),
            rt.engineCodecs()
        );
    }

    @SuppressWarnings("unchecked")
    private @Nullable I decodeInput(WorkflowRuntime rt, WorkflowStore.Activation act) {
        return (I) rt.values().decode(
            "input of workflow '" + def.name() + "'",
            new CheckpointValues.Stored(null, act.inputContentType(), act.inputPayload()),
            CheckpointValues.Declared.exact(def.inputType().type()),
            rt.engineCodecs()
        );
    }

    private void markStuck(WorkflowRuntime rt, WorkflowStore.Activation act, CheckpointException e) {
        try {
            rt.store().markStuck(act.runId(), act.activation(), WorkflowError.of(e), rt.now());
        } catch (SQLException sqle) {
            log.warn("Failed to mark run {} as STUCK", act.runId(), sqle);
        }
    }

    private static Duration backoff(RetryPolicy policy, int attempt) {
        double rawMs = policy.initialDelay().toMillis() * Math.pow(policy.multiplier(), Math.max(0, attempt - 1));
        long cappedMs = Math.min(policy.maxDelay().toMillis(), Math.round(rawMs));
        double jitter = policy.jitter();
        if (jitter <= 0.0 || cappedMs <= 0L) {
            return Duration.ofMillis(Math.max(0L, cappedMs));
        }
        double factor = 1.0 + (ThreadLocalRandom.current().nextDouble() * 2.0 - 1.0) * jitter;
        return Duration.ofMillis(Math.max(1L, Math.round(cappedMs * factor)));
    }
}
