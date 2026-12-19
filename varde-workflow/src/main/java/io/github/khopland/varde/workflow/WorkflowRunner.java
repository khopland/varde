package io.github.khopland.varde.workflow;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.TaskDraft;

import org.jspecify.annotations.Nullable;

/**
 * In-memory runner for unit testing a {@link Workflow} without Postgres (mirrors
 * {@code Pipeline.of(handler).handle(tasks)}). Obtain via {@link Workflow#runner(WorkflowHandler)}.
 *
 * @param <I> workflow input type
 * @param <O> workflow output type
 */
public final class WorkflowRunner<I, O> {

    private final String workflowName;
    private final Workflow<I, O> workflow;
    private final Map<String, Deque<Optional<Object>>> signals = new HashMap<>();
    private final Map<String, Function<@Nullable Object, @Nullable Object>> childStubs = new HashMap<>();
    private final List<TaskDraft<?>> pushedTasks = new ArrayList<>();
    private final Map<Class<?>, Object> publishedState = new LinkedHashMap<>();
    private Instant clock = Instant.parse("2026-01-01T00:00:00Z");

    WorkflowRunner(String workflowName, Workflow<I, O> workflow) {
        this.workflowName = Objects.requireNonNull(workflowName, "workflowName");
        this.workflow = Objects.requireNonNull(workflow, "workflow");
    }

    public WorkflowRunner<I, O> clock(Instant initialTime) {
        this.clock = Objects.requireNonNull(initialTime, "initialTime");
        return this;
    }

    @SuppressWarnings("unchecked")
    public WorkflowRunner<I, O> withSignal(Object payload) {
        Objects.requireNonNull(payload, "payload");
        return withSignal((Class<Object>) payload.getClass(), payload);
    }

    public <S> WorkflowRunner<I, O> withSignal(Class<S> signalType, @Nullable S payload) {
        String name = SpecResolver.resolveName(Objects.requireNonNull(signalType, "signalType"));
        signals.computeIfAbsent(name, _ -> new ArrayDeque<>()).addLast(Optional.ofNullable(payload));
        return this;
    }

    @SuppressWarnings("unchecked")
    public <CI, CO> WorkflowRunner<I, O> withChild(
        Class<? extends WorkflowSpec<CI, CO>> childSpec,
        Function<@Nullable CI, @Nullable CO> stub
    ) {
        String name = WorkflowDescriptor.resolve(childSpec).name();
        Objects.requireNonNull(stub, "stub");
        childStubs.put(name, in -> stub.apply((CI) in));
        return this;
    }

    /** Tasks staged by {@code sameKey} / {@code push} steps during the run. */
    public List<TaskDraft<?>> pushedTasks() {
        return List.copyOf(pushedTasks);
    }

    /** Last live state value published under {@code stateType}, or empty. */
    public <V> Optional<V> publishedState(Class<V> stateType) {
        Objects.requireNonNull(stateType, "stateType");
        Object v = publishedState.get(stateType);
        return v == null ? Optional.empty() : Optional.of(stateType.cast(v));
    }

    /** Runs a single workflow execution in memory to completion (or failure). */
    public RunOutcome<O> run(String businessKey, @Nullable I input) {
        Objects.requireNonNull(businessKey, "businessKey");
        Map<String, @Nullable I> single = new LinkedHashMap<>();
        single.put(businessKey, input);
        return Objects.requireNonNull(runBatch(single).get(businessKey));
    }

    /** Runs a batch of inputs together in memory so {@code stepBatch} and {@code prefetch} execute over the whole batch. */
    @SuppressWarnings("unchecked")
    public Map<String, RunOutcome<O>> runBatch(Map<String, @Nullable I> inputs) {
        Objects.requireNonNull(inputs, "inputs");
        List<MemRun<I>> runs = new ArrayList<>(inputs.size());
        Map<UUID, String> keyById = new HashMap<>();
        for (Map.Entry<String, @Nullable I> e : inputs.entrySet()) {
            UUID id = UUID.randomUUID();
            runs.add(new MemRun<>(id, e.getKey(), e.getValue()));
            keyById.put(id, e.getKey());
        }
        Set<UUID> idSet = keyById.keySet();
        Workflow.Context ctx = new Workflow.Context(workflowName, idSet, (_, stateType, val) -> {
            if (val == null) {
                publishedState.remove(stateType);
            } else {
                publishedState.put(stateType, val);
            }
        });

        executeNodes(workflow.nodes(), "", runs, ctx);

        Map<String, RunOutcome<O>> out = new LinkedHashMap<>();
        for (MemRun<I> r : runs) {
            if (r.outcome != null) {
                out.put(r.businessKey, (RunOutcome<O>) r.outcome);
                continue;
            }
            try {
                Workflow.RunStep<I, O> extractor = workflow.outputExtractor();
                O val = extractor != null ? extractor.run(r.view(workflowName, "__return", clock), ctx) : null;
                out.put(r.businessKey, new RunOutcome.Completed<>(val));
            } catch (Exception e) {
                out.put(r.businessKey, new RunOutcome.Failed<>(WorkflowError.of(e)));
            }
        }
        return out;
    }

    private void executeNodes(
        List<WorkflowNodes.Node<I>> nodes,
        String prefix,
        List<MemRun<I>> active,
        Workflow.Context ctx
    ) {
        for (WorkflowNodes.Node<I> node : nodes) {
            List<MemRun<I>> live = active.stream().filter(r -> r.outcome == null).toList();
            if (live.isEmpty()) {
                return;
            }
            String stepPath = prefix.isEmpty() ? node.name() : prefix + "/" + node.name();
            switch (node) {
                case WorkflowNodes.PrefetchNode<I> pf -> {
                    List<Workflow.Run<I>> views = live.stream().map(r -> r.view(workflowName, stepPath, clock)).toList();
                    try {
                        pf.fn.run(views, ctx);
                    } catch (Exception e) {
                        for (MemRun<I> r : live) {
                            failAndCompensate(r, WorkflowError.of(e), ctx);
                        }
                    }
                }
                case WorkflowNodes.PerRunStep<I, ?> ps -> runPerRunStep(ps, stepPath, live, ctx);
                case WorkflowNodes.DecisionStep<I> ds -> {
                    for (MemRun<I> r : live) {
                        try {
                            WorkflowDecision dec = ds.fn.run(r.view(workflowName, stepPath, clock), ctx);
                            r.completedSteps.add(stepPath);
                            applyDecision(r, dec, ctx);
                        } catch (Exception e) {
                            failOrHandle(r, WorkflowError.of(e), ds.errorHandler, stepPath, ctx);
                        }
                    }
                }
                case WorkflowNodes.BatchStepNode<I, ?> bs -> runBatchStep(bs, stepPath, live, ctx);
                case WorkflowNodes.BatchDecisionNode<I> bd -> {
                    List<Workflow.Run<I>> views = live.stream().map(r -> r.view(workflowName, stepPath, clock)).toList();
                    try {
                        Map<UUID, WorkflowDecision> decs = bd.fn.run(views, ctx);
                        for (MemRun<I> r : live) {
                            r.completedSteps.add(stepPath);
                            applyDecision(r, decs.getOrDefault(r.id, WorkflowDecision.continueWorkflow()), ctx);
                        }
                    } catch (Exception e) {
                        for (MemRun<I> r : live) {
                            failOrHandle(r, WorkflowError.of(e), bd.errorHandler, stepPath, ctx);
                        }
                    }
                }
                case WorkflowNodes.TransactStep<I, ?> _ -> {
                    throw new UnsupportedOperationException(
                        "transact step '" + stepPath + "' requires a JDBC Connection; use WorkflowTester with Postgres");
                }
                case WorkflowNodes.TransactBatchStep<I, ?> _ -> {
                    throw new UnsupportedOperationException(
                        "transactBatch step '" + stepPath + "' requires a JDBC Connection; use WorkflowTester with Postgres");
                }
                case WorkflowNodes.SleepNode<I> sn -> {
                    for (MemRun<I> r : live) {
                        try {
                            if (sn.durationFn != null) {
                                Duration d = sn.durationFn.run(r.view(workflowName, stepPath, clock), ctx);
                                if (d != null) {
                                    clock = clock.plus(d);
                                }
                            } else if (sn.untilFn != null) {
                                Instant target = sn.untilFn.run(r.view(workflowName, stepPath, clock), ctx);
                                if (target != null && target.isAfter(clock)) {
                                    clock = target;
                                }
                            }
                        } catch (Exception e) {
                            failAndCompensate(r, WorkflowError.of(e), ctx);
                        }
                    }
                }
                case WorkflowNodes.AwaitSignalNode<I, ?> an -> runAwaitSignal(an, stepPath, live, ctx);
                case WorkflowNodes.AwaitAnyNode<I> aa -> runAwaitAny(aa, stepPath, live, ctx);
                case WorkflowNodes.WhenNode<I> wn -> {
                    List<MemRun<I>> thenRuns = new ArrayList<>();
                    List<MemRun<I>> elseRuns = new ArrayList<>();
                    for (MemRun<I> r : live) {
                        try {
                            if (wn.condition.test(r.view(workflowName, stepPath, clock), ctx)) {
                                thenRuns.add(r);
                            } else {
                                elseRuns.add(r);
                            }
                        } catch (Exception e) {
                            failAndCompensate(r, WorkflowError.of(e), ctx);
                        }
                    }
                    if (!thenRuns.isEmpty() && !wn.thenNodes.isEmpty()) {
                        executeNodes(wn.thenNodes, stepPath + "/then", thenRuns, ctx);
                    }
                    if (!elseRuns.isEmpty() && !wn.elseNodes.isEmpty()) {
                        executeNodes(wn.elseNodes, stepPath + "/else", elseRuns, ctx);
                    }
                }
                case WorkflowNodes.ParallelNode<I> pn -> {
                    for (MemRun<I> r : live) {
                        for (int i = 0; i < pn.branches.size(); i++) {
                            executeNodes(pn.branches.get(i), stepPath + "/" + i, List.of(r), ctx);
                            if (pn.race) {
                                break;
                            }
                        }
                    }
                }
                case WorkflowNodes.ForEachParallelNode<I, ?, ?> fe -> runForEach(fe, stepPath, live, ctx);
                case WorkflowNodes.ChildNode<I, ?, ?> cn -> runChild(cn, stepPath, live, ctx);
                case WorkflowNodes.AwaitChildNode<I> _ -> {
                    // Already resolved synchronously in runChild for in-memory runner
                }
                case WorkflowNodes.PushTaskNode<I> pt -> {
                    for (MemRun<I> r : live) {
                        try {
                            TaskDraft<?> d = pt.draftFn.run(r.view(workflowName, stepPath, clock), ctx);
                            if (d != null) {
                                pushedTasks.add(d);
                            }
                        } catch (Exception e) {
                            failAndCompensate(r, WorkflowError.of(e), ctx);
                        }
                    }
                }
                case WorkflowNodes.PublishStateNode<I> pub -> {
                    for (MemRun<I> r : live) {
                        try {
                            if (pub.clearType != null) {
                                publishedState.remove(pub.clearType);
                            } else if (pub.valueFn != null) {
                                Object val = pub.valueFn.run(r.view(workflowName, stepPath, clock), ctx);
                                if (val != null) {
                                    publishedState.put(val.getClass(), val);
                                }
                            }
                        } catch (Exception e) {
                            failAndCompensate(r, WorkflowError.of(e), ctx);
                        }
                    }
                }
                case WorkflowNodes.ContinueAsNewNode<I> can -> {
                    for (MemRun<I> r : live) {
                        try {
                            Object nextIn = can.nextInputFn.run(r.view(workflowName, stepPath, clock), ctx);
                            r.outcome = run(r.businessKey, castInput(nextIn));
                        } catch (Exception e) {
                            failAndCompensate(r, WorkflowError.of(e), ctx);
                        }
                    }
                }
            }
        }
    }

    private <V> void runPerRunStep(
        WorkflowNodes.PerRunStep<I, V> ps,
        String stepPath,
        List<MemRun<I>> live,
        Workflow.Context ctx
    ) {
        for (MemRun<I> r : live) {
            try {
                V val = ps.fn.run(r.view(workflowName, stepPath, clock), ctx);
                r.completedSteps.add(stepPath);
                if (val != null && ps.outputSlot != null) {
                    ctx.putRestored(r.id, ps.outputSlot.toContextSlot(), val);
                }
            } catch (Exception e) {
                failOrHandle(r, WorkflowError.of(e), ps.errorHandler, stepPath, ctx);
            }
        }
    }

    private <V> void runBatchStep(
        WorkflowNodes.BatchStepNode<I, V> bs,
        String stepPath,
        List<MemRun<I>> live,
        Workflow.Context ctx
    ) {
        List<Workflow.Run<I>> views = live.stream().map(r -> r.view(workflowName, stepPath, clock)).toList();
        try {
            Map<UUID, V> results = bs.fn.run(views, ctx);
            for (MemRun<I> r : live) {
                r.completedSteps.add(stepPath);
                V val = results.get(r.id);
                if (val != null && bs.outputSlot != null) {
                    ctx.putRestored(r.id, bs.outputSlot.toContextSlot(), val);
                }
            }
        } catch (Exception e) {
            for (MemRun<I> r : live) {
                failOrHandle(r, WorkflowError.of(e), bs.errorHandler, stepPath, ctx);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private <S> void runAwaitSignal(
        WorkflowNodes.AwaitSignalNode<I, S> an,
        String stepPath,
        List<MemRun<I>> live,
        Workflow.Context ctx
    ) {
        String sigName = SpecResolver.resolveName(an.signalType);
        Deque<Optional<Object>> queue = signals.get(sigName);
        for (MemRun<I> r : live) {
            Workflow.Run<I> view = r.view(workflowName, stepPath, clock);
            boolean matched = false;
            if (queue != null) {
                var it = queue.iterator();
                while (it.hasNext()) {
                    S candidate = (S) it.next().orElse(null);
                    if (an.filter == null || an.filter.test(view, candidate)) {
                        it.remove();
                        if (candidate != null) {
                            ctx.putRestored(r.id, an.outputSlot.toContextSlot(), candidate);
                        }
                        matched = true;
                        break;
                    }
                }
            }
            if (!matched) {
                if (an.timeout != null) {
                    clock = clock.plus(an.timeout);
                    Workflow.RunDecision<I> onTimeout = an.onTimeout;
                    if (onTimeout != null) {
                        try {
                            applyDecision(r, onTimeout.run(view, ctx), ctx);
                        } catch (Exception e) {
                            failAndCompensate(r, WorkflowError.of(e), ctx);
                        }
                    }
                } else {
                    failAndCompensate(r, new WorkflowError("MissingSignal",
                        "No signal '" + sigName + "' provided to WorkflowRunner for step '" + stepPath + "'", null), ctx);
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void runAwaitAny(
        WorkflowNodes.AwaitAnyNode<I> aa,
        String stepPath,
        List<MemRun<I>> live,
        Workflow.Context ctx
    ) {
        for (MemRun<I> r : live) {
            WaitResult resolved = null;
            for (Wait w : aa.waits) {
                if (w instanceof Wait.Signal<?> sig) {
                    Deque<Optional<Object>> q = signals.get(sig.signalName());
                    if (q != null) {
                        var it = q.iterator();
                        while (it.hasNext()) {
                            Object cand = it.next().orElse(null);
                            var pred = (java.util.function.Predicate<Object>) sig.filter();
                            if (pred == null || pred.test(cand)) {
                                it.remove();
                                resolved = new WaitResult.Signalled(sig.signalName(), cand);
                                break;
                            }
                        }
                    }
                    if (resolved != null) {
                        break;
                    }
                }
            }
            if (resolved == null) {
                Instant earliest = null;
                for (Wait w : aa.waits) {
                    Instant c = switch (w) {
                        case Wait.Timer t -> clock.plus(t.duration());
                        case Wait.Until u -> u.deadline();
                        case Wait.Signal<?> _ -> null;
                    };
                    if (c != null && (earliest == null || c.isBefore(earliest))) {
                        earliest = c;
                    }
                }
                if (earliest != null) {
                    clock = earliest;
                    resolved = new WaitResult.TimedOut(earliest);
                } else {
                    failAndCompensate(r, new WorkflowError("MissingSignal",
                        "No matching signal or timer in awaitAny '" + stepPath + "'", null), ctx);
                    continue;
                }
            }
            ctx.putRestored(r.id, aa.outputSlot.toContextSlot(), resolved);
        }
    }

    private <A, B> void runForEach(
        WorkflowNodes.ForEachParallelNode<I, A, B> fe,
        String stepPath,
        List<MemRun<I>> live,
        Workflow.Context ctx
    ) {
        Workflow.Context.Slot itemSlot = new Workflow.Context.Slot(fe.itemType, fe.itemQualifier);
        for (MemRun<I> r : live) {
            try {
                List<A> items = fe.itemsFn.run(r.view(workflowName, stepPath + "/items", clock), ctx);
                if (items == null) {
                    items = List.of();
                }
                List<@Nullable B> mapped = fe.resultKey != null ? new ArrayList<>(items.size()) : null;
                for (int i = 0; i < items.size(); i++) {
                    A item = items.get(i);
                    Workflow.Context iterCtx = item != null ? ctx.withScopedOverride(itemSlot, item) : ctx;
                    String iterPrefix = stepPath + "[" + i + "]";
                    if (!fe.bodyNodes.isEmpty()) {
                        executeNodes(fe.bodyNodes, iterPrefix, List.of(r), iterCtx);
                    }
                    Workflow.RunStep<I, B> outFn = fe.itemOutputFn;
                    if (outFn != null && mapped != null && r.outcome == null) {
                        mapped.add(outFn.run(r.view(workflowName, iterPrefix + "/map", clock), iterCtx));
                    }
                }
                Workflow.Key<List<B>> resKey = fe.resultKey;
                if (resKey != null && mapped != null && r.outcome == null) {
                    ctx.putRestored(r.id, new Workflow.Context.Slot(resKey.rawClass(), resKey.name()), List.copyOf(mapped));
                }
            } catch (Exception e) {
                failAndCompensate(r, WorkflowError.of(e), ctx);
            }
        }
    }

    private <CI, CO> void runChild(
        WorkflowNodes.ChildNode<I, CI, CO> cn,
        String stepPath,
        List<MemRun<I>> live,
        Workflow.Context ctx
    ) {
        Function<@Nullable Object, @Nullable Object> stub = childStubs.get(cn.childDescriptor.name());
        if (stub == null) {
            throw new IllegalStateException("No child stub registered on WorkflowRunner for '"
                + cn.childDescriptor.name() + "'; call withChild(...)");
        }
        for (MemRun<I> r : live) {
            try {
                CI childIn = cn.inputFn.run(r.view(workflowName, stepPath, clock), ctx);
                Object childOut = stub.apply(childIn);
                r.completedSteps.add(stepPath);
                if (childOut != null && cn.outputSlot != null) {
                    ctx.putRestored(r.id, cn.outputSlot.toContextSlot(), childOut);
                }
            } catch (Exception e) {
                failAndCompensate(r, WorkflowError.of(e), ctx);
            }
        }
    }

    private void applyDecision(MemRun<I> r, WorkflowDecision dec, Workflow.Context ctx) {
        switch (dec) {
            case WorkflowDecision.Continue _ -> {}
            case WorkflowDecision.Complete(Object out) -> r.outcome = new RunOutcome.Completed<>(out);
            case WorkflowDecision.Fail(WorkflowError err) -> failAndCompensate(r, err, ctx);
            case WorkflowDecision.RetryAfter _ -> {}
            case WorkflowDecision.ContinueAsNew(Object nextIn) -> r.outcome = run(r.businessKey, castInput(nextIn));
        }
    }

    private void failOrHandle(
        MemRun<I> r,
        WorkflowError err,
        Workflow.@Nullable RunErrorHandler<I> handler,
        String stepPath,
        Workflow.Context ctx
    ) {
        if (handler != null) {
            try {
                applyDecision(r, handler.handle(r.view(workflowName, stepPath, clock), ctx, err), ctx);
                return;
            } catch (Exception e) {
                err = WorkflowError.of(e);
            }
        }
        failAndCompensate(r, err, ctx);
    }

    private void failAndCompensate(MemRun<I> r, WorkflowError err, Workflow.Context ctx) {
        for (int i = r.completedSteps.size() - 1; i >= 0; i--) {
            String path = r.completedSteps.get(i);
            WorkflowNodes.CompensationSpec<I> comp = workflow.compensationFor(path);
            if (comp != null) {
                try {
                    comp.action().run(r.view(workflowName, "comp/" + path, clock), ctx);
                } catch (Exception e) {
                    r.outcome = new RunOutcome.Failed<>(WorkflowError.of(e));
                    return;
                }
            }
        }
        r.outcome = new RunOutcome.Failed<>(err);
    }

    @SuppressWarnings("unchecked")
    private @Nullable I castInput(@Nullable Object nextIn) {
        return (I) nextIn;
    }

    private static final class MemRun<I> {
        final UUID id;
        final String businessKey;
        final @Nullable I input;
        final List<String> completedSteps = new ArrayList<>();
        @Nullable RunOutcome<?> outcome;

        MemRun(UUID id, String businessKey, @Nullable I input) {
            this.id = id;
            this.businessKey = businessKey;
            this.input = input;
        }

        Workflow.Run<I> view(String workflowName, String stepPath, Instant now) {
            String key = workflowName + "/" + id + "/" + stepPath;
            UUID uuid = UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8));
            return new MemRunView<>(id, workflowName, businessKey, input, key, now, uuid);
        }
    }

    private record MemRunView<I>(
        UUID id,
        String workflowName,
        String businessKey,
        @Nullable I input,
        String idempotencyKey,
        Instant now,
        UUID uuid
    ) implements Workflow.Run<I> {
        @Override public int generation() { return 0; }
        @Override public int workflowVersion() { return 1; }
        @Override public boolean isCancelRequested() { return false; }
        @Override public Optional<String> cancelReason() { return Optional.empty(); }
    }
}
