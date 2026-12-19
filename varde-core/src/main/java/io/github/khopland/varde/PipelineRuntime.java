package io.github.khopland.varde;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;

import io.github.khopland.varde.Pipeline.BatchCommitStep;
import io.github.khopland.varde.Pipeline.Context;

import org.jspecify.annotations.Nullable;

/** Runs a built {@link Pipeline}: the per-batch state, step execution and pipeline-local contexts. */
final class PipelineRuntime {

    private PipelineRuntime() {
    }

    /** One step, run for a whole batch. */
    @FunctionalInterface
    interface Node<T> {
        void run(Run<T> run);
    }

    /** One task's part of a step. */
    @FunctionalInterface
    interface SlotStep<T> {
        void run(int slot, Task<T> task) throws Exception;
    }

    /** A step's work for the whole batch, given the slots of the tasks still active. */
    @FunctionalInterface
    interface BulkStep {
        void run(List<Integer> slots) throws Exception;
    }

    /** Runs {@code nodes} over {@code batch}, creating any pipeline-local contexts it does not already have. */
    static <T> Map<Long, Decision> handle(
        List<Task<T>> batch,
        List<Node<T>> nodes,
        List<BatchContextRegistration<?>> localContexts,
        int defaultStepConcurrency
    ) {
        if (batch.isEmpty()) {
            return Map.of();
        }
        if (localContexts.isEmpty()) {
            return runNodes(batch, nodes, defaultStepConcurrency);
        }
        return handleWithLocalContexts(batch, nodes, localContexts, defaultStepConcurrency);
    }

    private static <T> Map<Long, Decision> runNodes(List<Task<T>> batch, List<Node<T>> nodes, int defaultStepConcurrency) {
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
    private static <T> Map<Long, Decision> handleWithLocalContexts(
        List<Task<T>> batch,
        List<Node<T>> nodes,
        List<BatchContextRegistration<?>> localContexts,
        int defaultStepConcurrency
    ) {
        Task<T> first = batch.getFirst();
        List<BatchContextRegistration<?>> missing = new ArrayList<>();
        for (BatchContextRegistration<?> reg : localContexts) {
            boolean alreadyBound = reg.types().stream().allMatch(t -> first.findContext(t).isPresent());
            if (!alreadyBound) {
                missing.add(reg);
            }
        }
        if (missing.isEmpty()) {
            return runNodes(batch, nodes, defaultStepConcurrency);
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
            Map<Long, Decision> decisions = new LinkedHashMap<>(runNodes(wrapped, nodes, defaultStepConcurrency));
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

    static Throwable normalizeFailure(Throwable t) {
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

    static final class BoundPipelineHandler<T> implements PipelineHandler<T> {
        private final Class<? extends TopicSpec<T>> topic;
        private final Consumer<TopicOptions.Builder> optionsConfigurer;
        private final Pipeline<T> pipeline;

        BoundPipelineHandler(
            Class<? extends TopicSpec<T>> topic,
            Consumer<TopicOptions.Builder> optionsConfigurer,
            Pipeline<T> pipeline
        ) {
            this.topic = topic;
            this.optionsConfigurer = optionsConfigurer;
            this.pipeline = pipeline;
        }

        @Override
        public Pipeline<T> pipeline(Pipeline.Builder<T> steps) {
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

    static final class BatchCommitCoordinator implements BatchContext {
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
    static final class Run<T> {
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

        /** The tasks in {@code slots}, in order. */
        List<Task<T>> tasks(List<Integer> slots) {
            List<Task<T>> active = new ArrayList<>(slots.size());
            for (int slot : slots) {
                active.add(tasks.get(slot));
            }
            return Collections.unmodifiableList(active);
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