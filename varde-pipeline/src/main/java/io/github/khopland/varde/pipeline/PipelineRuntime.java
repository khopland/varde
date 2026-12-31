package io.github.khopland.varde.pipeline;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.ForwardingTask;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.pipeline.Pipeline.BatchCommitStep;
import io.github.khopland.varde.pipeline.Pipeline.Context;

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

    static <T> Map<Long, Decision> handle(
        List<Task<T>> batch, List<Node<T>> nodes, List<ClaimContextRegistration<?>> localContexts, int stepConcurrency
    ) {
        if (batch.isEmpty()) {
            return Map.of();
        }
        Task<T> first = batch.getFirst();
        // The engine opens the contexts and commits what they stage. They are missing when a test calls the pipeline.
        List<ClaimContextRegistration<?>> missing = localContexts.stream()
            .filter(reg -> !reg.types().stream().allMatch(type -> first.findContext(type).isPresent())).toList();
        return missing.isEmpty() ? runNodes(batch, nodes, stepConcurrency) : runWithContexts(batch, nodes, missing, stepConcurrency);
    }

    private static <T> Map<Long, Decision> runNodes(List<Task<T>> batch, List<Node<T>> nodes, int stepConcurrency) {
        Run<T> run = new Run<>(List.copyOf(batch), new Context(batch), stepConcurrency, null);
        nodes.forEach(node -> node.run(run));
        return run.result();
    }

    private static <T> Map<Long, Decision> runWithContexts(
        List<Task<T>> batch, List<Node<T>> nodes, List<ClaimContextRegistration<?>> registrations, int stepConcurrency
    ) {
        Deque<ClaimContext> open = new ArrayDeque<>();
        try {
            Map<Class<?>, Object> bound = new HashMap<>();
            for (ClaimContextRegistration<?> registration : registrations) {
                ClaimContext context = registration.create(batch.getFirst().topic(), List.copyOf(batch));
                open.push(context);
                registration.types().forEach(type -> bound.put(type, context));
            }
            List<Task<T>> tasks = batch.stream().<Task<T>>map(task -> new ContextTask<>(task, bound)).toList();
            Map<Long, Decision> decisions = runNodes(tasks, nodes, stepConcurrency);
            for (ClaimContext context : open.reversed()) {
                context.apply(tasks, Collections.unmodifiableMap(decisions)).forEach((id, override) -> {
                    if (decisions.computeIfPresent(id, (_, decision) -> Decision.merge(decision, override)) == null) {
                        throw new IllegalStateException("ClaimContext.apply returned decision for unknown task id " + id);
                    }
                });
            }
            return decisions;
        } catch (Throwable t) {
            Decision retry = Decision.retry(normalizeFailure(t));
            Map<Long, Decision> failed = new LinkedHashMap<>();
            batch.forEach(task -> failed.put(task.id(), retry));
            return failed;
        } finally {
            for (ClaimContext context : open) {
                try {
                    context.close();
                } catch (Throwable _) {
                    // The decisions stand, as they do in the engine
                }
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

    /** Runs each piece of work on a virtual thread of its own, propagating TopicScope, MDC, and observer context. */
    private static @Nullable InterruptedException concurrently(List<Runnable> work) {
        TopicScope.Context captured = TopicScope.capture();
        try (ExecutorService threads = Executors.newThreadPerTaskExecutor(
                captured.threadFactory(Thread.ofVirtual().factory()))) {
            List<Future<?>> running = new ArrayList<>(work.size());
            work.forEach(piece -> running.add(threads.submit(piece)));
            try {
                for (Future<?> piece : running) {
                    piece.get();
                }
                return null;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                threads.shutdownNow();
                return e;
            } catch (ExecutionException e) {
                threads.shutdownNow();
                if (e.getCause() instanceof Error error) {
                    throw error;
                }
                throw new VardeException("Pipeline step failed", e.getCause());
            }
        }
    }

    record BoundPipelineHandler<T>(
        TopicRef<T> topic, Consumer<TopicOptions.Builder> options, Pipeline<T> pipeline
    ) implements PipelineHandler<T> {
        @Override
        public Pipeline<T> pipeline(Pipeline.Builder<T> steps) {
            return pipeline;
        }

        @Override
        public void configure(TopicOptions.Builder builder) {
            options.accept(builder);
        }
    }

    private static final class ContextTask<T> extends ForwardingTask<T> {
        private final Task<T> delegate;
        private final Map<Class<?>, Object> contexts;

        private ContextTask(Task<T> delegate, Map<Class<?>, Object> contexts) {
            this.delegate = delegate;
            this.contexts = contexts;
        }

        @Override
        protected Task<T> delegate() {
            return delegate;
        }

        @Override
        public <C> Optional<C> findContext(Class<C> type) {
            return delegate.findContext(type).or(() -> Optional.ofNullable(contexts.get(type)).map(type::cast));
        }
    }

    /** Runs the {@code onCommitBatch} steps for the tasks of the batch that commit as succeeded. */
    static final class BatchCommits implements ClaimContext {

        private interface Staged {
            void run(Connection conn, Set<Long> committing) throws SQLException;
        }

        private final List<Staged> staged = new CopyOnWriteArrayList<>();

        <T> void stage(BatchCommitStep<T> step, List<Task<T>> tasks, Context context) {
            staged.add((conn, committing) -> {
                List<Task<T>> succeeded = tasks.stream().filter(task -> committing.contains(task.id())).toList();
                if (!succeeded.isEmpty()) {
                    step.run(conn, succeeded, context);
                }
            });
        }

        @Override
        public @Nullable CommitHook onCommit(List<? extends Task<?>> succeeded) {
            if (staged.isEmpty() || succeeded.isEmpty()) {
                return null;
            }
            Set<Long> committing = succeeded.stream().map(Task::id).collect(Collectors.toSet());
            return conn -> {
                for (Staged step : staged) {
                    step.run(conn, committing);
                }
            };
        }
    }

    /** One batch on its way through the steps. A slot is a task's place in the batch. */
    static final class Run<T> {
        private final List<Task<T>> tasks;
        private final Context context;
        private final int stepConcurrency;
        private final boolean branch;
        /** Set once a task leaves the pipeline. */
        private final @Nullable Decision[] decisions;
        private final @Nullable String[] decidedBy;
        /** The latest success that had a detail. */
        private final @Nullable Decision[] details;

        private Run(List<Task<T>> tasks, Context context, int stepConcurrency, @Nullable Decision @Nullable [] soFar) {
            this.tasks = tasks;
            this.context = context;
            this.stepConcurrency = stepConcurrency;
            this.branch = soFar != null;
            this.decisions = soFar != null ? soFar.clone() : new Decision[tasks.size()];
            this.decidedBy = new String[tasks.size()];
            this.details = new Decision[tasks.size()];
        }

        Task<T> task(int slot) {
            return tasks.get(slot);
        }

        Context context() {
            return context;
        }

        /** The tasks in {@code slots}, in order. */
        List<Task<T>> tasks(List<Integer> slots) {
            return slots.stream().map(tasks::get).toList();
        }

        void applyDecision(int slot, String stepName, @Nullable Decision decision) {
            switch (decision) {
                case null -> throw new VardeException(
                    "Pipeline step '" + stepName + "' returned null for task " + tasks.get(slot).id());
                case Decision.Success s when s.detail() == null -> { }
                case Decision.Success s -> details[slot] = s;
                default -> decide(slot, stepName, decision);
            }
        }

        private void decide(int slot, @Nullable String stepName, Decision decision) {
            decisions[slot] = decision;
            decidedBy[slot] = stepName;
            if (stepName != null && !branch) {
                tasks.get(slot).recordOutcomeStep(stepName);
            }
        }

        private void fail(int slot, @Nullable String stepName, Throwable t) {
            decide(slot, stepName, Decision.retry(normalizeFailure(t)));
        }

        /** Runs {@code branches} at the same time and merges their decisions via {@link Decision#merge}. */
        void parallel(List<List<Node<T>>> branches) {
            List<Integer> slots = activeSlots();
            if (slots.isEmpty()) {
                return;
            }
            List<Run<T>> runs = branches.stream().map(_ -> new Run<>(tasks, context, stepConcurrency, decisions)).toList();
            InterruptedException interrupt = concurrently(IntStream.range(0, runs.size())
                .<Runnable>mapToObj(i -> () -> branches.get(i).forEach(node -> node.run(runs.get(i)))).toList());
            for (int slot : slots) {
                Decision merged = null;
                String step = null;
                Decision detail = null;
                for (Run<T> run : runs) {
                    Decision next = run.decisions[slot];
                    if (next == null) {
                        detail = detail != null ? detail : run.details[slot];
                    } else if (merged == null || !merged.equals(Decision.merge(merged, next))) {
                        merged = merged == null ? next : Decision.merge(merged, next);
                        step = run.decidedBy[slot];
                    }
                }
                if (merged != null) {
                    decide(slot, step, merged);
                } else if (interrupt != null) {
                    fail(slot, null, interrupt);
                } else if (detail != null) {
                    details[slot] = detail;
                }
            }
        }

        /**
         * Runs {@code step} for each active task, inside that task's scopes; a failure decides only that task. Up to
         * {@code limit} run at once, or the pipeline's own limit when it is 0.
         */
        void each(String stepName, int limit, SlotStep<T> step) {
            int atOnce = limit > 0 ? limit : stepConcurrency;
            List<Integer> slots = atOnce > 1 ? activeSlots() : List.of();
            if (slots.size() < 2) {
                IntStream.range(0, tasks.size()).forEach(slot -> runSlot(slot, stepName, step));
                return;
            }
            Semaphore permits = new Semaphore(atOnce);
            InterruptedException interrupt = concurrently(slots.stream().<Runnable>map(slot -> () -> {
                permits.acquireUninterruptibly();
                try {
                    runSlot(slot, stepName, step);
                } finally {
                    permits.release();
                }
            }).toList());
            if (interrupt != null) {
                failUndecided(slots, stepName, interrupt);
            }
        }

        private void runSlot(int slot, String stepName, SlotStep<T> step) {
            if (!active(slot)) {
                return;
            }
            Task<T> task = tasks.get(slot);
            try (VardeObserver.Scope taskScope = task.openScope(); VardeObserver.Scope stepScope = task.openStepScope(stepName)) {
                try {
                    TopicScope.call(task, () -> {
                        step.run(slot, task);
                        return true;
                    });
                } catch (Throwable t) {
                    stepScope.onError(t);
                    taskScope.onError(t);
                    throw t;
                }
            } catch (Throwable t) {
                fail(slot, stepName, t);
            }
        }

        /** Runs {@code step} once for all active tasks, if there are any; a failure decides all of them. */
        void bulk(String stepName, BulkStep step) {
            List<Integer> slots = activeSlots();
            if (slots.isEmpty()) {
                return;
            }
            try (VardeObserver.Scope stepScope = tasks.get(slots.getFirst()).openStepScope(stepName)) {
                try {
                    step.run(slots);
                } catch (Throwable t) {
                    stepScope.onError(t);
                    failUndecided(slots, stepName, t);
                }
            }
        }

        /** A decision under a wrong id would otherwise go unseen. One for a task that an earlier step has decided does no harm. */
        void requireOwnTasks(String stepName, Set<Long> ids) {
            Set<Long> unknown = new LinkedHashSet<>(ids);
            tasks.forEach(task -> unknown.remove(task.id()));
            if (!unknown.isEmpty()) {
                throw new VardeException(
                    "Pipeline step '" + stepName + "' returned decisions for tasks that are not in the batch: " + unknown);
            }
        }

        private void failUndecided(List<Integer> slots, String stepName, Throwable t) {
            slots.stream().filter(slot -> decisions[slot] == null).forEach(slot -> fail(slot, stepName, t));
        }

        private List<Integer> activeSlots() {
            return IntStream.range(0, tasks.size()).filter(this::active).boxed().toList();
        }

        private boolean active(int slot) {
            if (decisions[slot] == null) {
                if (Thread.currentThread().isInterrupted()) {
                    decisions[slot] = Decision.retry(new InterruptedException("Pipeline interrupted"));
                } else if (tasks.get(slot).isCancelRequested()) {
                    decisions[slot] = Decision.cancelled();
                }
            }
            return decisions[slot] == null;
        }

        private Map<Long, Decision> result() {
            Map<Long, Decision> result = new LinkedHashMap<>();
            for (int slot = 0; slot < tasks.size(); slot++) {
                Decision decision = decisions[slot] != null ? decisions[slot] : details[slot];
                result.put(tasks.get(slot).id(), Objects.requireNonNullElse(decision, Decision.success()));
            }
            return result;
        }
    }
}
