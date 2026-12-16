package io.github.khopland.varde.steps;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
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

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;

import org.jspecify.annotations.Nullable;

/** Runtime step executor for {@link Pipeline} and {@link Pipeline.Fragment}. */
final class PipelineExecutor {

    private PipelineExecutor() {}

    static <T> Pipeline.Result execute(
        List<PipelineNode<T>> steps,
        List<Task<T>> tasks,
        SupplementStore store,
        @Nullable PipelineObserver observer
    ) throws Exception {
        return execute(steps, List.of(), List.of(), List.of(), tasks, store, observer);
    }

    static <T> Pipeline.Result execute(
        List<PipelineNode<T>> steps,
        List<BatchContextRegistration<?>> contextRegistrations,
        List<Task<T>> tasks,
        SupplementStore store,
        @Nullable PipelineObserver observer
    ) throws Exception {
        return execute(steps, contextRegistrations, List.of(), List.of(), tasks, store, observer);
    }

    static <T> Pipeline.Result execute(
        List<PipelineNode<T>> steps,
        List<BatchContextRegistration<?>> contextRegistrations,
        List<Pipeline.AfterEachHook<T>> afterEachHooks,
        List<Pipeline.FinallyStep<T>> finallySteps,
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
        List<Task<T>> immutableTasks = List.copyOf(tasks);
        if (immutableTasks.isEmpty()) {
            return new Pipeline.Result(Map.of(), store.unrestrictedBatchView());
        }
        if (contextRegistrations.isEmpty() && afterEachHooks.isEmpty() && finallySteps.isEmpty()) {
            Map<Long, Decision> decisions = runSequence(steps, immutableTasks, new Run(store, observer));
            return new Pipeline.Result(Collections.unmodifiableMap(decisions), store.unrestrictedBatchView());
        }

        String topic = immutableTasks.getFirst().topic();
        List<BatchContext> created = new ArrayList<>(contextRegistrations.size());
        try {
            for (BatchContextRegistration<?> reg : contextRegistrations) {
                BatchContext ctx = createAndBind(reg, topic, immutableTasks, store);
                created.add(ctx);
            }
            Map<Long, Decision> decisions = new LinkedHashMap<>(
                runSequence(steps, immutableTasks, new Run(store, observer)));
            for (BatchContext ctx : created) {
                try {
                    Map<Long, Decision> delta = ctx.apply(immutableTasks, Collections.unmodifiableMap(decisions));
                    if (delta != null && !delta.isEmpty()) {
                        for (Map.Entry<Long, Decision> entry : delta.entrySet()) {
                            Long taskId = entry.getKey();
                            Decision update = entry.getValue();
                            if (update != null && decisions.containsKey(taskId)) {
                                decisions.put(taskId, Decision.merge(decisions.get(taskId), update));
                            }
                        }
                    }
                } catch (Exception e) {
                    if (e instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                    Decision retry = Decision.retry(e);
                    for (Task<T> task : immutableTasks) {
                        if (decisions.get(task.id()) instanceof Decision.Success) {
                            decisions.put(task.id(), retry);
                        }
                    }
                }
            }
            runPostHooks(afterEachHooks, finallySteps, immutableTasks, decisions, store);
            return new Pipeline.Result(Collections.unmodifiableMap(decisions), store.unrestrictedBatchView());
        } finally {
            for (int i = created.size() - 1; i >= 0; i--) {
                try {
                    created.get(i).close();
                } catch (RuntimeException ignored) {
                    // Cleanup must not mask batch results or earlier exceptions
                }
            }
        }
    }

    private static <T> void runPostHooks(
        List<Pipeline.AfterEachHook<T>> afterEachHooks,
        List<Pipeline.FinallyStep<T>> finallySteps,
        List<Task<T>> tasks,
        Map<Long, Decision> decisions,
        SupplementStore store
    ) {
        for (Pipeline.AfterEachHook<T> hook : afterEachHooks) {
            for (Task<T> task : tasks) {
                Decision current = decisionFor(decisions, task);
                TaskSupplement view = store.unrestrictedTaskView(task.id());
                try (VardeObserver.Scope _ = task.openScope()) {
                    TopicScope.run(task, () -> hook.run(task, current, view));
                } catch (SupplementException e) {
                    throw e;
                } catch (Exception e) {
                    if (e instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                    decisions.put(task.id(), Decision.merge(current, Decision.retry(e)));
                }
            }
        }
        for (Pipeline.FinallyStep<T> step : finallySteps) {
            try {
                step.run(tasks, Collections.unmodifiableMap(decisions), store.unrestrictedBatchView());
            } catch (SupplementException e) {
                throw e;
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                Decision retry = Decision.retry(e);
                for (Task<T> task : tasks) {
                    decisions.put(task.id(), Decision.merge(decisionFor(decisions, task), retry));
                }
            }
        }
    }

    private static <C extends BatchContext> C createAndBind(
        BatchContextRegistration<C> reg,
        String topic,
        List<? extends Task<?>> tasks,
        SupplementStore store
    ) {
        C ctx = reg.create(topic, tasks);
        reg.bindInto(store, ctx);
        return ctx;
    }

    /** One run's shared state: the supplement store and who to report steps to. */
    private record Run(SupplementStore store, @Nullable PipelineObserver observer) {}

    /** Decisions for exactly the given tasks, in their order. */
    private static <T> Map<Long, Decision> run(PipelineNode<T> node, List<Task<T>> tasks, Run run)
        throws Exception {
        return switch (node) {
            case PipelineNode.Each<T> each -> observed(run, each.number(), each.contract().describe(each.step().stepName(), "each step"),
                PipelineObserver.Kind.EACH, each.mode(), tasks, () -> runEach(each, tasks, run.store()));
            case PipelineNode.Batch<T> batch -> observed(run, batch.number(), batch.contract().describe(batch.step().stepName(), "batch step"),
                PipelineObserver.Kind.BATCH, null, tasks, () -> runBatch(batch, tasks, run.store()));
            case PipelineNode.Sequence<T> sequence -> runSequence(sequence.steps(), tasks, run);
            case PipelineNode.Fork<T> fork -> runFork(fork.branches(), tasks, run);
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
        List<PipelineNode<T>> steps,
        List<Task<T>> tasks,
        Run run
    ) throws Exception {
        Map<Long, Decision> decisions = new LinkedHashMap<>();
        for (Task<T> task : tasks) {
            decisions.put(task.id(), Decision.success());
        }
        List<Task<T>> active = tasks;
        for (PipelineNode<T> step : steps) {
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
        List<PipelineNode<T>> branches,
        List<Task<T>> tasks,
        Run run
    ) throws Exception {
        List<Callable<Map<Long, Decision>>> calls = new ArrayList<>(branches.size());
        for (PipelineNode<T> branch : branches) {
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

    private static <T> Map<Long, Decision> runEach(PipelineNode.Each<T> each, List<Task<T>> tasks, SupplementStore store)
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

    private static <T> Decision applyEach(PipelineNode.Each<T> each, Task<T> task, SupplementStore store) {
        TaskSupplement view = store.restrictedTaskView(task.id(), each.readable(), each.writable(), each.cacheable());
        try (VardeObserver.Scope _ = task.openScope()) {
            Decision decision = TopicScope.call(task, () -> each.step().apply(task, view));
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

    private static <T> Map<Long, Decision> runBatch(PipelineNode.Batch<T> batch, List<Task<T>> tasks, SupplementStore store) {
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
