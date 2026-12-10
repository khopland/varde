package io.github.khopland.varde.steps;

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
import java.util.function.Consumer;

import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.VardeException;

/**
 * Sub-steps that work through one claimed batch together, built into a {@link BatchHandler}:
 *
 * <pre>{@code
 * Pipeline<Order> pipeline = Pipeline.<Order>builder()
 *     .withBatch(FETCH_CUSTOMERS)          // one fetch for the batch, kept in the supplement
 *     .withEach(VALIDATE)                  // per task; a task it stops skips what follows
 *     .parallel(p -> p
 *         .withEach(SCORE)                 // branches run at the same time
 *         .withEach(ENRICH))
 *     .build();
 *
 * builder.topicBatch(ORDERS, options, pipeline);
 * }</pre>
 *
 * <p>Steps run in the order they were added. Each step gets the tasks still active: those every
 * step before it let through with {@link Decision#success()}. Any other decision stops a task
 * and becomes its outcome. The branches of {@link Builder#parallel} all get the same tasks and
 * run at the same time; a task's decisions from the branches are merged with
 * {@link Decision#merge}, so the most severe wins. All steps of one batch share one
 * {@link Supplement}.
 *
 * <p>A pipeline holds no state of its own between batches and nothing is checkpointed: a task
 * that is retried runs every step again. Use {@link #run} to test a pipeline, or one step, with
 * no database.
 *
 * @param <T> payload type
 */
public final class Pipeline<T> implements BatchHandler<T> {

    private final List<Node<T>> steps;

    private Pipeline(List<Node<T>> steps) {
        this.steps = List.copyOf(steps);
    }

    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    /** Runs the pipeline over the batch; what {@link #run} decides, for the engine. */
    @Override
    public Map<Long, Decision> handle(List<Task<T>> batch) throws Exception {
        return run(batch).decisions();
    }

    /** Runs the pipeline over these tasks with a new, empty supplement. */
    public Result run(List<Task<T>> tasks) throws Exception {
        return run(tasks, new Supplement());
    }

    /**
     * Runs the pipeline over these tasks with this supplement, for a test that starts from what
     * earlier steps would have put there.
     */
    public Result run(List<Task<T>> tasks, Supplement supplement) throws Exception {
        Objects.requireNonNull(tasks, "tasks");
        Objects.requireNonNull(supplement, "supplement");
        Set<Long> ids = new HashSet<>();
        for (Task<T> task : tasks) {
            if (!ids.add(Objects.requireNonNull(task, "task").id())) {
                throw new IllegalArgumentException("Task " + task.id() + " is in the batch twice");
            }
        }
        Map<Long, Decision> decisions = runSequence(steps, List.copyOf(tasks), supplement);
        return new Result(Collections.unmodifiableMap(decisions), supplement);
    }

    /**
     * What a run decided, by {@link Task#id()} in batch order, and the supplement its steps
     * filled.
     */
    public record Result(Map<Long, Decision> decisions, Supplement supplement) {

        /** The decision for this task. */
        public Decision decision(Task<?> task) {
            Decision decision = decisions.get(task.id());
            if (decision == null) {
                throw new IllegalArgumentException("Task " + task.id() + " was not in the run");
            }
            return decision;
        }
    }

    // -- builders -------------------------------------------------------------------------------

    /** Adds steps one after another; see {@link Pipeline}. */
    public static final class Builder<T> {

        private final List<Node<T>> steps = new ArrayList<>();

        private Builder() {}

        /** Adds a per-task step; tasks go through it in parallel. */
        public Builder<T> withEach(EachStep<T> step) {
            return withEach(Mode.PARALLEL, step);
        }

        /** Adds a per-task step that goes through the tasks this way. */
        public Builder<T> withEach(Mode mode, EachStep<T> step) {
            steps.add(new Each<>(Objects.requireNonNull(mode, "mode"), Objects.requireNonNull(step, "step")));
            return this;
        }

        /** Adds a step that gets all active tasks at once. */
        public Builder<T> withBatch(BatchStep<T> step) {
            steps.add(new Batch<>(Objects.requireNonNull(step, "step")));
            return this;
        }

        /** Adds every step of another pipeline here, to share a run of steps between topics. */
        public Builder<T> withPipeline(Pipeline<T> pipeline) {
            steps.add(new Sequence<>(Objects.requireNonNull(pipeline, "pipeline").steps));
            return this;
        }

        /**
         * Adds branches that run at the same time over the same tasks; the steps after this one
         * wait for all of them. Each step added to the group is a branch of its own; use
         * {@link Parallel#branch} for a branch of several steps.
         */
        public Builder<T> parallel(Consumer<Parallel<T>> branches) {
            Objects.requireNonNull(branches, "branches");
            Parallel<T> group = new Parallel<>();
            branches.accept(group);
            if (group.branches.isEmpty()) {
                throw new IllegalStateException("parallel(...) must add at least one branch");
            }
            steps.add(new Fork<>(List.copyOf(group.branches)));
            return this;
        }

        public Pipeline<T> build() {
            if (steps.isEmpty()) {
                throw new IllegalStateException("A pipeline needs at least one step");
            }
            return new Pipeline<>(steps);
        }
    }

    /** The branches of {@link Builder#parallel}: each step added here is a branch. */
    public static final class Parallel<T> {

        private final List<Node<T>> branches = new ArrayList<>();

        private Parallel() {}

        public Parallel<T> withEach(EachStep<T> step) {
            return withEach(Mode.PARALLEL, step);
        }

        public Parallel<T> withEach(Mode mode, EachStep<T> step) {
            branches.add(new Each<>(Objects.requireNonNull(mode, "mode"), Objects.requireNonNull(step, "step")));
            return this;
        }

        public Parallel<T> withBatch(BatchStep<T> step) {
            branches.add(new Batch<>(Objects.requireNonNull(step, "step")));
            return this;
        }

        /** A branch made of another pipeline's steps. */
        public Parallel<T> withPipeline(Pipeline<T> pipeline) {
            branches.add(new Sequence<>(Objects.requireNonNull(pipeline, "pipeline").steps));
            return this;
        }

        /** A branch of several steps, one after another. */
        public Parallel<T> branch(Consumer<Builder<T>> steps) {
            Objects.requireNonNull(steps, "steps");
            Builder<T> builder = new Builder<>();
            steps.accept(builder);
            return withPipeline(builder.build());
        }
    }

    // -- execution ------------------------------------------------------------------------------

    private sealed interface Node<T> permits Each, Batch, Sequence, Fork {}

    private record Each<T>(Mode mode, EachStep<T> step) implements Node<T> {}

    private record Batch<T>(BatchStep<T> step) implements Node<T> {}

    private record Sequence<T>(List<Node<T>> steps) implements Node<T> {}

    private record Fork<T>(List<Node<T>> branches) implements Node<T> {}

    /** Decisions for exactly the given tasks, in their order. */
    private static <T> Map<Long, Decision> run(Node<T> node, List<Task<T>> tasks, Supplement supplement) throws Exception {
        return switch (node) {
            case Each<T> each -> runEach(each, tasks, supplement);
            case Batch<T> batch -> runBatch(batch.step(), tasks, supplement);
            case Sequence<T> sequence -> runSequence(sequence.steps(), tasks, supplement);
            case Fork<T> fork -> runFork(fork.branches(), tasks, supplement);
        };
    }

    private static <T> Map<Long, Decision> runSequence(List<Node<T>> steps, List<Task<T>> tasks, Supplement supplement)
        throws Exception {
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
            Map<Long, Decision> next = run(step, active, supplement);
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

    private static <T> Map<Long, Decision> runFork(List<Node<T>> branches, List<Task<T>> tasks, Supplement supplement)
        throws Exception {
        List<Callable<Map<Long, Decision>>> calls = new ArrayList<>(branches.size());
        for (Node<T> branch : branches) {
            calls.add(() -> run(branch, tasks, supplement));
        }
        List<Map<Long, Decision>> results = concurrently(calls);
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

    private static <T> Map<Long, Decision> runEach(Each<T> each, List<Task<T>> tasks, Supplement supplement)
        throws Exception {
        Map<Long, Decision> decisions = new LinkedHashMap<>();
        if (each.mode() == Mode.SEQUENTIAL || tasks.size() == 1) {
            for (Task<T> task : tasks) {
                decisions.put(task.id(), applyEach(each.step(), task, supplement));
            }
            return decisions;
        }
        List<Callable<Decision>> calls = new ArrayList<>(tasks.size());
        for (Task<T> task : tasks) {
            calls.add(() -> applyEach(each.step(), task, supplement));
        }
        List<Decision> results = concurrently(calls);
        for (int i = 0; i < tasks.size(); i++) {
            decisions.put(tasks.get(i).id(), results.get(i));
        }
        return decisions;
    }

    private static <T> Decision applyEach(EachStep<T> step, Task<T> task, Supplement supplement) {
        try {
            Decision decision = step.apply(task, supplement);
            if (decision == null) {
                return Decision.retry(new VardeException("Step returned no decision for task " + task.id()));
            }
            return decision;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Decision.retry(e);
        } catch (Exception e) {
            return Decision.retry(e);
        }
    }

    private static <T> Map<Long, Decision> runBatch(BatchStep<T> step, List<Task<T>> tasks, Supplement supplement) {
        Map<Long, Decision> decisions = new LinkedHashMap<>();
        Map<Long, Decision> returned;
        try {
            returned = step.apply(Collections.unmodifiableList(tasks), supplement);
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
     * Runs each call on a virtual thread of its own and returns the results in order. The calls
     * catch their own exceptions, so only an {@link Error} comes out of one; it is thrown once
     * every call has ended.
     */
    private static <R> List<R> concurrently(List<Callable<R>> calls) throws Exception {
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<R>> futures = new ArrayList<>(calls.size());
            for (Callable<R> call : calls) {
                futures.add(executor.submit(call));
            }
            List<R> results = new ArrayList<>(calls.size());
            try {
                for (Future<R> future : futures) {
                    results.add(future.get());
                }
            } catch (InterruptedException e) {
                executor.shutdownNow();
                throw e;
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof Error error) {
                    throw error;
                }
                throw cause instanceof Exception ex ? ex : e;
            }
            return results;
        }
    }
}
