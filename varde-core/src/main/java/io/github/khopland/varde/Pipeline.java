package io.github.khopland.varde;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.jspecify.annotations.Nullable;

/**
 * The finished steps of a {@link PipelineHandler}, built by {@link Stage#finish}.
 *
 * <p>Steps run in order, each for every task that is still active, on the batch's own thread:
 * <ul>
 *   <li>A task leaves the pipeline when a step decides it. The other tasks carry on.</li>
 *   <li>An exception in a per-task step retries that task. An exception in a step shared by the batch
 *       ({@link Stage#fetchAll}, {@link Stage#batch}) retries every task still active. The topic's
 *       {@link RetryPolicy} classifies both, as for any other handler.</li>
 *   <li>A task whose cancellation was requested leaves before its next step.</li>
 *   <li>When the batch deadline or shutdown interrupts the thread, tasks already decided keep their
 *       decision and the rest retry.</li>
 * </ul>
 *
 * <p>A pipeline is a {@link BatchHandler}, so a test can run one without a database:
 * {@code Pipeline.of(new OrdersHandler(...)).handle(tasks)}.
 *
 * @param <T> payload type
 */
public final class Pipeline<T> implements BatchHandler<T> {

    /** One step, run for a whole batch. */
    @FunctionalInterface
    interface Node<T> {
        void run(Run<T> run);
    }

    /** One task's part of a step. */
    @FunctionalInterface
    interface TaskStep<T, S> {
        void run(int slot, Task<T> task, S value) throws Exception;
    }

    /** A step's work for the whole batch, given the slots of the tasks still active. */
    @FunctionalInterface
    interface BulkStep {
        void run(List<Integer> slots) throws Exception;
    }

    private final List<Node<T>> nodes;
    private final Set<Class<?>> requiredContexts;

    Pipeline(List<Node<T>> nodes, Set<Class<?>> requiredContexts) {
        this.nodes = nodes;
        this.requiredContexts = requiredContexts;
    }

    /** Builds the pipeline {@code handler} describes. */
    public static <T> Pipeline<T> of(PipelineHandler<T> handler) {
        Objects.requireNonNull(handler, "handler");
        return Objects.requireNonNull(handler.pipeline(new Stage<>(List.of(), Set.of())),
            () -> handler.getClass().getName() + ".pipeline(...) returned null");
    }

    /**
     * The {@link BatchContext} types the steps use. {@link Varde#start()} fails when one of them is not
     * registered for the topic.
     */
    public Set<Class<?>> requiredContexts() {
        return requiredContexts;
    }

    @Override
    public Map<Long, Decision> handle(List<Task<T>> batch) {
        Run<T> run = new Run<>(batch);
        for (Node<T> node : nodes) {
            node.run(run);
        }
        return run.result();
    }

    /** One batch on its way through the steps: each task's current value, and its decision once it has one. */
    static final class Run<T> {
        private final List<Task<T>> tasks;
        private final @Nullable Object[] values;
        private final @Nullable Decision[] decisions;

        private Run(List<Task<T>> batch) {
            this.tasks = List.copyOf(batch);
            this.values = new Object[tasks.size()];
            this.decisions = new Decision[tasks.size()];
            for (int slot = 0; slot < values.length; slot++) {
                values[slot] = tasks.get(slot).payload();
            }
        }

        Task<T> task(int slot) {
            return tasks.get(slot);
        }

        /** The steps before this one fixed the value's type at compile time. */
        @SuppressWarnings({"unchecked", "NullAway", "TypeParameterUnusedInFormals"})
        <S> S value(int slot) {
            return (S) values[slot];
        }

        void next(int slot, @Nullable Object value) {
            if (value == null) {
                throw new VardeException("Pipeline step returned null for task " + tasks.get(slot).id());
            }
            values[slot] = value;
        }

        void decide(int slot, @Nullable Decision decision) {
            if (decision == null) {
                throw new VardeException("Pipeline step returned no decision for task " + tasks.get(slot).id());
            }
            decisions[slot] = decision;
        }

        /** Runs {@code step} for each active task inside that task's scopes; a failure decides only that task. */
        <S> void each(TaskStep<T, S> step) {
            for (int slot = 0; slot < decisions.length; slot++) {
                if (!active(slot)) {
                    continue;
                }
                int current = slot;
                Task<T> task = tasks.get(slot);
                try {
                    inScope(task, () -> {
                        step.run(current, task, value(current));
                        return true;
                    });
                } catch (Throwable t) {
                    fail(slot, t);
                }
            }
        }

        /** Runs {@code step} once for all active tasks, if there are any; a failure decides all of them. */
        void bulk(BulkStep step) {
            List<Integer> slots = new ArrayList<>(decisions.length);
            for (int slot = 0; slot < decisions.length; slot++) {
                if (active(slot)) {
                    slots.add(slot);
                }
            }
            if (slots.isEmpty()) {
                return;
            }
            try {
                step.run(Collections.unmodifiableList(slots));
            } catch (Throwable t) {
                for (int slot : slots) {
                    if (decisions[slot] == null) {
                        fail(slot, t);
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

        private void fail(int slot, Throwable t) {
            if (t instanceof VirtualMachineError fatal && !(t instanceof StackOverflowError)) {
                throw fatal;
            }
            Throwable cause = t;
            if (t instanceof InterruptedException) {
                // Still set for the tasks and steps that follow, and for the engine
                Thread.currentThread().interrupt();
            } else if (Thread.currentThread().isInterrupted()) {
                // A client that reports an interrupt as its own exception; the engine looks for this type
                cause = new InterruptedException("Pipeline interrupted");
                cause.initCause(t);
            }
            decisions[slot] = Decision.retry(cause);
        }

        private Map<Long, Decision> result() {
            Map<Long, Decision> result = LinkedHashMap.newLinkedHashMap(decisions.length);
            for (int slot = 0; slot < decisions.length; slot++) {
                result.put(tasks.get(slot).id(), Objects.requireNonNull(decisions[slot], "undecided task"));
            }
            return result;
        }
    }

    /** Runs {@code body} with {@code task} as the current {@link TopicScope} and its observer scope open. */
    static <R> R inScope(Task<?> task, ScopedValue.CallableOp<R, Exception> body) throws Exception {
        try (VardeObserver.Scope scope = task.openScope()) {
            try {
                return TopicScope.call(task, body);
            } catch (Throwable t) {
                scope.onError(t);
                throw t;
            }
        }
    }
}
