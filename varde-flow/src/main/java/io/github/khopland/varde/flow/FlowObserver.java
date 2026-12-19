package io.github.khopland.varde.flow;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Lifecycle hook for observing workflow activations and steps without coupling {@code varde-flow}
 * to any metrics or tracing library. Register on {@link VardeFlows.Builder#observer(FlowObserver)}.
 */
public interface FlowObserver {

    /** No-op observer used when none is configured. */
    FlowObserver NOOP = new FlowObserver() {};

    /** No-op scope returned by default from {@link #openActivationScope} and {@link #openStepScope}. */
    Scope NOOP_SCOPE = () -> {};

    /** Outcome of a single workflow activation. */
    enum ActivationOutcome {
        /** The run finished with {@link RunStatus#COMPLETED}. */
        COMPLETED,
        /** The run parked waiting on a timer, signal, or child workflow. */
        PARKED,
        /** The activation failed and was scheduled for retry. */
        RETRIED,
        /** The run finished with {@link RunStatus#FAILED}. */
        FAILED,
        /** The run finished with {@link RunStatus#CANCELLED}. */
        CANCELLED,
        /** The run hit a checkpoint/non-determinism error and became {@link RunStatus#STUCK}. */
        STUCK,
        /** Compensation exhausted retries and the run became {@link RunStatus#COMPENSATION_FAILED}. */
        COMPENSATION_FAILED,
        /** The run restarted with a fresh journal via {@link Flow#continueAsNew}. */
        CONTINUED_AS_NEW,
        /** A newer activation superseded this one (fence lost). */
        FENCE_LOST,
        /** The run was already terminal or missing when the driver task ran. */
        SKIPPED
    }

    /** Outcome of a single workflow step inside an activation. */
    enum StepOutcome {
        /** The step body executed and its result was recorded. */
        SUCCEEDED,
        /** The step result was replayed from the journal without re-running the body. */
        REPLAYED,
        /** The step body failed (or replayed a recorded catchable failure). */
        FAILED
    }

    /** Active observation scope around one activation or step execution. */
    interface Scope extends AutoCloseable {

        /** Called before {@link #close()} if execution throws an exception. */
        default void onError(Throwable error) {}

        @Override
        void close();
    }

    /**
     * Opens a scope wrapping a single workflow activation. Implementations may start a tracing span
     * or bind thread-local context, and must restore it in {@link Scope#close()}.
     */
    default Scope openActivationScope(String workflow, UUID runId, long activation) {
        return NOOP_SCOPE;
    }

    /**
     * Called when a workflow activation finishes.
     *
     * @param workflow      workflow name
     * @param runId         run identifier
     * @param activation    monotonic activation number (0 if skipped before activation)
     * @param outcome       how the activation ended
     * @param durationNanos wall-clock duration of the activation in nanoseconds
     */
    default void onActivationCompleted(
        String workflow,
        UUID runId,
        long activation,
        ActivationOutcome outcome,
        long durationNanos
    ) {}

    /**
     * Opens a scope wrapping a live workflow step execution (not called for journal replays).
     */
    default Scope openStepScope(String workflow, UUID runId, String stepName) {
        return NOOP_SCOPE;
    }

    /**
     * Called when a workflow step finishes (either executed live or replayed from the journal).
     *
     * @param workflow      workflow name
     * @param runId         run identifier
     * @param stepName      step name
     * @param outcome       whether the step succeeded, replayed, or failed
     * @param durationNanos wall-clock duration in nanoseconds (0 for replays)
     */
    default void onStepCompleted(
        String workflow,
        UUID runId,
        String stepName,
        StepOutcome outcome,
        long durationNanos
    ) {}

    /** Combines several observers into one; scopes open in order and close in reverse order. */
    static FlowObserver composite(List<FlowObserver> observers) {
        Objects.requireNonNull(observers, "observers");
        List<FlowObserver> copy = observers.stream().filter(o -> o != NOOP).toList();
        if (copy.isEmpty()) {
            return NOOP;
        }
        if (copy.size() == 1) {
            return copy.getFirst();
        }
        return new CompositeFlowObserver(copy);
    }
}

final class CompositeFlowObserver implements FlowObserver {

    private final List<FlowObserver> observers;

    CompositeFlowObserver(List<FlowObserver> observers) {
        this.observers = List.copyOf(observers);
    }

    @Override
    public Scope openActivationScope(String workflow, UUID runId, long activation) {
        return openAll(o -> o.openActivationScope(workflow, runId, activation));
    }

    @Override
    public void onActivationCompleted(
        String workflow,
        UUID runId,
        long activation,
        ActivationOutcome outcome,
        long durationNanos
    ) {
        for (FlowObserver observer : observers) {
            observer.onActivationCompleted(workflow, runId, activation, outcome, durationNanos);
        }
    }

    @Override
    public Scope openStepScope(String workflow, UUID runId, String stepName) {
        return openAll(o -> o.openStepScope(workflow, runId, stepName));
    }

    @Override
    public void onStepCompleted(
        String workflow,
        UUID runId,
        String stepName,
        StepOutcome outcome,
        long durationNanos
    ) {
        for (FlowObserver observer : observers) {
            observer.onStepCompleted(workflow, runId, stepName, outcome, durationNanos);
        }
    }

    private Scope openAll(java.util.function.Function<FlowObserver, Scope> opener) {
        Scope[] scopes = new Scope[observers.size()];
        int opened = 0;
        try {
            for (int i = 0; i < observers.size(); i++) {
                scopes[i] = opener.apply(observers.get(i));
                opened++;
            }
        } catch (Throwable t) {
            for (int i = opened - 1; i >= 0; i--) {
                try {
                    scopes[i].close();
                } catch (Throwable suppressed) {
                    t.addSuppressed(suppressed);
                }
            }
            throw t;
        }
        return new Scope() {
            @Override
            public void onError(Throwable error) {
                for (int i = scopes.length - 1; i >= 0; i--) {
                    scopes[i].onError(error);
                }
            }

            @Override
            public void close() {
                Throwable first = null;
                for (int i = scopes.length - 1; i >= 0; i--) {
                    try {
                        scopes[i].close();
                    } catch (Throwable t) {
                        if (first == null) {
                            first = t;
                        } else {
                            first.addSuppressed(t);
                        }
                    }
                }
                if (first instanceof RuntimeException re) {
                    throw re;
                }
                if (first instanceof Error err) {
                    throw err;
                }
            }
        };
    }
}
