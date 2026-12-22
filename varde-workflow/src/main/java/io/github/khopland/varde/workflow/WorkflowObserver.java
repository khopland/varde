package io.github.khopland.varde.workflow;

import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;

/** Hears about activations, which are the times that a run executes, and about the steps in them. */
public interface WorkflowObserver {

    WorkflowObserver NOOP = new WorkflowObserver() {};

    Scope NOOP_SCOPE = () -> {};

    enum ActivationOutcome {
        COMPLETED,
        /** The run waits for a signal, a timer or a child. */
        PARKED,
        RETRIED, FAILED, CANCELLED, STUCK, COMPENSATION_FAILED, CONTINUED_AS_NEW,
        /** Someone else changed the run in the meantime, so the activation starts over. */
        FENCE_LOST,
        /** There was nothing to do. */
        SKIPPED
    }

    enum StepOutcome {
        SUCCEEDED,
        /** An earlier activation did it. */
        SKIPPED,
        FAILED
    }

    interface Scope extends AutoCloseable {
        default void onError(Throwable error) {}

        @Override
        void close();
    }

    /** Opens a scope on the thread of the activation. {@code activation} grows with each one of a run. */
    default Scope openActivationScope(String workflow, UUID runId, long activation) {
        return NOOP_SCOPE;
    }

    default void onActivationCompleted(
        String workflow, UUID runId, long activation, ActivationOutcome outcome, long durationNanos
    ) {}

    /** Opens a scope on the thread of the step. */
    default Scope openStepScope(String workflow, UUID runId, String stepName) {
        return NOOP_SCOPE;
    }

    default void onStepCompleted(String workflow, UUID runId, String stepName, StepOutcome outcome, long durationNanos) {}

    static WorkflowObserver composite(List<WorkflowObserver> observers) {
        return observers.stream().filter(observer -> !observer.equals(NOOP)).reduce(PairOfObservers::new).orElse(NOOP);
    }
}

/** Passes everything on to both. When one throws, the other still gets its turn. */
record PairOfObservers(WorkflowObserver first, WorkflowObserver second) implements WorkflowObserver {

    private record Pair(Scope first, Scope second) implements Scope {
        @Override
        public void onError(Throwable error) {
            try {
                second.onError(error);
            } finally {
                first.onError(error);
            }
        }

        @Override
        public void close() {
            try (first) {
                second.close();
            }
        }
    }

    private Scope open(Function<WorkflowObserver, Scope> opener) {
        Scope opened = opener.apply(first);
        try {
            return new Pair(opened, opener.apply(second));
        } catch (Throwable t) {
            opened.close();
            throw t;
        }
    }

    private void both(Consumer<WorkflowObserver> action) {
        try {
            action.accept(first);
        } finally {
            action.accept(second);
        }
    }

    @Override
    public Scope openActivationScope(String workflow, UUID runId, long activation) {
        return open(o -> o.openActivationScope(workflow, runId, activation));
    }

    @Override
    public void onActivationCompleted(String workflow, UUID runId, long activation, ActivationOutcome outcome, long nanos) {
        both(o -> o.onActivationCompleted(workflow, runId, activation, outcome, nanos));
    }

    @Override
    public Scope openStepScope(String workflow, UUID runId, String stepName) {
        return open(o -> o.openStepScope(workflow, runId, stepName));
    }

    @Override
    public void onStepCompleted(String workflow, UUID runId, String stepName, StepOutcome outcome, long nanos) {
        both(o -> o.onStepCompleted(workflow, runId, stepName, outcome, nanos));
    }
}
