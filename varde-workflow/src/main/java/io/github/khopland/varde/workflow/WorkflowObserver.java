package io.github.khopland.varde.workflow;

import java.util.List;
import java.util.UUID;

import io.github.khopland.varde.engine.EngineSupport;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Hears about activations, which are the times that a run executes, and about the steps in them. What it throws is logged at
 * debug level and otherwise ignored.
 */
@Experimental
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

    /** Combines several observers into one. One that throws does not stop the others. */
    static WorkflowObserver composite(List<WorkflowObserver> observers) {
        return observers.stream().filter(observer -> !observer.equals(NOOP)).<WorkflowObserver>map(QuietWorkflowObserver::new)
            .reduce(PairOfObservers::new).orElse(NOOP);
    }
}

/** Passes everything on to both, neither of which throws. */
record PairOfObservers(WorkflowObserver first, WorkflowObserver second) implements WorkflowObserver {

    private record Pair(Scope first, Scope second) implements Scope {
        @Override
        public void onError(Throwable error) {
            second.onError(error);
            first.onError(error);
        }

        @Override
        public void close() {
            second.close();
            first.close();
        }
    }

    @Override
    public Scope openActivationScope(String workflow, UUID runId, long activation) {
        Scope outer = first.openActivationScope(workflow, runId, activation);
        return new Pair(outer, second.openActivationScope(workflow, runId, activation));
    }

    @Override
    public void onActivationCompleted(String workflow, UUID runId, long activation, ActivationOutcome outcome, long nanos) {
        first.onActivationCompleted(workflow, runId, activation, outcome, nanos);
        second.onActivationCompleted(workflow, runId, activation, outcome, nanos);
    }

    @Override
    public Scope openStepScope(String workflow, UUID runId, String stepName) {
        Scope outer = first.openStepScope(workflow, runId, stepName);
        return new Pair(outer, second.openStepScope(workflow, runId, stepName));
    }

    @Override
    public void onStepCompleted(String workflow, UUID runId, String stepName, StepOutcome outcome, long nanos) {
        first.onStepCompleted(workflow, runId, stepName, outcome, nanos);
        second.onStepCompleted(workflow, runId, stepName, outcome, nanos);
    }
}

/** An observer that fails neither what it observes nor the other observers. */
record QuietWorkflowObserver(WorkflowObserver observer) implements WorkflowObserver {

    private record Quiet(Scope scope) implements Scope {
        @Override
        public void onError(Throwable error) {
            EngineSupport.observe(() -> scope.onError(error));
        }

        @Override
        public void close() {
            EngineSupport.observe(scope::close);
        }
    }

    @Override
    public Scope openActivationScope(String workflow, UUID runId, long activation) {
        return new Quiet(EngineSupport.observed(NOOP_SCOPE, () -> observer.openActivationScope(workflow, runId, activation)));
    }

    @Override
    public void onActivationCompleted(String workflow, UUID runId, long activation, ActivationOutcome outcome, long nanos) {
        EngineSupport.observe(() -> observer.onActivationCompleted(workflow, runId, activation, outcome, nanos));
    }

    @Override
    public Scope openStepScope(String workflow, UUID runId, String stepName) {
        return new Quiet(EngineSupport.observed(NOOP_SCOPE, () -> observer.openStepScope(workflow, runId, stepName)));
    }

    @Override
    public void onStepCompleted(String workflow, UUID runId, String stepName, StepOutcome outcome, long nanos) {
        EngineSupport.observe(() -> observer.onStepCompleted(workflow, runId, stepName, outcome, nanos));
    }
}
