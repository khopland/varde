package io.github.khopland.varde.workflow;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

/**
 * Lifecycle hook for observing workflow activations and steps without coupling {@code varde-workflow}
 * to any metrics or tracing library. Register on {@link VardeWorkflows.Builder#observer(WorkflowObserver)}.
 */
public interface WorkflowObserver {

    WorkflowObserver NOOP = new WorkflowObserver() {};

    Scope NOOP_SCOPE = () -> {};

    enum ActivationOutcome {
        COMPLETED,
        PARKED,
        RETRIED,
        FAILED,
        CANCELLED,
        STUCK,
        COMPENSATION_FAILED,
        CONTINUED_AS_NEW,
        FENCE_LOST,
        SKIPPED
    }

    enum StepOutcome {
        SUCCEEDED,
        SKIPPED,
        FAILED
    }

    interface Scope extends AutoCloseable {
        default void onError(Throwable error) {}

        @Override
        void close();
    }

    default Scope openActivationScope(String workflow, UUID runId, long activation) {
        return NOOP_SCOPE;
    }

    default void onActivationCompleted(
        String workflow,
        UUID runId,
        long activation,
        ActivationOutcome outcome,
        long durationNanos
    ) {}

    default Scope openStepScope(String workflow, UUID runId, String stepName) {
        return NOOP_SCOPE;
    }

    default void onStepCompleted(
        String workflow,
        UUID runId,
        String stepName,
        StepOutcome outcome,
        long durationNanos
    ) {}

    static WorkflowObserver composite(List<WorkflowObserver> observers) {
        Objects.requireNonNull(observers, "observers");
        List<WorkflowObserver> copy = observers.stream().filter(o -> o != NOOP).toList();
        if (copy.isEmpty()) {
            return NOOP;
        }
        if (copy.size() == 1) {
            return copy.getFirst();
        }
        return new CompositeWorkflowObserver(copy);
    }
}

final class CompositeWorkflowObserver implements WorkflowObserver {

    private final List<WorkflowObserver> observers;

    CompositeWorkflowObserver(List<WorkflowObserver> observers) {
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
        for (WorkflowObserver observer : observers) {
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
        for (WorkflowObserver observer : observers) {
            observer.onStepCompleted(workflow, runId, stepName, outcome, durationNanos);
        }
    }

    private Scope openAll(Function<WorkflowObserver, Scope> opener) {
        List<Scope> opened = new ArrayList<>(observers.size());
        try {
            for (WorkflowObserver observer : observers) {
                Scope s = opener.apply(observer);
                if (!s.equals(NOOP_SCOPE)) {
                    opened.add(s);
                }
            }
        } catch (Throwable t) {
            for (int i = opened.size() - 1; i >= 0; i--) {
                try {
                    opened.get(i).close();
                } catch (Throwable suppressed) {
                    t.addSuppressed(suppressed);
                }
            }
            throw t;
        }
        if (opened.isEmpty()) {
            return NOOP_SCOPE;
        }
        if (opened.size() == 1) {
            return opened.getFirst();
        }
        return new Scope() {
            @Override
            public void onError(Throwable error) {
                for (int i = opened.size() - 1; i >= 0; i--) {
                    opened.get(i).onError(error);
                }
            }

            @Override
            public void close() {
                Throwable first = null;
                for (int i = opened.size() - 1; i >= 0; i--) {
                    try {
                        opened.get(i).close();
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
                if (first instanceof Error e) {
                    throw e;
                }
            }
        };
    }
}
