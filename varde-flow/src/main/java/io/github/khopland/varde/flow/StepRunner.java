package io.github.khopland.varde.flow;

import org.jspecify.annotations.Nullable;

/** Runs or replays one step; implemented by {@link CheckpointSession} and {@link FlowContext}, used by {@link StepProxy}. */
interface StepRunner {

    /**
     * Runs or replays the next step.
     *
     * @param declared what is known about the result type
     * @param isVoid   true for a step without a result
     */
    @Nullable Object runStep(String name, CheckpointValues.Declared declared, boolean isVoid, StepBody body)
        throws Exception;

    /** How {@code use} is spelled in messages ({@code "cp.use"} or {@code "flow.use"}). */
    String useName();

    /** A step's work, given the step's idempotency key. */
    @FunctionalInterface
    interface StepBody {
        @Nullable Object run(String idempotencyKey) throws Exception;
    }
}
