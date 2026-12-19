package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Control-flow decision returned by {@code with}, {@code withBatch}, {@code onTimeout}, or {@code onError} steps.
 */
public sealed interface WorkflowDecision {

    /** Continue to the next step in the workflow. */
    static WorkflowDecision continueWorkflow() {
        return Continue.INSTANCE;
    }

    /** Finish the workflow immediately with {@code output} (ignoring remaining steps). */
    static WorkflowDecision complete(@Nullable Object output) {
        return new Complete(output);
    }

    /** Fail the workflow immediately with {@code reason}, running any registered compensations. */
    static WorkflowDecision fail(String reason) {
        return new Fail(new WorkflowError("WorkflowFailure", Objects.requireNonNull(reason, "reason"), null));
    }

    /** Fail the workflow immediately with {@code cause}, running any registered compensations. */
    static WorkflowDecision fail(Throwable cause) {
        return new Fail(WorkflowError.of(Objects.requireNonNull(cause, "cause")));
    }

    /** Retry this step after {@code delay}. */
    static WorkflowDecision retryAfter(Duration delay, @Nullable String reason) {
        return new RetryAfter(Objects.requireNonNull(delay, "delay"), reason);
    }

    /** Restart the workflow in a fresh generation with {@code nextInput}. */
    static WorkflowDecision continueAsNew(@Nullable Object nextInput) {
        return new ContinueAsNew(nextInput);
    }

    enum Continue implements WorkflowDecision {
        INSTANCE
    }

    record Complete(@Nullable Object output) implements WorkflowDecision {}

    record Fail(WorkflowError error) implements WorkflowDecision {
        public Fail {
            Objects.requireNonNull(error, "error");
        }
    }

    record RetryAfter(Duration delay, @Nullable String reason) implements WorkflowDecision {
        public RetryAfter {
            Objects.requireNonNull(delay, "delay");
            if (delay.isNegative()) {
                throw new IllegalArgumentException("delay must not be negative");
            }
        }
    }

    record ContinueAsNew(@Nullable Object nextInput) implements WorkflowDecision {}
}
