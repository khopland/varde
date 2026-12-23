package io.github.khopland.varde.workflow;

import java.time.Duration;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** How a run goes on after a step that decides. */
@Experimental
public sealed interface WorkflowDecision {

    static WorkflowDecision continueWorkflow() {
        return Continue.INSTANCE;
    }

    /** Ends the run with this output. */
    static WorkflowDecision complete(@Nullable Object output) {
        return new Complete(output);
    }

    /** Undoes the steps with a compensation, then fails the run. */
    static WorkflowDecision fail(String reason) {
        return new Fail(new WorkflowError("WorkflowFailure", reason, null));
    }

    static WorkflowDecision fail(Throwable cause) {
        return new Fail(WorkflowError.of(cause));
    }

    /** Runs the step again after a delay. */
    static WorkflowDecision retryAfter(Duration delay, @Nullable String reason) {
        return new RetryAfter(Checks.notNegative(delay, "delay"), reason);
    }

    /** Starts the run over with new input and an empty journal. */
    static WorkflowDecision continueAsNew(@Nullable Object nextInput) {
        return new ContinueAsNew(nextInput);
    }

    enum Continue implements WorkflowDecision {
        INSTANCE
    }

    record Complete(@Nullable Object output) implements WorkflowDecision {}

    record Fail(WorkflowError error) implements WorkflowDecision {}

    record RetryAfter(Duration delay, @Nullable String reason) implements WorkflowDecision {}

    record ContinueAsNew(@Nullable Object nextInput) implements WorkflowDecision {}
}
