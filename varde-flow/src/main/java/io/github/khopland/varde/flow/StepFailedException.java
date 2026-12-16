package io.github.khopland.varde.flow;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Thrown by a {@link StepOptions#catchable() catchable} workflow step when it fails terminally, and
 * rethrown with the recorded {@link FlowError} on subsequent replays so {@code catch (StepFailedException)}
 * in workflow code is 100% deterministic.
 */
public final class StepFailedException extends Exception {

    private final String stepName;
    private final FlowError error;

    StepFailedException(String stepName, FlowError error, @Nullable Throwable cause) {
        super("Step '" + stepName + "' failed: " + error, cause);
        this.stepName = Objects.requireNonNull(stepName, "stepName");
        this.error = Objects.requireNonNull(error, "error");
    }

    StepFailedException(String stepName, FlowError error) {
        this(stepName, error, null);
    }

    public String stepName() {
        return stepName;
    }

    public FlowError error() {
        return error;
    }
}
