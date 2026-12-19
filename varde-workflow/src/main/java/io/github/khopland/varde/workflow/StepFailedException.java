package io.github.khopland.varde.workflow;

import java.util.Objects;

import io.github.khopland.varde.VardeException;

/**
 * Represents the terminal failure of a step with {@code catchable} / {@code onError} handling.
 */
public final class StepFailedException extends VardeException {

    private final String stepPath;
    private final WorkflowError error;

    public StepFailedException(String stepPath, WorkflowError error) {
        super("Step '" + Objects.requireNonNull(stepPath, "stepPath") + "' failed: " + Objects.requireNonNull(error, "error"));
        this.stepPath = stepPath;
        this.error = error;
    }

    public String stepPath() {
        return stepPath;
    }

    public WorkflowError error() {
        return error;
    }
}
