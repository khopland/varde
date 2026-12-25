package io.github.khopland.varde.workflow;

import io.github.khopland.varde.VardeException;
import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * A step of a {@link Flow} has failed for the last time, or a child did not complete. The run has recorded this, so the
 * method gets it here again each time it runs. It has no cause for that reason: {@link #error} says what went wrong.
 */
@Experimental
public class StepFailedException extends VardeException {

    private final String step;
    private final WorkflowError error;
    /** The journal entry that says so. */
    private final String entry;

    StepFailedException(String step, String entry, WorkflowError error) {
        super("Step '" + step + "' failed: " + error);
        this.step = step;
        this.entry = entry;
        this.error = error;
    }

    /** The path of the step. */
    public String step() {
        return step;
    }

    public WorkflowError error() {
        return error;
    }

    final String entry() {
        return entry;
    }
}
