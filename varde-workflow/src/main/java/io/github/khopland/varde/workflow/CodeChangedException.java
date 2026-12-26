package io.github.khopland.varde.workflow;

import io.github.khopland.varde.Diagnostic;
import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * The method of a {@link Flow} makes other calls than the run has recorded. The message says which, and on which lines. The
 * run is {@link RunStatus#STUCK} until someone revives it.
 */
@Experimental
public final class CodeChangedException extends CheckpointException {

    private final String step;

    CodeChangedException(String step, String message) {
        super(message);
        this.step = step;
    }

    CodeChangedException(String step, Diagnostic diagnostic) {
        super(diagnostic);
        this.step = step;
    }

    /** The path of the step that the run has recorded and the code does not do there. */
    public String step() {
        return step;
    }
}
