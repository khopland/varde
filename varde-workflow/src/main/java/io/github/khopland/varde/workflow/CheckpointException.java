package io.github.khopland.varde.workflow;

import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.VardeException;
import java.util.Objects;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * What is in a run's journal cannot be stored, read or followed by the code. The run is {@link RunStatus#STUCK} until someone
 * revives it.
 */
@Experimental
public sealed class CheckpointException extends VardeException permits CodeChangedException {

    private final @Nullable Diagnostic diagnostic;

    public CheckpointException(String message) {
        super(message);
        this.diagnostic = null;
    }

    public CheckpointException(String message, @Nullable Throwable cause) {
        super(message, cause);
        this.diagnostic = null;
    }

    public CheckpointException(Diagnostic diagnostic) {
        this(diagnostic, null);
    }

    public CheckpointException(Diagnostic diagnostic, @Nullable Throwable cause) {
        super(Objects.requireNonNull(diagnostic, "diagnostic").renderPlain(), cause);
        this.diagnostic = diagnostic;
    }

    /** Structured diagnostic for this checkpoint failure, if available. */
    public @Nullable Diagnostic diagnostic() {
        return diagnostic;
    }
}
