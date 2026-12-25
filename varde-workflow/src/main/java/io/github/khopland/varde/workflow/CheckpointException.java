package io.github.khopland.varde.workflow;

import io.github.khopland.varde.VardeException;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * What is in a run's journal cannot be stored, read or followed by the code. The run is {@link RunStatus#STUCK} until someone
 * revives it.
 */
@Experimental
public sealed class CheckpointException extends VardeException permits CodeChangedException {

    public CheckpointException(String message) {
        super(message);
    }

    public CheckpointException(String message, @Nullable Throwable cause) {
        super(message, cause);
    }
}
