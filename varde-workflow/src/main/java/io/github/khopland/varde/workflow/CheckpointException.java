package io.github.khopland.varde.workflow;

import io.github.khopland.varde.VardeException;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** A value in a run's journal cannot be stored or read. The run is {@link RunStatus#STUCK} until someone revives it. */
@Experimental
public final class CheckpointException extends VardeException {

    public CheckpointException(String message) {
        super(message);
    }

    public CheckpointException(String message, @Nullable Throwable cause) {
        super(message, cause);
    }
}
