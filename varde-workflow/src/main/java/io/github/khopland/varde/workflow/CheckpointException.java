package io.github.khopland.varde.workflow;

import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/** Raised when encoding or decoding a workflow checkpoint value fails, marking the run {@link RunStatus#STUCK}. */
public final class CheckpointException extends VardeException {

    public CheckpointException(String message) {
        super(message);
    }

    public CheckpointException(String message, @Nullable Throwable cause) {
        super(message, cause);
    }
}
