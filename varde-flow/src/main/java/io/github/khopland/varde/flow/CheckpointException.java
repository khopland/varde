package io.github.khopland.varde.flow;

import io.github.khopland.varde.VardeException;

/**
 * A checkpoint could not be written or replayed because of the handler's code, not the environment: steps were
 * renamed or reordered since the checkpoint was written, a stored value's type no longer resolves (see
 * {@link VardeFlows.Builder#typeAlias(String, Class)}), or a step returned a value whose type cannot be captured
 * (a non-empty raw {@code List}, {@code Map} or {@code Optional} without a {@link io.github.khopland.varde.TypeRef}).
 *
 * <p>Retrying cannot fix these, so a {@link VardeFlows#checkpointed checkpointed} handler that hits one is
 * dead-lettered with its checkpoints kept: deploy the fix and revive the task to resume where it stopped.
 */
public class CheckpointException extends VardeException {

    public CheckpointException(String message) {
        super(message);
    }

    public CheckpointException(String message, Throwable cause) {
        super(message, cause);
    }
}
