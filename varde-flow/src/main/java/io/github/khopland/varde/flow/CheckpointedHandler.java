package io.github.khopland.varde.flow;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

/**
 * A {@link io.github.khopland.varde.TaskHandler} variant that receives a {@link Checkpoints} context so retries
 * resume from the last completed step instead of redoing earlier work.
 *
 * <p>Wrap with {@link VardeFlows#checkpointed(CheckpointedHandler)} when registering a topic.
 *
 * @param <T> task payload type
 */
@FunctionalInterface
public interface CheckpointedHandler<T> {

    Decision handle(Task<T> task, Checkpoints checkpoints) throws Exception;
}
