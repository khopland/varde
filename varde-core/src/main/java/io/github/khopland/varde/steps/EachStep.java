package io.github.khopland.varde.steps;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

/**
 * A pipeline step run once per task still active in the batch.
 *
 * <p>Return {@link Decision#success()} to pass the task on to the next step; any other decision
 * stops the task there and becomes its outcome. An exception counts as {@link Decision#retry}
 * for this task only.
 *
 * @param <T> payload type
 */
@FunctionalInterface
public interface EachStep<T> {

    Decision apply(Task<T> task, Supplement supplement) throws Exception;
}
