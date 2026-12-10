package io.github.khopland.varde.steps;

import java.util.List;
import java.util.Map;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

/**
 * A pipeline step run once with every task still active in the batch, for work done in bulk:
 * one fetch for the whole batch, one insert, one remote call.
 *
 * <p>Return decisions keyed by {@link Task#id()} for the tasks that should not simply go on; a
 * task left out of the map goes on as {@link Decision#success()}, so a step that only fetches
 * returns {@code Map.of()}. An exception counts as {@link Decision#retry} for every task the
 * step was given.
 *
 * @param <T> payload type
 */
@FunctionalInterface
public interface BatchStep<T> {

    Map<Long, Decision> apply(List<Task<T>> tasks, Supplement supplement) throws Exception;
}
