package io.github.khopland.varde;

/**
 * Handles a single claimed task on a virtual thread.
 *
 * @param <T> payload type
 */
@FunctionalInterface
public interface TaskHandler<T> {

    Decision handle(Task<T> task) throws Exception;
}
