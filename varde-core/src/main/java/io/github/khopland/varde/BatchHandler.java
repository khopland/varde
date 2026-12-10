package io.github.khopland.varde;

import java.util.List;
import java.util.Map;

/**
 * Handles a claimed batch of tasks together.
 *
 * @param <T> payload type
 */
@FunctionalInterface
public interface BatchHandler<T> {

    Map<Long, Decision> handle(List<Task<T>> batch) throws Exception;
}
