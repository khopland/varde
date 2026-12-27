package io.github.khopland.varde;

import io.github.khopland.varde.extension.ClaimContextRegistration;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Handles a claimed batch of tasks together.
 *
 * @param <T> payload type
 */
@FunctionalInterface
public interface BatchHandler<T> {

    Map<Long, Decision> handle(List<Task<T>> batch) throws Exception;

    /** Optional per-batch contexts contributed by this handler (e.g. a pipeline). */
    default List<ClaimContextRegistration<?>> localContexts() {
        return List.of();
    }

    /** Optional context types that must be registered for this topic before startup succeeds. */
    default Set<Class<?>> requiredContexts() {
        return Set.of();
    }
}
