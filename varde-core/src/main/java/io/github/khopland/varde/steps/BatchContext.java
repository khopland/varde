package io.github.khopland.varde.steps;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

/**
 * Per-batch lifecycle plugin exposed to {@link Pipeline} steps via one or more {@link BatchKey}s.
 *
 * <p>A {@code BatchContext} is created once per claimed batch by a {@link BatchContextRegistration},
 * bound into the batch's {@link BatchSupplement} before steps run, and asked to post-process the
 * batch via {@link #apply(List, Map)} after all steps have produced their decisions.
 *
 * <p>Typical uses:
 * <ul>
 *   <li>Read-only producer helpers that share a client or per-batch cache across steps (leave
 *       {@link #apply} as the default no-op).</li>
 *   <li>Staged write/publication helpers where steps record intent per task and {@link #apply}
 *       flushes one batched write (or registers {@link Task#onCommit} hooks) only for tasks whose
 *       decision is {@link Decision.Success}.</li>
 * </ul>
 */
public interface BatchContext {

    /**
     * Post-processes the batch after all pipeline steps have finished.
     *
     * <p>Use {@link #succeeded(List, Map)} to filter to tasks that should trigger side effects.
     * Returning a non-empty map merges each entry into the batch decisions via
     * {@link Decision#merge(Decision, Decision)}; returning {@code Map.of()} leaves decisions
     * unchanged.
     *
     * @param tasks all tasks in the claimed batch, in claim order
     * @param decisions unmodifiable map of task id to current decision
     * @return optional decision overrides keyed by task id
     */
    default Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) throws Exception {
        return Map.of();
    }

    /**
     * Releases any batch-local resources. Always called in reverse registration order after the
     * batch finishes, even if a step or {@link #apply} threw.
     */
    default void close() {}

    /**
     * Returns the tasks in {@code tasks} whose current decision in {@code decisions} is
     * {@link Decision.Success}, preserving batch order.
     */
    static <T> List<Task<T>> succeeded(List<Task<T>> tasks, Map<Long, Decision> decisions) {
        Objects.requireNonNull(tasks, "tasks");
        Objects.requireNonNull(decisions, "decisions");
        List<Task<T>> out = new ArrayList<>(tasks.size());
        for (Task<T> task : tasks) {
            if (decisions.get(task.id()) instanceof Decision.Success) {
                out.add(task);
            }
        }
        return Collections.unmodifiableList(out);
    }

    /**
     * Wildcard overload of {@link #succeeded(List, Map)} for use inside
     * {@link #apply(List, Map)} implementations.
     */
    static List<Task<?>> succeededWildcard(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) {
        Objects.requireNonNull(tasks, "tasks");
        Objects.requireNonNull(decisions, "decisions");
        List<Task<?>> out = new ArrayList<>(tasks.size());
        for (Task<?> task : tasks) {
            if (decisions.get(task.id()) instanceof Decision.Success) {
                out.add(task);
            }
        }
        return Collections.unmodifiableList(out);
    }
}
