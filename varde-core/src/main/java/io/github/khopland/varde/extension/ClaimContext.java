package io.github.khopland.varde.extension;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Per-batch lifecycle plugin exposed to {@link io.github.khopland.varde.TaskHandler} and
 * {@link io.github.khopland.varde.BatchHandler} executions via {@link Task#context(Class)}.
 *
 * <p>A {@code ClaimContext} is created once per claimed batch by a {@link ClaimContextRegistration},
 * bound to every task in that batch before handlers run, and asked to post-process the batch via
 * {@link #apply(List, Map)} after handlers produce their decisions and before Varde commits them.
 *
 * <p>Typical uses:
 * <ul>
 *   <li>Read-only producer helpers that prefetch or share a per-batch lookup cache across tasks
 *       (leave {@link #apply} as the default no-op).</li>
 *   <li>Staged write or publication helpers where task handlers record intent per task and
 *       {@link #apply} sends one batched HTTP/RPC call or registers {@link Task#onCommit} hooks
 *       only for tasks whose decision is {@link Decision.Success}.</li>
 * </ul>
 *
 * <p>A batch with a context is committed as a whole, so its slowest task holds back the others and the next claim.
 * Use a small {@code batchSize} when a topic needs a context and its tasks vary a lot in duration.
 *
 * <p>When used with a {@link io.github.khopland.varde.TaskHandler} whose topic has {@code batchSize > 1}, or with
 * concurrent {@code Pipeline} steps ({@code Pipeline.Builder#withEachConcurrent},
 * {@code Pipeline.Builder#doEachConcurrent}, {@code Pipeline.Builder#parallel}), multiple virtual
 * threads in the same batch can call the context at the same time. Any mutable state staged in a
 * {@code ClaimContext} must therefore be thread-safe (for example a
 * {@link java.util.concurrent.ConcurrentHashMap}).
 */
public interface ClaimContext extends AutoCloseable {

    /**
     * Post-processes the batch after all handlers have finished and before Varde commits decisions.
     *
     * <p>Use {@link #succeeded(List, Map)} to filter to tasks that should trigger side effects.
     * Returning a non-empty map merges each entry into the batch decisions via
     * {@link Decision#merge(Decision, Decision)}; returning {@code Map.of()} leaves decisions
     * unchanged. Implementations may also register {@link Task#onCommit(CommitHook)} hooks or stage
     * downstream {@link Task#push} calls on tasks in the batch.
     *
     * @param tasks runnable tasks in the claimed batch, in claim order
     * @param decisions unmodifiable map of task id to current decision
     * @return optional decision overrides keyed by task id
     */
    default Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) throws Exception {
        return Map.of();
    }

    /**
     * Optional hook executed on Varde's completion {@link java.sql.Connection} for the tasks
     * committing as {@link Decision.Success} in this transaction.
     *
     * <p>Return {@code null} (the default) when no database work is needed on commit so Varde keeps
     * its single-statement auto-commit fast path. When a batch commit falls back to per-task
     * commits, this is called once per committing task with a single-element list. That is also what
     * happens when this method or the hook throws, and a task it then throws for has failed.
     */
    default @Nullable CommitHook onCommit(List<? extends Task<?>> succeeded) {
        return null;
    }

    /**
     * Called once after the batch's completion transaction commits, for the tasks in the batch
     * that committed as {@link Decision.Success}, and before {@link #close()}.
     *
     * <p>Use this for side effects that must only run after Varde's database transaction is
     * durable (for example publishing to an external broker, invalidating a cache, or updating
     * metrics). Not called when the transaction rolls back, is fenced, or has no succeeded tasks.
     * When a batch commit falls back to per-task commits, this is called once per succeeded task
     * whose transaction commits.
     *
     * <p>Runtime exceptions thrown here are logged and do not roll back the committed tasks or
     * prevent subsequent contexts from running {@code afterCommit} and {@link #close()}.
     */
    default void afterCommit(List<? extends Task<?>> succeeded) {}

    /**
     * Releases any batch-local resources. Always called in reverse registration order after the
     * batch commits or fails, even if a handler, {@link #apply}, {@link #onCommit}, or
     * {@link #afterCommit} threw.
     */
    @Override
    default void close() {}

    /**
     * Returns the tasks in {@code tasks} whose current decision in {@code decisions} is
     * {@link Decision.Success}, preserving batch order.
     */
    static List<Task<?>> succeeded(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) {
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
