package io.github.khopland.varde.extension;

import io.github.khopland.varde.TaskDraft;

import org.jspecify.annotations.Nullable;

/**
 * Sees every {@link TaskDraft} before it is encoded and inserted, for producer pushes
 * ({@code varde.push}, {@code pushAll}, {@code varde.on(connection)}, a bound transaction) and for
 * child pushes staged with {@code task.push} / {@code task.pushAll}.
 *
 * <p>Return the draft unchanged, or a rewritten copy (for example
 * {@code draft.toBuilder().header("tenant", tenant).build()}) to stamp headers, normalise the payload
 * or set a dedup key. Throw to reject the push: the exception reaches the caller unchanged and nothing
 * from that call is inserted. A child push is intercepted when {@code task.push} is called, so a
 * rejection throws inside the handler rather than failing the completion transaction.
 *
 * <p>The returned draft must target the same {@link io.github.khopland.varde.TopicRef}. Interceptors
 * run in extension registration order, each seeing the previous one's result, on the pushing thread.
 * Tasks enqueued by {@code varde-recurring} schedules (their payload is encoded when the schedule is
 * saved) and by admin revive or replay are not pushes and are not intercepted.
 */
@FunctionalInterface
public interface PushInterceptor {

    TaskDraft<?> beforePush(TaskDraft<?> draft, PushContext context);

    /**
     * Where a push comes from.
     *
     * @param parentId the pushing task's id for a child push, or null for a producer push
     * @param rootId the root of the pushing task's lineage for a child push, or null
     */
    record PushContext(@Nullable Long parentId, @Nullable Long rootId) {

        static final PushContext PRODUCER = new PushContext(null, null);

        public static PushContext producer() {
            return PRODUCER;
        }

        /** True when a running task staged this push with {@code task.push}. */
        public boolean isChild() {
            return parentId != null;
        }
    }
}
