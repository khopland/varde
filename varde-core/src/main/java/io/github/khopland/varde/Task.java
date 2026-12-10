package io.github.khopland.varde;

import java.time.Instant;
import java.util.Map;

import org.jspecify.annotations.Nullable;

/**
 * A claimed task delivered to a handler on a virtual thread (holding no DB connection).
 *
 * @param <T> payload type
 */
public interface Task<T> {

    long id();

    String topic();

    String identifier();

    /** Monotonic claim fencing token; pass to downstream stores or idempotent APIs. */
    int claimToken();

    int failures();

    @Nullable String groupKey();

    @Nullable T payload();

    /** Pure user headers (never contains internal engine metadata). */
    Map<String, String> headers();

    Instant createdAt();

    /** True if cancellation has been requested while this task is running. */
    boolean isCancelRequested();

    /** Buffers a progress update (0..100) flushed on the next heartbeat tick. */
    void reportProgress(int percent, @Nullable String message);

    /** Registers a JDBC callback executed inside the task's completion transaction. */
    void onCommit(CommitHook hook);
}
