package io.github.khopland.varde.feed;

import java.time.Instant;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Current state of a bounded range replay.
 */
@Experimental
public record ReplayStatus(
    String id,
    String feed,
    String partition,
    String fromCursor,
    String toCursor,
    String currentCursor,
    State state,
    long itemsReplayed,
    Instant createdAt,
    @Nullable Instant finishedAt
) {

    public enum State {
        RUNNING,
        COMPLETED,
        CANCELLED
    }
}
