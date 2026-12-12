package io.github.khopland.varde.feed;

import java.time.Instant;

import org.jspecify.annotations.Nullable;

/**
 * Current state of a bounded range replay.
 */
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
        CANCELLED;

        static State fromCode(short code) {
            return switch (code) {
                case 0 -> RUNNING;
                case 1 -> COMPLETED;
                case 2 -> CANCELLED;
                default -> throw new IllegalArgumentException("Unknown replay state code: " + code);
            };
        }
    }
}
