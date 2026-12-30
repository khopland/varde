package io.github.khopland.varde;

import java.time.Instant;

import org.jspecify.annotations.Nullable;

/**
 * A batch as it stands now ({@link Batches#get(long)}, {@link BatchAdmin}).
 *
 * @param batchId              the batch
 * @param name                 the name given to {@link Batches#create(String)}
 * @param state                where the batch is in its life
 * @param total                members added so far
 * @param pending              members that have not finished yet
 * @param succeeded            members that succeeded
 * @param deadLettered         members that are dead letters
 * @param cancelled            members that were cancelled or replaced
 * @param filtered             members a handler filtered out
 * @param expired              members whose TTL ran out
 * @param onCompleteTopic      the topic of the {@code onComplete} task, or {@code null} if the batch has none (or the
 *                             topic was deleted)
 * @param onCompleteIdentifier the identifier of the {@code onComplete} task, or {@code null}
 * @param createdAt            when the batch was opened
 * @param sealedAt             when it was sealed, or {@code null}
 * @param completedAt          when it completed or was cancelled, or {@code null}
 * @param key                  optional caller-supplied external key given to {@link Batches.Builder#key(String)}, or
 *                             {@code null}
 */
public record BatchInfo(
    long batchId,
    String name,
    State state,
    int total,
    int pending,
    int succeeded,
    int deadLettered,
    int cancelled,
    int filtered,
    int expired,
    @Nullable String onCompleteTopic,
    @Nullable String onCompleteIdentifier,
    Instant createdAt,
    @Nullable Instant sealedAt,
    @Nullable Instant completedAt,
    @Nullable String key
) {
    /** Backward-compatible constructor for unkeyed batches ({@code key == null}). */
    public BatchInfo(
        long batchId,
        String name,
        State state,
        int total,
        int pending,
        int succeeded,
        int deadLettered,
        int cancelled,
        int filtered,
        int expired,
        @Nullable String onCompleteTopic,
        @Nullable String onCompleteIdentifier,
        Instant createdAt,
        @Nullable Instant sealedAt,
        @Nullable Instant completedAt
    ) {
        this(batchId, name, state, total, pending, succeeded, deadLettered, cancelled, filtered, expired,
            onCompleteTopic, onCompleteIdentifier, createdAt, sealedAt, completedAt, null);
    }
    /** A batch's life: open, sealed, then completed; or cancelled before it completed. */
    public enum State {
        /** Takes new members. */
        OPEN,
        /** Takes no new members except follow-ups of its own; completes once nothing is pending. */
        SEALED,
        /** Every member finished and the {@code onComplete} task was pushed. */
        COMPLETED,
        /** Cancelled: its waiting members were cancelled and it never completes. */
        CANCELLED;

        /** The state stored as {@code code} in {@code varde.task_batch.state}. */
        public static State fromCode(int code) {
            return switch (code) {
                case 0 -> OPEN;
                case 1 -> SEALED;
                case 2 -> COMPLETED;
                case 3 -> CANCELLED;
                default -> throw new IllegalArgumentException("Unknown batch state " + code);
            };
        }
    }

    /** The counts so far, in the shape the {@code onComplete} task receives. */
    public BatchSummary summary() {
        return new BatchSummary(batchId, name, total, succeeded, deadLettered, cancelled, filtered, expired);
    }
}
