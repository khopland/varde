package io.github.khopland.varde.feed;

import java.time.Instant;

import org.jspecify.annotations.Nullable;

/**
 * Current state of one feed partition.
 *
 * @param partitionPaused the partition is paused on its own ({@link VardeFeeds#pause(String, String)})
 * @param feedPaused its whole feed is paused ({@link VardeFeeds#pause(String)})
 * @param itemsRejected deliveries rejected under {@link PoisonPolicy#DEAD_LETTER} or skipped with
 *     {@link VardeFeeds#skipFailing(String)}
 * @param failures consecutive failed polls; reset by the next successful poll
 * @param failingSince when the current run of failed polls began, or {@code null} when healthy
 * @param lastError the latest failure, or {@code null} when healthy
 */
public record PartitionStatus(
    String feed,
    String partition,
    @Nullable String cursor,
    boolean partitionPaused,
    boolean feedPaused,
    long itemsIngested,
    long itemsRejected,
    @Nullable Instant lastPolledAt,
    @Nullable Instant lastMovedAt,
    @Nullable Long lag,
    int failures,
    @Nullable Instant failingSince,
    @Nullable String lastError,
    @Nullable Instant pausedAt,
    @Nullable String pausedReason,
    @Nullable String pausedBy,
    boolean completed,
    @Nullable Instant completedAt,
    boolean initialScanDone
) {

    /** Compatibility constructor omitting pause metadata and completion state. */
    public PartitionStatus(
        String feed,
        String partition,
        @Nullable String cursor,
        boolean partitionPaused,
        boolean feedPaused,
        long itemsIngested,
        long itemsRejected,
        @Nullable Instant lastPolledAt,
        @Nullable Instant lastMovedAt,
        @Nullable Long lag,
        int failures,
        @Nullable Instant failingSince,
        @Nullable String lastError
    ) {
        this(feed, partition, cursor, partitionPaused, feedPaused, itemsIngested, itemsRejected,
            lastPolledAt, lastMovedAt, lag, failures, failingSince, lastError,
            null, null, null, false, null, false);
    }

    /** True when the partition isn't polled: it or its whole feed is paused. */
    public boolean paused() {
        return partitionPaused || feedPaused;
    }

    /** True while the partition's polls keep failing (a halted poison delivery, a broken source, ...). */
    public boolean failing() {
        return failingSince != null;
    }
}
