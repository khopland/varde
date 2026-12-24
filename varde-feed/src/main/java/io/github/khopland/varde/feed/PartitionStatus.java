package io.github.khopland.varde.feed;

import java.time.Instant;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Current state of one feed partition.
 *
 * @param partitionPaused the partition is paused on its own
 * @param feedPaused its whole feed is paused
 * @param itemsRejected deliveries rejected under {@link PoisonPolicy#DEAD_LETTER} or skipped with
 *     {@link FeedClient#skipFailing()}
 * @param failures consecutive failed polls; reset by the next successful poll
 * @param failingSince when the current run of failed polls began, or {@code null} when healthy
 * @param lastError the latest failure, or {@code null} when healthy
 * @param completed nothing more is read, unless the partition is sought
 */
@Experimental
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

    /** True when the partition isn't polled: it or its whole feed is paused. */
    public boolean paused() {
        return partitionPaused || feedPaused;
    }

    /** True while the partition's polls keep failing (a halted poison delivery, a broken source, ...). */
    public boolean failing() {
        return failingSince != null;
    }
}
