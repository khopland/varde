package io.github.khopland.varde.feed;

import java.time.Instant;

import org.jspecify.annotations.Nullable;

/**
 * Current state of one feed partition.
 *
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
    boolean paused,
    long itemsIngested,
    long itemsRejected,
    @Nullable Instant lastPolledAt,
    @Nullable Instant lastMovedAt,
    @Nullable Long lag,
    int failures,
    @Nullable Instant failingSince,
    @Nullable String lastError
) {

    /** True while the partition's polls keep failing (a halted poison delivery, a broken source, ...). */
    public boolean failing() {
        return failingSince != null;
    }
}
