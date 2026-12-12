package io.github.khopland.varde.feed;

import java.time.Instant;

import org.jspecify.annotations.Nullable;

/**
 * Current state of one feed partition.
 */
public record PartitionStatus(
    String feed,
    String partition,
    @Nullable String cursor,
    boolean paused,
    long itemsIngested,
    @Nullable Instant lastPolledAt,
    @Nullable Instant lastMovedAt,
    @Nullable Long lag
) {}
