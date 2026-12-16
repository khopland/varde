package io.github.khopland.varde.feed;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Feed-level status snapshot combining feed pause metadata, configuration summary, and per-partition
 * {@link PartitionStatus} entries.
 */
public record FeedStatus(
    String feed,
    boolean paused,
    @Nullable Instant pausedAt,
    @Nullable String pausedReason,
    @Nullable String pausedBy,
    FeedDirection direction,
    boolean deduplicated,
    List<PartitionStatus> partitions
) {

    public FeedStatus {
        Objects.requireNonNull(feed, "feed");
        Objects.requireNonNull(direction, "direction");
        partitions = List.copyOf(Objects.requireNonNull(partitions, "partitions"));
    }
}
