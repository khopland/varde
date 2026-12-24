package io.github.khopland.varde.feed;

import java.time.Instant;
import java.util.List;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * A feed and its partitions.
 *
 * @param paused       the whole feed is paused
 * @param deduplicated the handler gives entries a {@link FeedHandler#dedupKey}
 */
@Experimental
public record FeedStatus(
    String feed,
    boolean paused,
    @Nullable Instant pausedAt,
    @Nullable String pausedReason,
    @Nullable String pausedBy,
    FeedDirection direction,
    boolean deduplicated,
    List<PartitionStatus> partitions
) {}
