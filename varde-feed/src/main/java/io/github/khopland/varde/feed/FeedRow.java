package io.github.khopland.varde.feed;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Objects;

import io.github.khopland.varde.engine.Db;

import org.jspecify.annotations.Nullable;

/**
 * A row of {@code varde.feed}: a feed, whose {@code partition} is empty, one of its partitions, or a replay.
 *
 * @param lower      a replay: where it started. {@link FeedDirection#BACKWARD}: up to where earlier bursts have read
 * @param upper      a replay: where it ends. A backward scan: where it started, until it is done
 * @param scanned    the first backward scan is done
 * @param replayOf   a replay: the partition it reads
 * @param skips      how many failing entries of the feed may be rejected
 * @param stale      a poll that finds nothing is worth noting: the last was a while ago, or failed
 * @param feedPaused the feed is paused, or the partition that a replay reads
 */
record FeedRow(
    long id,
    String feed,
    String partition,
    @Nullable String replayOf,
    long version,
    @Nullable String cursor,
    @Nullable String lower,
    @Nullable String upper,
    boolean scanned,
    @Nullable Instant completedAt,
    boolean cancelled,
    long ingested,
    long rejected,
    int failures,
    @Nullable Instant failingSince,
    @Nullable String lastError,
    @Nullable Instant polledAt,
    @Nullable Instant movedAt,
    Instant createdAt,
    @Nullable Instant pausedAt,
    @Nullable String pausedReason,
    @Nullable String pausedBy,
    boolean feedPaused,
    boolean stale,
    int skips
) {

    static FeedRow of(ResultSet rs) throws SQLException {
        return new FeedRow(rs.getLong("id"), rs.getString("feed_name"), rs.getString("partition_name"),
            rs.getString("replay_of"), rs.getLong("version"), rs.getString("cursor_value"), rs.getString("lower_cursor"),
            rs.getString("upper_cursor"), rs.getBoolean("scanned"), Db.instant(rs, "completed_at"),
            rs.getBoolean("cancelled"), rs.getLong("items_ingested"), rs.getLong("items_rejected"), rs.getInt("failures"),
            Db.instant(rs, "failing_since"), rs.getString("last_error"), Db.instant(rs, "last_polled_at"),
            Db.instant(rs, "last_moved_at"), Db.time(rs, "created_at"), Db.instant(rs, "paused_at"),
            rs.getString("paused_reason"), rs.getString("paused_by"), rs.getBoolean("feed_paused"),
            rs.getBoolean("stale"), rs.getInt("skips"));
    }

    boolean isReplay() {
        return replayOf != null;
    }

    @Nullable String replayId() {
        return isReplay() ? partition.substring(VardeFeeds.REPLAY_LANE_PREFIX.length()) : null;
    }

    boolean isPartition() {
        return replayOf == null && !partition.isEmpty();
    }

    /** The partition of the source that this reads. */
    String reads() {
        return replayOf != null ? replayOf : partition;
    }

    /** Not to be read: paused or completed. */
    boolean held() {
        return pausedAt != null || feedPaused || completedAt != null;
    }

    PartitionStatus status(@Nullable Long lag) {
        return new PartitionStatus(feed, partition, cursor, pausedAt != null, feedPaused, ingested, rejected, polledAt,
            movedAt, lag, failures, failingSince, lastError, pausedAt, pausedReason, pausedBy,
            completedAt != null, completedAt, scanned);
    }

    ReplayStatus replay() {
        return new ReplayStatus(Objects.requireNonNull(replayId()), feed, reads(),
            Objects.requireNonNull(lower), Objects.requireNonNull(upper), Objects.requireNonNull(cursor),
            cancelled ? ReplayStatus.State.CANCELLED
                : completedAt != null ? ReplayStatus.State.COMPLETED : ReplayStatus.State.RUNNING,
            ingested, createdAt, completedAt);
    }
}
