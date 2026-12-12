package io.github.khopland.varde.feed;

import java.time.Instant;

import org.jspecify.annotations.Nullable;

/**
 * An operator or lifecycle event recorded for a feed (pause, resume, seek, reset, replay).
 */
public record FeedHistoryEntry(
    long id,
    String feed,
    @Nullable String partition,
    String action,
    @Nullable String detail,
    Instant occurredAt
) {}
