package io.github.khopland.varde.feed;

/**
 * How long a feed's {@link FeedHandler#dedupKey deduplication keys} are remembered.
 */
public enum DedupScope {

    /**
     * Durable deduplication backed by {@code varde.feed_seen_key}, retained for
     * {@link FeedOptions#dedupRetention()} across restarts and pages.
     */
    PERSISTENT,

    /**
     * In-memory deduplication for one continuous pass (for example a {@link FeedDirection#BACKWARD}
     * or {@link FeedDirection#BACKWARD_THEN_FORWARD} sweep), avoiding {@code varde.feed_seen_key}
     * writes. Cleared when the pass ends, catches up, pauses, resets, or changes cursor out-of-band.
     */
    RUN
}
