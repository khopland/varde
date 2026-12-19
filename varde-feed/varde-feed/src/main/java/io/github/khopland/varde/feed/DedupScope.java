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
     * Crash-safe deduplication scoped to one continuous pass or backward burst (for example a
     * {@link FeedDirection#BACKWARD} burst or {@link FeedDirection#BACKWARD_THEN_FORWARD} initial
     * sweep). Single-page bursts deduplicate purely in memory; multi-page passes persist keys in
     * {@code varde.feed_run_seen_key} inside each page transaction and delete them atomically when
     * the pass finishes, pauses-and-seeks, or resets. Never touches {@code varde.feed_seen_key}.
     */
    RUN
}
