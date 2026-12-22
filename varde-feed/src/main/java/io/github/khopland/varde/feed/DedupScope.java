package io.github.khopland.varde.feed;

/**
 * How long a feed's {@link FeedHandler#dedupKey deduplication keys} are remembered.
 */
public enum DedupScope {

    /** For {@link FeedOptions#dedupRetention()} after an entry was last seen, in {@code varde.feed_seen_key}. */
    PERSISTENT,

    /**
     * For one pass, such as a {@link FeedDirection#BACKWARD} burst or the first scan of
     * {@link FeedDirection#BACKWARD_THEN_FORWARD}. Keys of a pass of several pages are kept in {@code
     * varde.feed_seen_key} until it ends or the partition is sought; a pass of one page needs no database.
     */
    RUN
}
