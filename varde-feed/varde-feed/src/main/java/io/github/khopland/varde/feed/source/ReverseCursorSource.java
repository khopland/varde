package io.github.khopland.varde.feed.source;

/**
 * Capability for a {@link CursorSource} that can also read pages backward from a cursor (newest
 * first), used by {@link io.github.khopland.varde.feed.FeedDirection#BACKWARD},
 * {@link io.github.khopland.varde.feed.FeedDirection#BACKWARD_THEN_FORWARD}, and reverse peeking.
 *
 * @param <E> entry type
 * @param <C> cursor type
 */
public interface ReverseCursorSource<E, C> extends CursorSource<E, C>, SeeksToLatest<C> {

    /**
     * Reads at most {@code max} entries going backward from {@code cursor}, newest first.
     *
     * <p>Starting from {@link #latest(String)} must include the newest available entry so that
     * {@link io.github.khopland.varde.feed.FeedDirection#BACKWARD_THEN_FORWARD} reads every entry
     * up to {@code latest} backward and then continues strictly after {@code latest} forward without
     * skipping or repeating entries. The returned {@link Page#next()} cursor moves past the oldest
     * entry in the page, and {@link Page#more()} is {@code true} while older entries remain.
     */
    Page<E, C> readBackward(String partition, C cursor, int max) throws Exception;
}
