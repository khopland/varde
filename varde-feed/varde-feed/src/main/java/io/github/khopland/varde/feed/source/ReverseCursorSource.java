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
     * Reads at most {@code max} entries strictly before {@code cursor}, newest first.
     *
     * <p>The returned {@link Page#next()} cursor points before the oldest entry in the page, and
     * {@link Page#more()} is {@code true} while older entries remain before {@link Page#next()}.
     */
    Page<E, C> readBackward(String partition, C cursor, int max) throws Exception;
}
