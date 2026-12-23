package io.github.khopland.varde.feed.source;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Capability for a {@link CursorSource} that can also read pages backward from a cursor (newest
 * first), used by {@link io.github.khopland.varde.feed.FeedDirection#BACKWARD},
 * {@link io.github.khopland.varde.feed.FeedDirection#BACKWARD_ONCE},
 * {@link io.github.khopland.varde.feed.FeedDirection#BACKWARD_THEN_FORWARD}, and reverse peeking.
 *
 * @param <E> entry type
 * @param <C> cursor type
 */
@Experimental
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
    default Page<E, C> readBackward(String partition, C cursor, int max) throws Exception {
        return readBackward(partition, cursor, null, max);
    }

    /**
     * Reads at most {@code max} entries going backward from {@code cursor} (newest first), stopping
     * strictly above {@code stopAfter} when non-null.
     *
     * <p>{@code stopAfter} is a forward cursor (such as a previous {@link #latest(String)} or
     * {@link #beginning(String)}) up to which entries were already processed; returned entries are
     * the exact entries that a forward {@link #read(String, Object, int)} from {@code stopAfter}
     * would see up through {@code cursor}, in newest-first order. When {@code stopAfter} is
     * {@code null}, it reads down to the beginning: that is {@link #readBackward(String, Object, int)}.
     */
    Page<E, C> readBackward(String partition, C cursor, @Nullable C stopAfter, int max) throws Exception;
}
