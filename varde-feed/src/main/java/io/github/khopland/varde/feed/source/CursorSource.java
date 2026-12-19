package io.github.khopland.varde.feed.source;

import java.util.function.Function;

/**
 * A feed source whose position is persisted by Varde in Postgres.
 *
 * <p>Reads must be repeatable and side-effect free: a page whose commit failed is read again from
 * the same cursor. Throw an exception on transient read errors rather than returning an empty page.
 *
 * @param <E> entry type
 * @param <C> cursor type
 */
public interface CursorSource<E, C> extends FeedSource {

    CursorCodec<C> cursors();

    /** Initial cursor for a partition before any page has been read, or after a reset. */
    C beginning(String partition) throws Exception;

    /** Reads at most {@code max} entries strictly after {@code cursor}, oldest first. */
    Page<E, C> read(String partition, C cursor, int max) throws Exception;

    /**
     * Returns a view of this source whose entries are transformed by {@code mapper}, preserving
     * {@link ReverseCursorSource}, {@link SeeksToLatest}, {@link TimeSeekable}, and {@link Lag}
     * capabilities if this source implements them.
     */
    default <T> CursorSource<T, C> map(Function<? super E, ? extends T> mapper) {
        return MappedSources.mapCursor(this, mapper, null);
    }

    /**
     * Returns a view of this source whose entries are transformed by {@code mapper}, also preserving
     * {@link Bounded} when this source is bounded by deriving each mapped entry's cursor with
     * {@code cursorOf}.
     */
    default <T> CursorSource<T, C> map(
        Function<? super E, ? extends T> mapper,
        Function<? super T, ? extends C> cursorOf
    ) {
        return MappedSources.mapCursor(this, mapper, cursorOf);
    }
}
