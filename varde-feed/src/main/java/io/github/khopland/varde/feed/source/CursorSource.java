package io.github.khopland.varde.feed.source;

import java.util.function.Function;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * A feed source whose position is persisted by Varde in Postgres.
 *
 * <p>Reads must be repeatable and side-effect free: a page whose commit failed is read again from
 * the same cursor. Throw an exception on transient read errors rather than returning an empty page.
 *
 * @param <E> entry type
 * @param <C> cursor type
 */
@Experimental
public interface CursorSource<E, C> extends FeedSource {

    CursorCodec<C> cursors();

    /** Initial cursor for a partition before any page has been read, or after a reset. */
    C beginning(String partition) throws Exception;

    /** Reads at most {@code max} entries strictly after {@code cursor}, oldest first. */
    Page<E, C> read(String partition, C cursor, int max) throws Exception;

    /**
     * This source with its entries transformed by {@code mapper}. It {@linkplain #supports supports} what this source
     * does, except {@link Bounded}: for that, use {@link #map(Function, Function)}.
     */
    default <T> CursorSource<T, C> map(Function<? super E, ? extends T> mapper) {
        return new MappedSources.Cursors<>(this, mapper, null);
    }

    /**
     * This source with its entries transformed by {@code mapper}, whose cursors {@code cursorOf} tells.
     */
    default <T> CursorSource<T, C> map(
        Function<? super E, ? extends T> mapper,
        Function<? super T, ? extends C> cursorOf
    ) {
        return new MappedSources.Cursors<>(this, mapper, cursorOf);
    }
}
