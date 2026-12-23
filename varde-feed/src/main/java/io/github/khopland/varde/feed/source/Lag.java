package io.github.khopland.varde.feed.source;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Capability for a {@link CursorSource} that can report how many entries lie after a cursor.
 */
@Experimental
public interface Lag<C> {

    /** Approximate or exact number of unread entries after {@code cursor}, or {@code 0} when caught up. */
    long behind(String partition, C cursor) throws Exception;
}
