package io.github.khopland.varde.feed.source;

import java.time.Instant;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Capability for a {@link CursorSource} that can resolve a cursor for a point in time.
 */
@Experimental
public interface TimeSeekable<C> {

    /** Cursor immediately before the first entry at or after {@code time}, or after the last entry. */
    C at(String partition, Instant time) throws Exception;
}
