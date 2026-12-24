package io.github.khopland.varde.feed.source;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Capability for a {@link CursorSource} that can jump directly to the end of a partition.
 */
@Experimental
public interface SeeksToLatest<C> {

    /** Cursor after the newest entry currently in {@code partition}. */
    C latest(String partition) throws Exception;
}
