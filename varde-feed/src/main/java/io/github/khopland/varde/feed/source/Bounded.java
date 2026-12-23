package io.github.khopland.varde.feed.source;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Capability for a {@link CursorSource} whose cursors are totally ordered and computable per entry,
 * enabling bounded range replays.
 */
@Experimental
public interface Bounded<E, C> {

    /** Cursor immediately after {@code entry}. */
    C after(String partition, E entry);

    /** Total ordering over cursors of {@code partition}. Their own, unless they aren't {@link Comparable}. */
    @SuppressWarnings("unchecked")
    default int compare(String partition, C left, C right) {
        return ((Comparable<C>) left).compareTo(right);
    }
}
