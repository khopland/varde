package io.github.khopland.varde.feed.source;

/**
 * Capability for a {@link CursorSource} whose cursors are totally ordered and computable per entry,
 * enabling bounded range replays.
 */
public interface Bounded<E, C> {

    /** Cursor immediately after {@code entry}. */
    C after(String partition, E entry);

    /** Total ordering over cursors of {@code partition}. */
    int compare(String partition, C left, C right);
}
