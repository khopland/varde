package io.github.khopland.varde.feed;

import java.util.List;
import java.util.Objects;

/**
 * Read-only page returned by {@link VardeFeeds#peekBeginning}, {@link VardeFeeds#peekLatest},
 * {@link VardeFeeds#peekCurrent}, {@link VardeFeeds#peekAt}, or {@link VardeFeeds#peekBackward}.
 * Peeking never modifies cursors, deduplication state, or downstream tasks.
 *
 * @param <E> feed entry type
 */
public record PeekPage<E>(
    String feed,
    String partition,
    String cursor,
    List<E> entries,
    String nextCursor,
    boolean more
) {

    public PeekPage {
        Objects.requireNonNull(feed, "feed");
        Objects.requireNonNull(partition, "partition");
        Objects.requireNonNull(cursor, "cursor");
        entries = List.copyOf(Objects.requireNonNull(entries, "entries"));
        Objects.requireNonNull(nextCursor, "nextCursor");
    }

    public boolean isEmpty() {
        return entries.isEmpty();
    }
}
