package io.github.khopland.varde.feed.source;

import java.util.List;
import java.util.Objects;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * A page of entries returned by {@link CursorSource#read}, oldest first, with the cursor after the
 * last entry and whether more entries are immediately available.
 */
@Experimental
public record Page<E, C>(List<E> entries, C next, boolean more) {

    public Page {
        entries = List.copyOf(Objects.requireNonNull(entries, "entries"));
        Objects.requireNonNull(next, "next");
    }

    public static <E, C> Page<E, C> of(List<E> entries, C next, boolean more) {
        return new Page<>(entries, next, more);
    }

    public static <E, C> Page<E, C> more(List<E> entries, C next) {
        return new Page<>(entries, next, true);
    }

    public static <E, C> Page<E, C> last(List<E> entries, C next) {
        return new Page<>(entries, next, false);
    }

    public static <E, C> Page<E, C> empty(C cursor) {
        return new Page<>(List.of(), cursor, false);
    }

    public boolean isEmpty() {
        return entries.isEmpty();
    }
}
