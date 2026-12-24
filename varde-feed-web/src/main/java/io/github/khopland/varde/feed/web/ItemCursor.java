package io.github.khopland.varde.feed.web;

import java.time.DateTimeException;
import java.time.Instant;
import java.util.Comparator;
import java.util.Objects;

import io.github.khopland.varde.feed.source.CursorCodec;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Where a {@link WebFeedSource} is read from: after the item with this time and id, in order of
 * time and then id. Without an id it is a point in time, before every item at or after it.
 * Stored as the time in ISO-8601, a space and the id: {@code 2026-12-06T10:15:30Z urn:uuid:...}.
 */
@Experimental
public record ItemCursor(Instant time, String id) implements Comparable<ItemCursor> {

    /** Before every item, as far back as the feed goes. */
    public static final ItemCursor BEGINNING = new ItemCursor(Instant.MIN, "");
    static final CursorCodec<ItemCursor> CODEC = CursorCodec.of(ItemCursor::toString, ItemCursor::parse);
    private static final Comparator<ItemCursor> ORDER = Comparator.comparing(ItemCursor::time).thenComparing(ItemCursor::id);

    public ItemCursor {
        Objects.requireNonNull(time, "time");
        Objects.requireNonNull(id, "id");
    }

    @Override
    public int compareTo(ItemCursor other) {
        return ORDER.compare(this, other);
    }

    private static ItemCursor parse(String text) {
        String[] parts = text.split(" ", 2);
        try {
            return new ItemCursor(Instant.parse(parts[0]), parts.length > 1 ? parts[1] : "");
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("Not an item cursor, an ISO-8601 time and an id: '" + text + "'", e);
        }
    }

    @Override
    public String toString() {
        return id.isEmpty() ? time.toString() : time + " " + id;
    }
}
