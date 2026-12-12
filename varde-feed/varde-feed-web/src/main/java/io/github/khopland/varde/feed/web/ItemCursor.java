package io.github.khopland.varde.feed.web;

import java.time.DateTimeException;
import java.time.Instant;
import java.util.Comparator;
import java.util.Objects;

import io.github.khopland.varde.feed.source.CursorCodec;

import org.jspecify.annotations.Nullable;

/**
 * Where a {@link WebFeedSource} is read from: after the item with this time and id, in order of
 * time and then id. A cursor with no id is a point in time, before every item at or after it.
 * Stored as the time in ISO-8601, a space and the id: {@code 2026-12-06T10:15:30Z urn:uuid:...}.
 */
public final class ItemCursor implements Comparable<ItemCursor> {

    /** Before every item, as far back as the feed goes. */
    public static final ItemCursor BEGINNING = new ItemCursor(Instant.MIN, "");

    /** How cursors are stored as text. */
    public static final CursorCodec<ItemCursor> CODEC = CursorCodec.of(ItemCursor::toText, ItemCursor::parse);

    private static final Comparator<ItemCursor> ORDER = Comparator.comparing(ItemCursor::time).thenComparing(ItemCursor::id);

    private final Instant time;
    private final String id;

    private ItemCursor(Instant time, String id) {
        this.time = Objects.requireNonNull(time, "time");
        this.id = Objects.requireNonNull(id, "id");
    }

    /** After the item with this time and id. */
    public static ItemCursor of(Instant time, String id) {
        return new ItemCursor(time, id);
    }

    /** Before every item at or after this time. */
    public static ItemCursor at(Instant time) {
        return new ItemCursor(time, "");
    }

    /** The time of the item it is after, or the point in time. */
    public Instant time() {
        return time;
    }

    /** The id of the item it is after; empty for a point in time. */
    public String id() {
        return id;
    }

    /** Whether it is after an item read, rather than a point in time. */
    public boolean afterItem() {
        return !id.isEmpty();
    }

    @Override
    public int compareTo(ItemCursor other) {
        return ORDER.compare(this, other);
    }

    /** Whether an item comes after this cursor. */
    boolean before(FeedItem item) {
        int byTime = item.time().compareTo(time);
        return byTime > 0 || (byTime == 0 && item.id().compareTo(id) > 0);
    }

    private String toText() {
        return id.isEmpty() ? time.toString() : time + " " + id;
    }

    private static ItemCursor parse(String text) {
        int space = text.indexOf(' ');
        String time = space < 0 ? text : text.substring(0, space);
        try {
            return new ItemCursor(Instant.parse(time), space < 0 ? "" : text.substring(space + 1));
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("Not an item cursor, an ISO-8601 time and an id: '" + text + "'", e);
        }
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof ItemCursor that && time.equals(that.time) && id.equals(that.id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(time, id);
    }

    @Override
    public String toString() {
        return toText();
    }
}
