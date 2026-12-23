package io.github.khopland.varde.feed;

import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** A place in a partition of a feed, to {@linkplain FeedClient#seek seek}, peek at or replay from. */
@Experimental
public sealed interface Position {

    /** Before the oldest entry. */
    Position BEGINNING = new Named("beginning");
    /** After the newest entry. */
    Position LATEST = new Named("latest");
    /** Where the feed is. */
    Position CURRENT = new Named("current");

    record Named(String name) implements Position {
        @Override
        public String toString() {
            return name;
        }
    }

    record Cursor(String cursor) implements Position {
        public Cursor {
            Objects.requireNonNull(cursor, "cursor");
        }

        @Override
        public String toString() {
            return cursor;
        }
    }

    record Time(Instant time) implements Position {
        public Time {
            Objects.requireNonNull(time, "time");
        }

        @Override
        public String toString() {
            return time.toString();
        }
    }

    /** Where a cursor of the source is, in the text its codec writes. */
    static Position cursor(String cursor) {
        return new Cursor(cursor);
    }

    /** Before the first entry from this time or later, if the source can find it. */
    static Position at(Instant time) {
        return new Time(time);
    }

    /**
     * The position a request names: a cursor, else a time, else {@code beginning}, {@code latest} or {@code current}.
     * Blank text counts as absent.
     *
     * @throws IllegalArgumentException if none is given, or the name is unknown
     */
    static Position of(@Nullable String cursor, @Nullable Instant time, @Nullable String name) {
        if (cursor != null && !cursor.isBlank()) {
            return cursor(cursor);
        }
        if (time != null) {
            return at(time);
        }
        return switch (name == null ? "" : name.trim().toLowerCase(Locale.ROOT)) {
            case "beginning" -> BEGINNING;
            case "latest" -> LATEST;
            case "current" -> CURRENT;
            case "" -> throw new IllegalArgumentException("A cursor, a time or a position is required");
            default -> throw new IllegalArgumentException("A position is 'beginning', 'latest' or 'current', not '" + name + "'");
        };
    }
}
