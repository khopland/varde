package io.github.khopland.varde.feed.web;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * A record of a {@link LogSource}, decoded, with where it lies in its log.
 *
 * @param <E> what the record was decoded to
 */
public final class Framed<E> {

    private final long offset;
    private final long end;
    private final E value;

    private Framed(long offset, long end, E value) {
        if (offset < 0 || end <= offset) {
            throw new IllegalArgumentException("A record starts at offset 0 or later and ends after it starts, not " + offset + ".." + end);
        }
        this.offset = offset;
        this.end = end;
        this.value = Objects.requireNonNull(value, "value");
    }

    /** A record, as a test of a feed's routing may need one. */
    public static <E> Framed<E> of(long offset, long end, E value) {
        return new Framed<>(offset, end, value);
    }

    /** Where its framing starts in the log, in bytes: a dedup key for it, with the partition. */
    public long offset() {
        return offset;
    }

    /** Where its framing ends: a read from here starts with the next record. */
    public long end() {
        return end;
    }

    /** The record, decoded. */
    public E value() {
        return value;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof Framed<?> that && offset == that.offset && end == that.end && value.equals(that.value);
    }

    @Override
    public int hashCode() {
        return Objects.hash(offset, end, value);
    }

    @Override
    public String toString() {
        return "Framed[" + offset + ".." + end + ": " + value + "]";
    }
}
