package io.github.khopland.varde.feed.web;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * How the records of a {@link LogSource} are told apart in its bytes: a JSON Text Sequence
 * (RFC 7464), lines (NDJSON, JSON Lines), or a length before each record. Implement it for another
 * framing; {@link #next} finds a record from where one starts, and {@link #lastEnd}, if the
 * framing {@linkplain #readsBackwards() can}, where the last one ends, for {@link LogSource#latest}.
 */
public interface Framing {

    /**
     * The frame that starts at {@code from}, where a frame starts, in {@code bytes} up to
     * {@code to}: a record, or bytes to skip. Null if the frame isn't whole there, so more bytes
     * are read; at the log's end, null if it isn't whole yet.
     *
     * @param atEnd whether {@code to} is the end of the log as it is now, rather than of what was read of it
     */
    @Nullable Frame next(byte[] bytes, int from, int to, boolean atEnd);

    /**
     * Whether {@link #lastEnd} can find where records end going backwards. If not, finding the
     * latest record of a log reads it from its start. False unless overridden.
     */
    default boolean readsBackwards() {
        return false;
    }

    /**
     * Where the last whole frame in the last bytes of a log ends: an index into {@code tail}, or
     * -1 if no frame ends there. Called only if {@link #readsBackwards()}; -1 unless overridden.
     */
    default int lastEnd(byte[] tail) {
        return -1;
    }

    /**
     * A JSON Text Sequence (RFC 7464, {@code application/json-seq}): each record starts with RS
     * (0x1E) and ends with a line feed. A record at the end of the log is whole once it ends with
     * its line feed, so write each one whole. A record that doesn't end with a line feed before the
     * next RS was cut short, and is skipped with a warning, as are bytes before an RS.
     */
    static Framing jsonSeq() {
        return Framings.JSON_SEQ;
    }

    /**
     * Lines, such as NDJSON or JSON Lines: each record ends with a line feed (a carriage return
     * before it is dropped), the last one too: a line without one is still being written. Blank
     * lines are skipped.
     */
    static Framing lines() {
        return Framings.LINES;
    }

    /**
     * Each record after its length in bytes, as a four-byte big-endian number. Such a log can't be
     * read backwards, so {@link LogSource#latest} reads it from its start.
     */
    static Framing lengthPrefixed() {
        return Framings.LENGTH_PREFIXED;
    }

    /** A frame found by {@link #next}: a record, or bytes to skip. */
    final class Frame {

        private final int start;
        private final int end;
        private final int next;
        private final boolean record;
        private final @Nullable String skipped;

        private Frame(int start, int end, int next, boolean record, @Nullable String skipped) {
            if (start > end || end > next) {
                throw new IllegalArgumentException("A frame's record lies within it: start " + start + " <= end " + end + " <= next " + next);
            }
            this.start = start;
            this.end = end;
            this.next = next;
            this.record = record;
            this.skipped = skipped;
        }

        /** A record: its bytes are {@code [start, end)}, and the next frame starts at {@code next}. */
        public static Frame record(int start, int end, int next) {
            return new Frame(start, end, next, true, null);
        }

        /** Bytes that aren't a record, such as a blank line, skipped up to {@code next}. */
        public static Frame skip(int next) {
            return new Frame(next, next, next, false, null);
        }

        /** Bytes skipped up to {@code next} that should have been a record, which is logged as a warning. */
        public static Frame skip(int next, String why) {
            return new Frame(next, next, next, false, Objects.requireNonNull(why, "why"));
        }

        /** Where the record's bytes start. */
        public int start() {
            return start;
        }

        /** Where the record's bytes end. */
        public int end() {
            return end;
        }

        /** Where the next frame starts. */
        public int next() {
            return next;
        }

        /** Whether it is a record, rather than bytes skipped. */
        public boolean isRecord() {
            return record;
        }

        /** Why bytes that should have been a record were skipped. */
        public @Nullable String skipped() {
            return skipped;
        }

        @Override
        public String toString() {
            return record ? "Frame[" + start + ".." + end + ", next " + next + "]" : "Frame[skip to " + next + "]";
        }
    }
}
