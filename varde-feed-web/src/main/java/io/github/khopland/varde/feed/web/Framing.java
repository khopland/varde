package io.github.khopland.varde.feed.web;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** How the records of a {@link LogSource} are told apart in its bytes. */
@Experimental
public enum Framing {

    /**
     * Lines, such as NDJSON or JSON Lines. A last line without its line feed is still being written. Blank lines are
     * skipped.
     */
    LINES((byte) '\n', false),

    /**
     * A JSON Text Sequence (RFC 7464, {@code application/json-seq}): each record starts with RS (0x1E) and ends with a
     * line feed, so write each one whole. A record that doesn't end with a line feed before the next RS was cut short, and
     * is skipped with a warning, as are bytes before an RS.
     */
    JSON_SEQ((byte) 0x1E, true);

    /** A record from {@code start} to {@code end}, if there is one, perhaps why it is skipped, and where the next frame starts. */
    record Frame(int start, int end, @Nullable String skipped, int next) {}

    private final byte mark;
    private final boolean leads;

    Framing(byte mark, boolean leads) {
        this.mark = mark;
        this.leads = leads;
    }

    /** The frame that starts at {@code from}, or null if it isn't whole. {@code atEnd} says that nothing comes after it yet. */
    @Nullable Frame next(byte[] bytes, int from, boolean atEnd) {
        int next = from + 1;
        boolean started = !leads || bytes[from] == mark;
        while (next < bytes.length && bytes[leads ? next : next - 1] != mark) {
            next++;
        }
        boolean whole = leads ? next < bytes.length || (atEnd && bytes[next - 1] == '\n' && next > from + 1)
            : bytes[next - 1] == mark;
        if (started && !whole) {
            return null;
        }
        int start = started && leads ? from + 1 : from;
        int end = next;
        while (start < end && isSpace(bytes[start])) {
            start++;
        }
        while (end > start && isSpace(bytes[end - 1])) {
            end--;
        }
        if (start == end) {
            return new Frame(next, next, null, next);
        }
        if (!started || bytes[next - 1] != '\n') {
            return new Frame(next, next, started ? "a record cut short" : "bytes outside a record", next);
        }
        if (!leads) { // only the line's end isn't part of it
            start = from;
            end = next - (next - 2 >= from && bytes[next - 2] == '\r' ? 2 : 1);
        }
        return new Frame(start, end, null, next);
    }

    /** Where the last whole frame in the last bytes of a log ends, or -1 if none does. */
    int lastEnd(byte[] tail) {
        int last = tail.length - 1;
        while (last >= 0 && tail[last] != mark) {
            last--;
        }
        return !leads ? (last < 0 ? -1 : last + 1) : last >= 0 && tail.length > last + 1 && tail[tail.length - 1] == '\n' ? tail.length : last;
    }

    private static boolean isSpace(byte b) {
        return b == ' ' || b == '\t' || b == '\n' || b == '\r';
    }
}
