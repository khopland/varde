package io.github.khopland.varde.feed.web;

import org.jspecify.annotations.Nullable;

/** The framings {@link Framing} has. */
final class Framings {

    private static final byte RS = 0x1E;
    private static final byte LF = '\n';
    private static final byte CR = '\r';

    static final Framing JSON_SEQ = new Framing() {
        @Override
        public Framing.@Nullable Frame next(byte[] bytes, int from, int to, boolean atEnd) {
            if (bytes[from] != RS) {
                int rs = indexOf(bytes, RS, from, to);
                int skipped = rs < 0 ? to : rs;
                for (int i = from; i < skipped; i++) {
                    if (!isSpace(bytes[i])) {
                        return Framing.Frame.skip(skipped, "bytes outside a record, before its RS");
                    }
                }
                return Framing.Frame.skip(skipped);
            }
            int next = indexOf(bytes, RS, from + 1, to);
            if (next < 0) {
                if (!atEnd || to == from + 1 || bytes[to - 1] != LF) {
                    return null;
                }
                next = to;
            } else if (bytes[next - 1] != LF) {
                return next == from + 1 ? Framing.Frame.skip(next) : Framing.Frame.skip(next, "a record cut short: no line feed before the next RS");
            }
            int start = from + 1;
            int end = next;
            while (start < end && isSpace(bytes[start])) {
                start++;
            }
            while (end > start && isSpace(bytes[end - 1])) {
                end--;
            }
            return start == end ? Framing.Frame.skip(next) : Framing.Frame.record(start, end, next);
        }

        @Override
        public boolean readsBackwards() {
            return true;
        }

        @Override
        public int lastEnd(byte[] tail) {
            int rs = lastIndexOf(tail, RS);
            if (rs < 0) {
                return -1;
            }
            return tail.length > rs + 1 && tail[tail.length - 1] == LF ? tail.length : rs;
        }

        @Override
        public String toString() {
            return "Framing.jsonSeq()";
        }
    };

    static final Framing LINES = new Framing() {
        @Override
        public Framing.@Nullable Frame next(byte[] bytes, int from, int to, boolean atEnd) {
            int lf = indexOf(bytes, LF, from, to);
            if (lf < 0) {
                return null;
            }
            int end = lf > from && bytes[lf - 1] == CR ? lf - 1 : lf;
            for (int i = from; i < end; i++) {
                if (!isSpace(bytes[i])) {
                    return Framing.Frame.record(from, end, lf + 1);
                }
            }
            return Framing.Frame.skip(lf + 1);
        }

        @Override
        public boolean readsBackwards() {
            return true;
        }

        @Override
        public int lastEnd(byte[] tail) {
            int lf = lastIndexOf(tail, LF);
            return lf < 0 ? -1 : lf + 1;
        }

        @Override
        public String toString() {
            return "Framing.lines()";
        }
    };

    static final Framing LENGTH_PREFIXED = new Framing() {
        @Override
        public Framing.@Nullable Frame next(byte[] bytes, int from, int to, boolean atEnd) {
            if (to - from < 4) {
                return null;
            }
            long length = ((bytes[from] & 0xFFL) << 24) | ((bytes[from + 1] & 0xFFL) << 16) | ((bytes[from + 2] & 0xFFL) << 8) | (bytes[from + 3] & 0xFFL);
            if (length > Integer.MAX_VALUE - 8) {
                throw new IllegalStateException("A record's length, " + length + ", is more than a record can be");
            }
            if (to - from - 4 < length) {
                return null;
            }
            int end = from + 4 + (int) length;
            return Framing.Frame.record(from + 4, end, end);
        }

        @Override
        public String toString() {
            return "Framing.lengthPrefixed()";
        }
    };

    private Framings() {
    }

    private static boolean isSpace(byte b) {
        return b == ' ' || b == '\t' || b == LF || b == CR;
    }

    private static int indexOf(byte[] bytes, byte b, int from, int to) {
        for (int i = from; i < to; i++) {
            if (bytes[i] == b) {
                return i;
            }
        }
        return -1;
    }

    private static int lastIndexOf(byte[] bytes, byte b) {
        for (int i = bytes.length - 1; i >= 0; i--) {
            if (bytes[i] == b) {
                return i;
            }
        }
        return -1;
    }
}
