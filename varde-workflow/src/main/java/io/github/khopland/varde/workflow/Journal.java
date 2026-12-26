package io.github.khopland.varde.workflow;

import io.github.khopland.varde.workflow.Values.Stored;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.zip.Deflater;
import java.util.zip.InflaterInputStream;
import org.jspecify.annotations.Nullable;

/**
 * What a run has done and received in its current generation, in the order it did. Steps are found by their path. What a
 * run received has a path that starts with a slash, which no step has.
 *
 * <p>The column {@code journal} has chunks with the newest first, so that Postgres logs only the new one when a run adds to
 * it. A chunk is its format, its length and its entries; an entry replaces an older one of the same path. When they take too
 * much room in the row, they become one chunk in the next of the columns {@code part1} to {@code part6}. Postgres stores
 * those elsewhere and writes one only when it changes. When all are taken, the last few and the new one become one.
 */
final class Journal {

    private static final String SIGNALS = "/signal/";
    private static final String CHILDREN = "/child/";
    private static final String STATES = "/state/";
    /** What a message has as its path that cancels a run. The reason is its value. */
    static final String CANCEL = "/cancel";
    /** Separates the path of a step from the name of a value that it registered. */
    static final char VALUE = '\n';
    private static final int PLAIN = 1;
    private static final int DEFLATED = 2;
    /** Chunks from this size on are compressed. */
    private static final int WORTH_IT = 256;
    /** How many bytes stay in the row: Postgres moves columns out of a row that exceeds 2 kB. */
    private static final int ROOM = 1_200;
    static final int PARTS = 6;
    private static final List<String> CONTENT_TYPES = List.of("", "null", "text", "json", "empty", "bin");
    private static final byte[] NONE = {};
    private static final Base64.Encoder ID = Base64.getUrlEncoder().withoutPadding();

    /** Begins the name of what a {@link Flow} records, which says where in the code that was. */
    static final char SOURCE = '@';

    /** {@code name} says more than the path, {@code ref} is the path of the signal that ended a wait, or its dedup key. */
    record Entry(String path, EventKind kind, StepStatus status, Instant at, int durationMs, @Nullable String name,
                 @Nullable Stored value, @Nullable String ref) {

        Entry(String path, EventKind kind, StepStatus status, Instant at, @Nullable Stored value) {
            this(path, kind, status, at, 0, null, value, null);
        }

        String text() {
            return value == null ? "" : value.text();
        }

        /** When a wait or timer ends. */
        Instant deadline() {
            return Instant.ofEpochMilli(Long.parseLong(text()));
        }

        Entry at(String newPath) {
            return new Entry(newPath, kind, status, at, durationMs, name, value, ref);
        }

        Entry with(StepStatus newStatus, @Nullable Stored newValue, @Nullable String newRef) {
            return new Entry(path, kind, newStatus, at, durationMs, name, newValue, newRef);
        }

        /** The line of code that made a {@link Flow} record this, or null if nothing did. */
        @Nullable String source() {
            return name != null && !name.isEmpty() && name.charAt(0) == SOURCE && kind != EventKind.COMPENSATION && !isSignal()
                ? name.substring(1) : null;
        }

        boolean isDone() {
            return status != StepStatus.PENDING;
        }

        boolean isSignal() {
            return path.startsWith(SIGNALS);
        }

        boolean isState() {
            return path.startsWith(STATES);
        }

        /** Whether the run received or published this, so that it does not belong to a step. */
        boolean isLoose() {
            return isSignal() || isState() || path.startsWith(CHILDREN);
        }
    }

    /** What one column has, and how many bytes that takes. */
    private record Part(List<Entry> entries, int size) {
        static final Part EMPTY = new Part(List.of(), 0);
    }

    /**
     * How to save {@code unsaved} new entries: {@code bytes} go in front of those in the row, or they become the part with
     * the number {@code at}, and what is in the row and in later parts goes away.
     */
    @SuppressWarnings("ArrayRecordComponent")
    record Chunk(byte[] bytes, @Nullable Integer at, Part part, int unsaved) {
        static final Chunk EMPTY = new Chunk(NONE, null, Part.EMPTY, 0);
    }

    private final Map<String, Entry> entries = new LinkedHashMap<>();
    private final Map<String, List<Entry>> values = new HashMap<>();
    private final Map<String, Entry> signals = new LinkedHashMap<>();
    private final Set<String> used = new HashSet<>();
    private final List<Entry> unsaved = new ArrayList<>();
    /** The last one is in the row. */
    private final List<Part> parts = new ArrayList<>();

    /** Reads the parts, of which the last one is in the row. */
    static Journal read(List<byte[]> parts) {
        Journal journal = new Journal();
        parts.forEach(bytes -> journal.parts.add(new Part(decode(bytes), bytes.length)));
        journal.parts.forEach(part -> part.entries().forEach(journal::put));
        return journal;
    }

    /** A journal with only {@code entries}, which replaces the one in the row. */
    static Journal of(Collection<Entry> entries) {
        Journal journal = new Journal();
        entries.forEach(journal::put);
        journal.parts.add(new Part(List.copyOf(entries), ROOM + 1)); // too much for the row, so all of it is written
        return journal;
    }

    /** Before the path of a step that was undone. */
    static final String UNDONE = "/comp/";

    static String signalPath(long taskId) {
        return SIGNALS + taskId;
    }

    static String childPath(String id) {
        return CHILDREN + id;
    }

    /** The short form of a run id that entries hold. */
    static String shortId(UUID id) {
        return ID.encodeToString(ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
            .putLong(id.getLeastSignificantBits()).array());
    }

    static UUID longId(String id) {
        ByteBuffer bytes = ByteBuffer.wrap(Base64.getUrlDecoder().decode(id));
        return new UUID(bytes.getLong(), bytes.getLong());
    }

    static String statePath(String name) {
        return STATES + name;
    }

    static long taskOf(Entry signal) {
        return Long.parseLong(signal.path().substring(SIGNALS.length()));
    }

    static String stateOf(Entry state) {
        return state.path().substring(STATES.length());
    }

    /**
     * What is left of {@code all}, where branches of a {@link Flow} that end together have not ended if they lost some of what
     * they had done. A race can then have another winner, and a loop goes on with its other items.
     */
    static List<Entry> reopened(List<Entry> all, List<Entry> left) {
        Set<String> paths = new HashSet<>();
        left.forEach(entry -> paths.add(entry.path()));
        List<String> gone = all.stream().filter(entry -> !entry.isLoose() && entry.kind() != EventKind.COMPENSATION)
            .map(Entry::path).filter(path -> !paths.contains(path)).toList();
        return left.stream().map(entry -> entry.kind() == EventKind.PARALLEL && entry.source() != null && entry.ref() != null
            && gone.stream().anyMatch(path -> path.startsWith(entry.path() + "/") || path.startsWith(entry.path() + "["))
                ? entry.with(StepStatus.PENDING, null, entry.ref()) : entry).toList();
    }

    /** The path of the step that an entry belongs to, where that is another one than its own. */
    static String stepOf(Entry entry) {
        int end = entry.path().indexOf(VALUE);
        return end < 0 ? entry.path() : entry.path().substring(0, end);
    }

    private void put(Entry entry) {
        entries.put(entry.path(), entry);
        int step = entry.path().indexOf(VALUE);
        if (step >= 0) {
            values.computeIfAbsent(entry.path().substring(0, step), _ -> new ArrayList<>()).add(entry);
        }
        if (entry.isSignal()) {
            signals.put(entry.path(), entry);
        } else if (entry.ref() != null) {
            used.add(entry.ref());
        }
    }

    synchronized void add(Entry entry) {
        put(entry);
        unsaved.add(entry);
    }

    /** Takes back a step that could not be saved. */
    synchronized void remove(List<Entry> step) {
        unsaved.removeAll(step);
        step.forEach(entry -> {
            entries.remove(entry.path());
            values.remove(entry.path());
        });
    }

    synchronized @Nullable Entry get(String path) {
        return entries.get(path);
    }

    /** The values that a step registered besides its result. */
    synchronized List<Entry> valuesOf(String path) {
        return List.copyOf(values.getOrDefault(path, List.of()));
    }

    synchronized List<Entry> entries() {
        return List.copyOf(entries.values());
    }

    synchronized List<Entry> entries(Predicate<Entry> filter) {
        return entries.values().stream().filter(filter).toList();
    }

    /** Signals that no wait has taken, oldest first. */
    synchronized List<Entry> openSignals() {
        return signals.values().stream().filter(e -> e.status() == StepStatus.OK && !used.contains(e.path())).toList();
    }

    /** Takes a signal, unless another branch of the run already has. */
    synchronized boolean take(Entry signal) {
        return used.add(signal.path());
    }

    synchronized boolean hasReceived(String signal, @Nullable String dedupKey) {
        return dedupKey != null
            && signals.values().stream().anyMatch(e -> signal.equals(e.name()) && dedupKey.equals(e.ref()));
    }

    synchronized Chunk unsaved() {
        int last = parts.size() - 1;
        byte[] added = encode(unsaved);
        int size = parts.getLast().size() + added.length;
        if (size <= ROOM) {
            return new Chunk(added, null, new Part(merged(last), size), unsaved.size());
        }
        int at = last;
        if (last == PARTS) { // merge those that cost the least for each part that this leaves free
            double least = Double.MAX_VALUE;
            for (int i = PARTS - 1; i >= 0; i--) {
                size += parts.get(i).size();
                double cost = size / (PARTS - 0.5 - i);
                if (cost < least) {
                    least = cost;
                    at = i;
                }
            }
        }
        List<Entry> merged = merged(at);
        byte[] bytes = encode(merged);
        return new Chunk(bytes, at, new Part(merged, bytes.length), unsaved.size());
    }

    /** What the parts from {@code from} on and the unsaved entries have together. */
    private List<Entry> merged(int from) {
        Map<String, Entry> merged = new LinkedHashMap<>();
        parts.subList(from, parts.size()).forEach(part -> part.entries().forEach(e -> merged.put(e.path(), e)));
        unsaved.forEach(e -> merged.put(e.path(), e));
        return List.copyOf(merged.values());
    }

    synchronized void saved(Chunk chunk) {
        unsaved.subList(0, chunk.unsaved()).clear();
        Integer at = chunk.at();
        parts.subList(at == null ? parts.size() - 1 : at, parts.size()).clear();
        parts.add(chunk.part());
        if (at != null) {
            parts.add(Part.EMPTY);
        }
    }

    @SuppressWarnings("EnumOrdinal") // the order of the constants is part of the format
    static byte[] encode(Collection<Entry> entries) {
        if (entries.isEmpty()) {
            return NONE;
        }
        Writer body = new Writer();
        String previous = "";
        long time = 0;
        for (Entry e : entries) {
            Stored value = e.value();
            int type = value == null ? 0 : Math.max(0, CONTENT_TYPES.indexOf(value.contentType()));
            body.write(e.kind().ordinal() | (e.status().ordinal() << 4));
            body.write(flag(e.name(), 1) | flag(value, 2) | flag(value == null ? null : value.type(), 4) | flag(e.ref(), 8)
                | (e.durationMs() > 0 ? 16 : 0) | (type << 5));
            int shared = commonPrefix(previous, e.path());
            body.number(shared);
            body.text(e.path().substring(shared));
            long delta = e.at().toEpochMilli() - time;
            body.number((delta << 1) ^ (delta >> 63));
            if (e.name() != null) {
                body.text(e.name());
            }
            if (value != null) {
                if (value.type() != null) {
                    body.text(value.type());
                }
                if (type == 0) {
                    body.text(value.contentType());
                }
                body.bytes(value.bytes());
            }
            if (e.ref() != null) {
                body.text(e.ref());
            }
            if (e.durationMs() > 0) {
                body.number(e.durationMs());
            }
            previous = e.path();
            time += delta;
        }
        byte[] plain = body.toByteArray();
        byte[] deflated = plain.length < WORTH_IT ? plain : deflate(plain);
        Writer chunk = new Writer();
        chunk.write(deflated.length < plain.length ? DEFLATED : PLAIN);
        chunk.bytes(deflated.length < plain.length ? deflated : plain);
        return chunk.toByteArray();
    }

    private static byte[] deflate(byte[] data) {
        Deflater deflater = new Deflater(Deflater.BEST_SPEED);
        try {
            deflater.setInput(data);
            deflater.finish();
            byte[] out = new byte[data.length];
            int length = deflater.deflate(out);
            return deflater.finished() ? Arrays.copyOf(out, length) : data;
        } finally {
            deflater.end();
        }
    }

    private static byte[] inflate(byte[] data) {
        try (InflaterInputStream in = new InflaterInputStream(new ByteArrayInputStream(data))) {
            return in.readAllBytes();
        } catch (IOException e) {
            throw new CheckpointException("The journal is damaged", e);
        }
    }

    /** The entries of a sequence of chunks, oldest first. */
    @SuppressWarnings("EnumOrdinal")
    static List<Entry> decode(byte[] data) {
        List<Reader> chunks = new ArrayList<>();
        for (Reader in = new Reader(data); in.more();) {
            int format = in.read();
            if (format != PLAIN && format != DEFLATED) {
                throw new CheckpointException("The journal has format " + format + ", which this version of Varde cannot read");
            }
            byte[] chunk = in.bytes();
            chunks.addFirst(new Reader(format == PLAIN ? chunk : inflate(chunk)));
        }
        List<Entry> out = new ArrayList<>();
        for (Reader in : chunks) {
            String path = "";
            long time = 0;
            while (in.more()) {
                int what = in.read();
                int flags = in.read();
                path = path.substring(0, (int) in.number()) + in.text();
                long delta = in.number();
                time += (delta >>> 1) ^ -(delta & 1);
                String name = (flags & 1) != 0 ? in.text() : null;
                Stored value = null;
                if ((flags & 2) != 0) {
                    String type = (flags & 4) != 0 ? in.text() : null;
                    value = new Stored(type, flags >> 5 == 0 ? in.text() : CONTENT_TYPES.get(flags >> 5), in.bytes());
                }
                String ref = (flags & 8) != 0 ? in.text() : null;
                int duration = (flags & 16) != 0 ? (int) in.number() : 0;
                out.add(new Entry(path, EventKind.values()[what & 15], StepStatus.values()[what >> 4],
                    Instant.ofEpochMilli(time), duration, name, value, ref));
            }
        }
        return out;
    }

    private static int flag(@Nullable Object value, int bit) {
        return value == null ? 0 : bit;
    }

    private static int commonPrefix(String a, String b) {
        int n = Math.min(a.length(), b.length());
        int i = 0;
        while (i < n && a.charAt(i) == b.charAt(i)) {
            i++;
        }
        return i > 0 && Character.isHighSurrogate(b.charAt(i - 1)) ? i - 1 : i;
    }

    private static final class Writer extends ByteArrayOutputStream {
        void number(long value) {
            long rest = value;
            for (; (rest & ~0x7FL) != 0; rest >>>= 7) {
                write((int) ((rest & 0x7F) | 0x80));
            }
            write((int) rest);
        }

        void bytes(byte[] value) {
            number(value.length);
            writeBytes(value);
        }

        void text(String value) {
            bytes(value.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static final class Reader {
        private final byte[] data;
        private int at;

        Reader(byte[] data) {
            this.data = data;
        }

        boolean more() {
            return at < data.length;
        }

        int read() {
            return data[at++] & 0xFF;
        }

        long number() {
            long value = 0;
            for (int shift = 0;; shift += 7) {
                int b = read();
                value |= (long) (b & 0x7F) << shift;
                if (b < 0x80) {
                    return value;
                }
            }
        }

        byte[] bytes() {
            int length = (int) number();
            at += length;
            return Arrays.copyOfRange(data, at - length, at);
        }

        String text() {
            return new String(bytes(), StandardCharsets.UTF_8);
        }
    }
}
