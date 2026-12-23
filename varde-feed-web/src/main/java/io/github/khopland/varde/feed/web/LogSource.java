package io.github.khopland.varde.feed.web;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.SeeksToLatest;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A log of records appended to bytes, read as a feed: an NDJSON or JSON Text Sequence file, or one served by HTTP range.
 *
 * <pre>{@code
 * LogSource.of(ByteLog.file(Path.of("/var/log/audit.ndjson")), Framing.LINES, EntryDecoder.text())
 * }</pre>
 *
 * <p>The cursor is a byte offset, where the next record starts. A read takes whole records only: one being written is
 * read once it is whole. A record that can't be decoded fails the read, which is retried, so the partition stops there
 * until the decoder is fixed or an operator seeks past it. A log shorter than the cursor, as after it was cut or
 * replaced, fails the read too, until an operator seeks.
 *
 * @param <E> what a record becomes
 */
@Experimental
public final class LogSource<E> implements CursorSource<LogSource.Entry<E>, Long>, Bounded<LogSource.Entry<E>, Long>,
    SeeksToLatest<Long> {

    /**
     * A record, with where it lies in its log.
     *
     * @param offset where it starts, in bytes: a dedup key for it
     * @param end    where it ends: a read from here starts with the next record
     */
    public record Entry<E>(long offset, long end, E value) {}

    /** How many chunks a read asks for, at most, before it hands back how far it came. */
    private static final int CHUNKS = 64;
    private static final Logger logger = LoggerFactory.getLogger(LogSource.class);

    private final ByteLog log;
    private final Framing framing;
    private final EntryDecoder<E> decoder;
    private final int chunkSize;
    private final int maxRecordSize;

    private LogSource(ByteLog log, Framing framing, EntryDecoder<E> decoder, int chunkSize, int maxRecordSize) {
        if (chunkSize < 1 || maxRecordSize < chunkSize) {
            throw new IllegalArgumentException("Sizes must be 1 <= chunkSize <= maxRecordSize, not " + chunkSize + " and " + maxRecordSize);
        }
        this.log = Objects.requireNonNull(log, "log");
        this.framing = Objects.requireNonNull(framing, "framing");
        this.decoder = Objects.requireNonNull(decoder, "decoder");
        this.chunkSize = chunkSize;
        this.maxRecordSize = maxRecordSize;
    }

    /** Reads 64 KiB at a time, and records of up to 16 MiB. */
    public static <E> LogSource<E> of(ByteLog log, Framing framing, EntryDecoder<E> decoder) {
        return new LogSource<>(log, framing, decoder, 64 * 1024, 16 * 1024 * 1024);
    }

    /**
     * This source with other sizes.
     *
     * @param chunkSize     how many bytes to ask the log for at a time; more for a record that doesn't fit
     * @param maxRecordSize how large a record may be, with its framing; a larger one stops the partition
     */
    public LogSource<E> withSizes(int chunkSize, int maxRecordSize) {
        return new LogSource<>(log, framing, decoder, chunkSize, maxRecordSize);
    }

    @Override
    public String description() {
        return log.toString();
    }

    @Override
    public void close() {
        log.close();
    }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.of(offset -> Long.toString(offset), text -> check(CursorCodec.number().decode(text)));
    }

    private static long check(long offset) {
        if (offset < 0) {
            throw new IllegalArgumentException("An offset is 0 or more, not " + offset);
        }
        return offset;
    }

    @Override
    public Long beginning(String partition) {
        return 0L;
    }

    @Override
    public Page<Entry<E>, Long> read(String partition, Long cursor, int max) throws Exception {
        List<Entry<E>> entries = new ArrayList<>();
        long position = check(cursor);
        int size = chunkSize;
        for (int chunks = 0; chunks < CHUNKS; chunks++) {
            byte[] bytes = log.read(position, size);
            boolean atEnd = bytes.length < size;
            int at = 0;
            Framing.Frame frame = null;
            while (at < bytes.length && entries.size() < max && (frame = framing.next(bytes, at, atEnd)) != null) {
                if (frame.start() < frame.end()) {
                    entries.add(new Entry<>(position + at, position + frame.next(),
                        decoder.decode(Arrays.copyOfRange(bytes, frame.start(), frame.end()))));
                } else if (frame.skipped() != null) {
                    logger.warn("Skipped bytes {} to {} of {}: {}", position + at, position + frame.next(), log, frame.skipped());
                }
                at = frame.next();
            }
            position += at;
            if (atEnd || entries.size() >= max) {
                return Page.of(entries, position, entries.size() >= max && (at < bytes.length || !atEnd));
            }
            size = at > 0 ? size : larger(size, position);
        }
        return Page.more(entries, position);
    }

    private int larger(int size, long position) {
        if (size >= maxRecordSize) {
            throw new IllegalStateException("No record ends in the " + size + " bytes at offset " + position + " of " + log
                + ": one is larger than the most it may be, or the log isn't framed as " + framing);
        }
        return (int) Math.min(2L * size, maxRecordSize);
    }

    /** Where the last whole record ends now, found from the log's end. */
    @Override
    public Long latest(String partition) throws Exception {
        long length = log.length();
        for (int size = chunkSize; ; size = larger(size, length - size)) {
            long from = Math.max(0, length - size);
            int end = framing.lastEnd(log.read(from, (int) (length - from)));
            if (end >= 0 || from == 0) {
                return from + Math.max(0, end);
            }
        }
    }

    @Override
    public Long after(String partition, Entry<E> entry) {
        return entry.end();
    }
}
