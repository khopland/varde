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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A log of records appended to bytes, read as a feed: a JSON Text Sequence or NDJSON file, or
 * one served by HTTP range. Where the bytes come from ({@link ByteLog}), how records are told
 * apart in them ({@link Framing}) and what a record becomes ({@link EntryDecoder}) are chosen
 * apart.
 *
 * <pre>{@code
 * LogSource<String> audit = LogSource.builder(ByteLog.file(Path.of("/var/log/audit.json-seq")),
 *     Framing.jsonSeq(), EntryDecoder.text()).build();
 * Feeds.of(Feed.builder("audit", audit)
 *     .into(AUDIT, record -> Creation.of("audit", record.value()).withDedupKey(Long.toString(record.offset())))
 *     .build());
 * }</pre>
 *
 * <p>The cursor is a byte offset, where the next record's framing starts, so the source is
 * {@link Bounded} (partitions can be replayed) and {@link SeeksToLatest}. A read takes whole records only: one being written is read
 * once it is whole. A record that can't be decoded fails the read, which is retried, so the
 * partition stops there until the decoder is fixed or an operator seeks past it. A log shorter
 * than the cursor, as after it was cut or replaced, fails the read too, until an operator seeks.
 *
 * @param <E> what a record becomes
 */
public final class LogSource<E> implements CursorSource<Framed<E>, Long>, Bounded<Framed<E>, Long>, SeeksToLatest<Long> {

    /** How many bytes a read asks for at a time unless set: 64 KiB. */
    public static final int DEFAULT_CHUNK_SIZE = 64 * 1024;
    /** How large a record may be unless set: 16 MiB. */
    public static final int DEFAULT_MAX_RECORD_SIZE = 16 * 1024 * 1024;

    private static final Logger LOGGER = LoggerFactory.getLogger(LogSource.class);
    /** How many chunks a read skips, finding no record in them, before it hands back how far it came. */
    private static final int SKIPPED_CHUNKS = 64;
    /** Room for a frame's framing around its record. */
    private static final int FRAMING = 64;

    private static final CursorCodec<Long> OFFSETS = CursorCodec.of(
        offset -> CursorCodec.number().encode(checkOffset(offset)), text -> checkOffset(CursorCodec.number().decode(text)));

    private final ByteLog log;
    private final Framing framing;
    private final EntryDecoder<E> decoder;
    private final int chunkSize;
    private final int maxChunk;

    private LogSource(Builder<E> builder) {
        this.log = builder.log;
        this.framing = builder.framing;
        this.decoder = builder.decoder;
        this.chunkSize = Math.min(builder.chunkSize, builder.maxRecordSize + FRAMING);
        this.maxChunk = builder.maxRecordSize + FRAMING;
    }

    /** Starts a source reading records framed so from a log, decoded so. */
    public static <E> Builder<E> builder(ByteLog log, Framing framing, EntryDecoder<E> decoder) {
        return new Builder<>(log, framing, decoder);
    }

    /** The log read. */
    public ByteLog log() {
        return log;
    }

    /** Its log's {@link ByteLog#description()}. */
    @Override
    public String description() {
        return log.description();
    }

    @Override
    public List<String> partitions() throws Exception {
        return log.partitions();
    }

    @Override
    public void open() throws Exception {
        log.open();
    }

    @Override
    public void close() throws Exception {
        log.close();
    }

    /** Byte offsets: 0 or more. */
    @Override
    public CursorCodec<Long> cursors() {
        return OFFSETS;
    }

    /** {@code offset}, or a failure if it is none. */
    static long checkOffset(long offset) {
        if (offset < 0) {
            throw new IllegalArgumentException("An offset is 0 or more, not " + offset);
        }
        return offset;
    }

    /** Offset 0. */
    @Override
    public Long beginning(String partition) {
        return 0L;
    }

    @Override
    public Page<Framed<E>, Long> read(String partition, Long cursor, int max) throws Exception {
        long position = checkOffset(cursor);
        List<Framed<E>> records = new ArrayList<>();
        int chunk = chunkSize;
        boolean more = false;
        long skipped = 0;
        while (true) {
            byte[] bytes = log.read(partition, position, chunk);
            boolean atEnd = bytes.length < chunk;
            int at = 0;
            while (records.size() < max && at < bytes.length) {
                Framing.Frame frame = framing.next(bytes, at, bytes.length, atEnd);
                if (frame == null) {
                    break;
                }
                checkFrame(frame, at, bytes.length);
                if (frame.isRecord()) {
                    E value = decoder.decode(Arrays.copyOfRange(bytes, frame.start(), frame.end()));
                    records.add(Framed.of(position + at, position + frame.next(), Objects.requireNonNull(value, "decoded record")));
                } else {
                    skipped += frame.next() - at;
                    if (frame.skipped() != null) {
                        LOGGER.warn("Skipped bytes {} to {} of partition {} of {}: {}", position + at, position + frame.next(), partition, log, frame.skipped());
                    }
                }
                at = frame.next();
            }
            position += at;
            if (records.size() >= max) {
                more = at < bytes.length || !atEnd;
                break;
            }
            if (at == 0) {
                if (atEnd) {
                    break;
                }
                if (chunk >= maxChunk) {
                    throw new IllegalStateException("No whole record in the " + chunk + " bytes from offset " + position + " of partition "
                        + partition + " of " + log + ": a record is larger than the most it may be, or the log isn't framed with " + framing);
                }
                chunk = (int) Math.min((long) chunk * 2, maxChunk);
            } else if (atEnd) {
                break;
            } else if (skipped >= (long) chunkSize * SKIPPED_CHUNKS) {
                // A long stretch without records: the cursor moves past it, and the next read goes on from there.
                more = true;
                break;
            }
        }
        return Page.of(records, position, more);
    }

    private void checkFrame(Framing.Frame frame, int at, int length) {
        if (frame.next() <= at || frame.next() > length || (frame.isRecord() && frame.start() < at)) {
            throw new IllegalStateException(framing + " found " + frame + " from " + at + " in " + length + " bytes");
        }
    }

    /** {@link Framed#end()}. */
    @Override
    public Long after(String partition, Framed<E> entry) {
        return entry.end();
    }

    @Override
    public int compare(String partition, Long left, Long right) {
        return Long.compare(left, right);
    }

    /**
     * Where the last whole record of the log ends now: found from the log's end if the framing
     * {@linkplain Framing#readsBackwards() can}, or else by reading the log from its start.
     */
    @Override
    public Long latest(String partition) throws Exception {
        return framing.readsBackwards() ? lastEnd(partition) : end(partition);
    }

    private long lastEnd(String partition) throws Exception {
        long length = log.length(partition);
        if (length <= 0) {
            return 0L;
        }
        int window = chunkSize;
        while (true) {
            long from = Math.max(0, length - window);
            byte[] tail = log.read(partition, from, (int) (length - from));
            int end = framing.lastEnd(tail);
            if (end >= 0) {
                return from + end;
            }
            if (from == 0) {
                return 0L;
            }
            if (window >= maxChunk) {
                throw new IllegalStateException("No record ends in the last " + window + " bytes of partition " + partition + " of " + log);
            }
            window = (int) Math.min((long) window * 2, maxChunk);
        }
    }

    /** Walks the frames from the start of the log, without decoding them. */
    private long end(String partition) throws Exception {
        long position = 0;
        int chunk = chunkSize;
        while (true) {
            byte[] bytes = log.read(partition, position, chunk);
            boolean atEnd = bytes.length < chunk;
            int at = 0;
            while (at < bytes.length) {
                Framing.Frame frame = framing.next(bytes, at, bytes.length, atEnd);
                if (frame == null) {
                    break;
                }
                checkFrame(frame, at, bytes.length);
                at = frame.next();
            }
            position += at;
            if (at == 0 && !atEnd) {
                if (chunk >= maxChunk) {
                    throw new IllegalStateException("No whole record in the " + chunk + " bytes from offset " + position + " of partition "
                        + partition + " of " + log);
                }
                chunk = (int) Math.min((long) chunk * 2, maxChunk);
            } else if (atEnd) {
                return position;
            }
        }
    }

    @Override
    public String toString() {
        return "LogSource[" + log + ", " + framing + "]";
    }

    /**
     * Sets up a {@link LogSource}.
     *
     * @param <E> what a record becomes
     */
    public static final class Builder<E> {

        private final ByteLog log;
        private final Framing framing;
        private final EntryDecoder<E> decoder;
        private int chunkSize = DEFAULT_CHUNK_SIZE;
        private int maxRecordSize = DEFAULT_MAX_RECORD_SIZE;

        private Builder(ByteLog log, Framing framing, EntryDecoder<E> decoder) {
            this.log = Objects.requireNonNull(log, "log");
            this.framing = Objects.requireNonNull(framing, "framing");
            this.decoder = Objects.requireNonNull(decoder, "decoder");
        }

        /** How many bytes a read asks the log for at a time; more for a record that doesn't fit. 64 KiB unless set. */
        public Builder<E> chunkSize(int bytes) {
            if (bytes < 16) {
                throw new IllegalArgumentException("A read asks for at least 16 bytes, not " + bytes);
            }
            this.chunkSize = bytes;
            return this;
        }

        /** How large a record may be; a larger one stops the partition. 16 MiB unless set. */
        public Builder<E> maxRecordSize(int bytes) {
            if (bytes < 1 || bytes > Integer.MAX_VALUE - FRAMING) {
                throw new IllegalArgumentException("A record may be 1 byte to 2 GiB, not " + bytes);
            }
            this.maxRecordSize = bytes;
            return this;
        }

        /** The source. */
        public LogSource<E> build() {
            return new LogSource<>(this);
        }
    }
}
