package io.github.khopland.varde.feed;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;
import io.github.khopland.varde.feed.source.TimeSeekable;

/** A published feed's log, read for one sink. The cursor is the position of the last event sent. */
final class FeedLogSource<E> implements ReverseCursorSource<FeedEvent<E>, Long>, Bounded<FeedEvent<E>, Long>,
    TimeSeekable<Long>, Lag<Long> {

    private final FeedLogs logs;
    private final FeedPublication<E> publication;
    private final FeedSink<E> sink;

    FeedLogSource(FeedLogs logs, FeedPublication<E> publication, FeedSink<E> sink) {
        this.logs = Objects.requireNonNull(logs, "logs");
        this.publication = Objects.requireNonNull(publication, "publication");
        this.sink = Objects.requireNonNull(sink, "sink");
    }

    @Override
    public String description() {
        return "Published feed " + publication.name();
    }

    @Override
    public void open() throws Exception {
        sink.open();
    }

    @Override
    public void close() throws Exception {
        sink.close();
    }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.number();
    }

    @Override
    public Long beginning(String partition) {
        return logs.store().bounds(publication.name()).trimmed();
    }

    @Override
    public Long latest(String partition) {
        logs.number(publication.name(), 0);
        return logs.store().bounds(publication.name()).last();
    }

    @Override
    public Long at(String partition, Instant time) {
        logs.number(publication.name(), 0);
        return logs.store().positionAt(publication.name(), time);
    }

    @Override
    public Page<FeedEvent<E>, Long> read(String partition, Long cursor, int max) {
        logs.number(publication.name(), max + 1);
        FeedLogStore.Window window = logs.store().after(publication.name(), cursor, max + 1);
        if (cursor < window.trimmed()) {
            throw new IllegalStateException("Events " + (cursor + 1) + " to " + window.trimmed() + " of published feed '"
                + publication.name() + "' were deleted by its retention before they were read here. Reset to the beginning to go on"
                + " with the oldest event left, and consider a longer retention");
        }
        List<FeedLogStore.Row> rows = window.rows();
        if (rows.isEmpty()) {
            return Page.empty(cursor);
        }
        boolean more = rows.size() > max;
        List<FeedEvent<E>> events = logs.decode(publication, more ? rows.subList(0, max) : rows);
        return Page.of(events, events.getLast().position(), more);
    }

    @Override
    public Page<FeedEvent<E>, Long> readBackward(String partition, Long cursor, int max) {
        return readBackward(partition, cursor, null, max);
    }

    @Override
    public Page<FeedEvent<E>, Long> readBackward(String partition, Long cursor, @org.jspecify.annotations.Nullable Long stopAfter, int max) {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        if (stopAfter != null && cursor <= stopAfter) {
            return Page.empty(stopAfter);
        }
        logs.number(publication.name(), 0);
        FeedLogStore.Window window = stopAfter == null
            ? logs.store().beforeOrEqual(publication.name(), cursor, max + 1)
            : logs.store().beforeOrEqualAfter(publication.name(), cursor, stopAfter, max + 1);
        long floor = stopAfter == null ? window.trimmed() : Math.max(window.trimmed(), stopAfter);
        if (cursor <= floor) {
            return Page.empty(floor);
        }
        List<FeedLogStore.Row> rows = window.rows();
        if (rows.isEmpty()) {
            return Page.empty(stopAfter != null ? floor : cursor);
        }
        boolean more = rows.size() > max;
        List<FeedEvent<E>> events = logs.decode(publication, more ? rows.subList(0, max) : rows);
        long oldest = events.getLast().position();
        long next = Math.max(floor, oldest - 1);
        return Page.of(events, next, more && next > floor);
    }

    @Override
    public Long after(String partition, FeedEvent<E> entry) {
        return entry.position();
    }

    @Override
    public int compare(String partition, Long left, Long right) {
        return Long.compare(left, right);
    }

    @Override
    public long behind(String partition, Long cursor) {
        return logs.store().countAfter(publication.name(), cursor);
    }
}
