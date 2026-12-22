package io.github.khopland.varde.feed;

import java.time.Instant;
import java.util.List;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;
import io.github.khopland.varde.feed.source.TimeSeekable;

import org.jspecify.annotations.Nullable;

/** A published feed's log, read for one sink. The cursor is the position of the last event sent. */
record FeedLogSource<E>(FeedLogs.Log<E> log, FeedSink<E> sink)
    implements ReverseCursorSource<FeedEvent<E>, Long>, Bounded<FeedEvent<E>, Long>, TimeSeekable<Long>, Lag<Long> {

    @Override
    public String description() {
        return "Published feed " + log.publication.name();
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
        return log.events(0, 0, 0, false, 0).trimmed();
    }

    @Override
    public Long latest(String partition) {
        // The state read with the numbering is from after it
        return log.events(0, 0, 0, false, FeedStore.NUMBER_ALL).last();
    }

    @Override
    public Long at(String partition, Instant time) {
        return log.positionAt(time);
    }

    @Override
    public Page<FeedEvent<E>, Long> read(String partition, Long cursor, int max) {
        FeedStore.Events read = log.events(cursor, Long.MAX_VALUE, max + 1, false, max + 1);
        if (cursor < read.trimmed()) {
            throw new IllegalStateException("Events " + (cursor + 1) + " to " + read.trimmed() + " of published feed '"
                + log.publication.name() + "' were deleted by its retention before they were read here. Reset to the beginning to go on"
                + " with the oldest event left, and consider a longer retention");
        }
        return read.rows().isEmpty() ? Page.empty(cursor) : page(read, max, false, 0);
    }

    @Override
    public Page<FeedEvent<E>, Long> readBackward(String partition, Long cursor, @Nullable Long stopAfter, int max) {
        long stop = stopAfter != null ? stopAfter : 0;
        FeedStore.Events read = log.events(stop, cursor, max + 1, true, 0);
        long floor = Math.max(read.trimmed(), stop);
        return read.rows().isEmpty() ? Page.empty(Math.min(cursor, floor)) : page(read, max, true, floor);
    }

    private Page<FeedEvent<E>, Long> page(FeedStore.Events read, int max, boolean backward, long floor) {
        List<FeedStore.Event> rows = read.rows();
        boolean more = rows.size() > max;
        List<FeedEvent<E>> events = log.decode(more ? rows.subList(0, max) : rows);
        long last = events.getLast().position();
        long next = backward ? Math.max(floor, last - 1) : last;
        return Page.of(events, next, more && (!backward || next > floor));
    }

    @Override
    public Long after(String partition, FeedEvent<E> entry) {
        return entry.position();
    }

    @Override
    public long behind(String partition, Long cursor) {
        return log.behind(cursor);
    }
}
