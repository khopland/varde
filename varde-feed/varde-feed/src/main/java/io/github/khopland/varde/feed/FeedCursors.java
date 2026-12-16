package io.github.khopland.varde.feed;

import java.time.Instant;
import java.util.List;

import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Delivery;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;
import io.github.khopland.varde.feed.source.SeeksToLatest;
import io.github.khopland.varde.feed.source.TimeSeekable;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Cursor encoding, capability checks, partition listing, and error formatting shared by feed runtime classes. */
final class FeedCursors {

    private static final int MAX_ERROR_LENGTH = 2_000;
    private static final Logger log = LoggerFactory.getLogger(FeedCursors.class);

    private FeedCursors() {}

    static <C> String encodeChecked(CursorCodec<C> codec, C cursor) {
        String encoded = codec.encode(cursor);
        if (encoded.length() > CursorCodec.MAX_LENGTH) {
            throw new IllegalArgumentException(
                "Encoded cursor exceeds max length " + CursorCodec.MAX_LENGTH + " (" + encoded.length() + ")");
        }
        return encoded;
    }

    static <E, C> void validateCursorText(Feed<E> feed, String text) {
        if (text.length() > CursorCodec.MAX_LENGTH) {
            throw new IllegalArgumentException("Cursor exceeds max length " + CursorCodec.MAX_LENGTH);
        }
        CursorSource<E, C> source = feed.cursorSource();
        source.cursors().decode(text);
    }

    static <E, C> String encodeBeginning(Feed<E> feed, String partition) {
        CursorSource<E, C> source = feed.cursorSource();
        try {
            return encodeChecked(source.cursors(), source.beginning(partition));
        } catch (Exception e) {
            throw new VardeException("Failed to get beginning cursor for " + feed.name() + "/" + partition, e);
        }
    }

    static <E> String encodeInitial(Feed<E> feed, String partition) {
        return feed.direction().startsBackward()
            ? encodeLatest(feed, partition)
            : encodeBeginning(feed, partition);
    }

    static <E, C> PeekPage<E> peekForward(Feed<E> feed, String partition, String cursorText, int max) {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        CursorSource<E, C> source = feed.cursorSource();
        try {
            C cursor = source.cursors().decode(cursorText);
            Page<E, C> page = source.read(partition, cursor, max);
            String nextText = encodeChecked(source.cursors(), page.next());
            return new PeekPage<>(feed.name(), partition, cursorText, page.entries(), nextText, page.more());
        } catch (Exception e) {
            throw new VardeException("Failed to peek forward on " + feed.name() + "/" + partition, e);
        }
    }

    static <E, C> PeekPage<E> peekBackward(Feed<E> feed, String partition, String cursorText, int max) {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        ReverseCursorSource<E, C> source = feed.reverseCursorSource();
        try {
            C cursor = source.cursors().decode(cursorText);
            Page<E, C> page = source.readBackward(partition, cursor, max);
            String nextText = encodeChecked(source.cursors(), page.next());
            return new PeekPage<>(feed.name(), partition, cursorText, page.entries(), nextText, page.more());
        } catch (Exception e) {
            throw new VardeException("Failed to peek backward on " + feed.name() + "/" + partition, e);
        }
    }

    @SuppressWarnings("unchecked")
    static <E, C> String encodeLatest(Feed<E> feed, String partition) {
        CursorSource<E, C> source = feed.cursorSource();
        if (!(source instanceof SeeksToLatest<?> latest)) {
            throw new UnsupportedOperationException("Feed '" + feed.name() + "' does not support latest cursor lookup");
        }
        try {
            return encodeChecked(source.cursors(), ((SeeksToLatest<C>) latest).latest(partition));
        } catch (Exception e) {
            throw new VardeException("Failed to get latest cursor for " + feed.name() + "/" + partition, e);
        }
    }

    @SuppressWarnings("unchecked")
    static <E, C> String encodeAtTime(Feed<E> feed, String partition, Instant time) {
        CursorSource<E, C> source = feed.cursorSource();
        if (!(source instanceof TimeSeekable<?> seekable)) {
            throw new UnsupportedOperationException("Feed '" + feed.name() + "' does not support seekToTime");
        }
        try {
            return encodeChecked(source.cursors(), ((TimeSeekable<C>) seekable).at(partition, time));
        } catch (Exception e) {
            throw new VardeException("Failed to resolve cursor at " + time + " for " + feed.name() + "/" + partition, e);
        }
    }

    @SuppressWarnings("unchecked")
    static <E, C> void validateReplayBounds(Feed<E> feed, String partition, String fromText, String toText) {
        CursorSource<E, C> source = feed.cursorSource();
        if (!(source instanceof Bounded<?, ?> rawBounded)) {
            throw new UnsupportedOperationException("Feed '" + feed.name() + "' does not implement Bounded");
        }
        Bounded<E, C> bounded = (Bounded<E, C>) rawBounded;
        C from = source.cursors().decode(fromText);
        C to = source.cursors().decode(toText);
        if (bounded.compare(partition, from, to) > 0) {
            throw new IllegalArgumentException("Replay fromCursor must be <= toCursor");
        }
    }

    @SuppressWarnings("unchecked")
    static <E, C> @Nullable Long computeLag(Feed<E> feed, String partition, @Nullable String cursorText) {
        if (cursorText == null || feed.acknowledged()) {
            return null;
        }
        CursorSource<E, C> source = feed.cursorSource();
        if (!(source instanceof Lag<?> rawLag)) {
            return null;
        }
        try {
            C cursor = source.cursors().decode(cursorText);
            return ((Lag<C>) rawLag).behind(partition, cursor);
        } catch (Exception e) {
            log.debug("Failed to compute lag for {}/{}", feed.name(), partition, e);
            return null;
        }
    }

    /**
     * Whether a read at {@code cursor} found the end of what the source holds: no entries behind
     * when the source reports {@link Lag}, otherwise a page that says there is no more.
     */
    @SuppressWarnings("unchecked")
    static <E, C> boolean caughtUp(CursorSource<E, C> source, String partition, C cursor, Page<E, C> page) {
        if (source instanceof Lag<?> rawLag) {
            try {
                return ((Lag<C>) rawLag).behind(partition, cursor) == 0;
            } catch (Exception e) {
                log.debug("Failed to read lag of partition {}; assuming not caught up", partition, e);
                return false;
            }
        }
        return !page.more();
    }

    static List<String> readPartitions(Feed<?> feed) {
        try {
            return feed.source().partitions();
        } catch (Exception e) {
            throw new VardeException("Failed to list partitions for feed '" + feed.name() + "'", e);
        }
    }

    static String describe(Delivery<?, ?> delivery, Exception failure) {
        return (delivery.decoded() ? "delivery " + delivery.receipt() + " failed to filter or route: "
            : "delivery " + delivery.receipt() + " can't be decoded: ") + failure;
    }

    static String describe(Exception e) {
        return truncate(e.toString());
    }

    static String truncate(String text) {
        return text.length() <= MAX_ERROR_LENGTH ? text : text.substring(0, MAX_ERROR_LENGTH - 3) + "...";
    }
}
