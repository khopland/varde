package io.github.khopland.varde.feed;

import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;

import org.jspecify.annotations.Nullable;

/**
 * A page that was read, and where the partition or replay is once it has been handled.
 *
 * @param scanned   the first backward scan is done
 * @param completed nothing is left to read, ever
 * @param more      go on at once, rather than after the poll interval
 * @param idle      nothing was read and nothing moves
 * @param runEnded  a pass or burst that has keys of its own ({@link DedupScope#RUN}) in the database ended
 * @param keepsKeys the keys of this page are needed after it: always, unless they are only for a run that is this page
 */
record FeedStep<E>(
    List<E> entries,
    @Nullable String cursor,
    @Nullable String lower,
    @Nullable String upper,
    boolean scanned,
    boolean completed,
    boolean more,
    boolean idle,
    boolean runEnded,
    boolean keepsKeys
) {

    /** What a queue delivered. The broker knows the position. */
    static <E> FeedStep<E> delivered(List<E> entries, boolean more) {
        return new FeedStep<>(entries, null, null, null, false, false, more, false, false, true);
    }

    private static <E> FeedStep<E> idle(FeedRow row) {
        return new FeedStep<>(List.of(), row.cursor(), row.lower(), row.upper(), false, false, false, true, false, false);
    }

    /** This step cut short after {@code last}, or null if the source can't tell where that is. */
    <C> @Nullable FeedStep<E> until(Feed<E> feed, FeedRow row, E last) {
        if (!feed.source().supports(Bounded.class) || (!row.isReplay() && feed.readsBackward(row.scanned()))) {
            return null;
        }
        String after = Feed.encode(feed.<C>cursorSource().cursors(), feed.<Bounded<E, C>>source(Bounded.class).after(row.reads(), last));
        return new FeedStep<>(entries, after, row.lower(), row.upper(), false, false, true, false, false, true);
    }

    static <E, C> FeedStep<E> read(Feed<E> feed, FeedRow row) throws Exception {
        CursorSource<E, C> source = feed.cursorSource();
        return row.isReplay() ? replay(feed, source, feed.source(Bounded.class), row) : live(feed, source, row);
    }

    private static <E, C> FeedStep<E> live(Feed<E> feed, CursorSource<E, C> source, FeedRow row) throws Exception {
        CursorCodec<C> codec = source.cursors();
        FeedDirection direction = feed.direction();
        String partition = row.partition();
        int max = feed.options().pageSize();
        boolean bursts = direction == FeedDirection.BACKWARD;
        ReverseCursorSource<E, C> reverse = feed.readsBackward(row.scanned()) ? feed.source(ReverseCursorSource.class) : null;
        String at = Objects.requireNonNull(row.cursor(), "cursor");
        String lower = row.lower();
        String upper = row.upper();
        boolean newBurst = reverse != null && bursts && upper == null;
        if (reverse != null && newBurst) {
            lower = lower != null ? lower : at;
            C latest = reverse.latest(partition);
            at = upper = Feed.encode(codec, latest);
            if (at.equals(lower) || (source.supports(Bounded.class)
                    && feed.<Bounded<E, C>>source(Bounded.class).compare(partition, latest, codec.decode(lower)) <= 0)) {
                return idle(row);
            }
        }
        C from = codec.decode(at);
        Page<E, C> page = reverse == null ? source.read(partition, from, max)
            : reverse.readBackward(partition, from, bursts && lower != null ? codec.decode(lower) : null, max);
        String next = Feed.encode(codec, page.next());
        List<E> entries = feed.untilStop(page.entries());
        boolean stopped = entries.size() < page.entries().size();
        boolean stuck = page.isEmpty() && next.equals(at);
        boolean ended = stopped || stuck || !page.more();
        boolean completed = !bursts && ((direction.isOneShot() && ended) || (stopped && reverse == null));
        if (stuck && reverse == null && !completed) {
            return idle(row);
        }
        boolean scanned = reverse != null && ended && !completed;
        if (scanned) { // go on from where the scan started
            next = Objects.requireNonNullElse(upper, next);
        }
        boolean run = feed.deduplicates() && feed.options().dedupScope() == DedupScope.RUN;
        return new FeedStep<>(entries, next, bursts ? (ended ? next : lower) : null, ended ? null : upper, scanned, completed,
            bursts ? !ended : page.more() || scanned, false, run && ended, !(run && newBurst && ended));
    }

    private static <E, C> FeedStep<E> replay(Feed<E> feed, CursorSource<E, C> source, Bounded<E, C> order, FeedRow row)
            throws Exception {
        CursorCodec<C> codec = source.cursors();
        String partition = row.reads();
        String end = Objects.requireNonNull(row.upper(), "upper");
        C from = codec.decode(Objects.requireNonNull(row.cursor(), "cursor"));
        C to = codec.decode(end);
        if (order.compare(partition, from, to) >= 0) {
            return new FeedStep<>(List.of(), row.cursor(), row.lower(), end, false, true, false, false, false, false);
        }
        Page<E, C> page = source.read(partition, from, feed.options().pageSize());
        List<E> entries = page.entries();
        int within = 0;
        while (within < entries.size() && order.compare(partition, order.after(partition, entries.get(within)), to) <= 0) {
            within++;
        }
        boolean reached = within < entries.size() || order.compare(partition, page.next(), to) >= 0;
        boolean moved = reached || order.compare(partition, page.next(), from) > 0;
        boolean completed = reached || (!moved
            && (source.supports(Lag.class) ? Objects.equals(feed.lag(partition, row.cursor()), 0L) : !page.more()));
        return !moved && !completed ? idle(row)
            : new FeedStep<>(entries.subList(0, within), reached ? end : Feed.encode(codec, page.next()), row.lower(),
                end, false, completed, !completed, false, false, false);
    }
}
