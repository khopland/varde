package io.github.khopland.varde.feed.test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.SeeksToLatest;
import io.github.khopland.varde.feed.source.TimeSeekable;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Technology Compatibility Kit for {@link CursorSource} implementations.
 *
 * <p>Subclass this in a source module's tests to verify repeatable paging, cursor codec round-trips,
 * empty-feed cursor stability, and any optional capabilities ({@link Bounded}, {@link TimeSeekable},
 * {@link SeeksToLatest}).
 */
public abstract class CursorSourceTck<E, C> {

    protected abstract CursorSource<E, C> newSource() throws Exception;

    protected abstract List<String> append(CursorSource<E, C> source, String partition, int count) throws Exception;

    protected abstract String id(E entry);

    protected Duration patience() {
        return Duration.ZERO;
    }

    @Test
    void emptyFeedKeepsCursor() throws Exception {
        try (CursorSource<E, C> source = newSource()) {
            source.open();
            String partition = source.partitions().getFirst();
            C begin = source.beginning(partition);
            Page<E, C> page = source.read(partition, begin, 10);
            assertThat(page.entries()).isEmpty();
            assertThat(page.next()).isEqualTo(begin);
        }
    }

    @Test
    void readsEntriesInOrderAndRespectsPageSize() throws Exception {
        try (CursorSource<E, C> source = newSource()) {
            source.open();
            String partition = source.partitions().getFirst();
            List<String> expected = append(source, partition, 7);
            waitIfNeeded();

            C cursor = source.beginning(partition);
            List<String> seen = new ArrayList<>();
            int guard = 0;
            while (seen.size() < expected.size() && guard++ < 20) {
                Page<E, C> page = source.read(partition, cursor, 3);
                assertThat(page.entries()).hasSizeLessThanOrEqualTo(3);
                for (E e : page.entries()) {
                    seen.add(id(e));
                }
                cursor = roundTrip(source.cursors(), page.next());
            }
            assertThat(seen).containsExactlyElementsOf(expected);
        }
    }

    @Test
    void readIsRepeatableFromSameCursor() throws Exception {
        try (CursorSource<E, C> source = newSource()) {
            source.open();
            String partition = source.partitions().getFirst();
            append(source, partition, 5);
            waitIfNeeded();

            C begin = source.beginning(partition);
            Page<E, C> first = source.read(partition, begin, 3);
            Page<E, C> second = source.read(partition, begin, 3);
            assertThat(first.entries().stream().map(this::id).toList())
                .containsExactlyElementsOf(second.entries().stream().map(this::id).toList());
            assertThat(first.next()).isEqualTo(second.next());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void boundedCapabilityOrdersEntriesAndMatchesPageNext() throws Exception {
        try (CursorSource<E, C> source = newSource()) {
            if (!(source instanceof Bounded<?, ?> raw)) {
                return;
            }
            Bounded<E, C> bounded = (Bounded<E, C>) raw;
            source.open();
            String partition = source.partitions().getFirst();
            append(source, partition, 4);
            waitIfNeeded();

            C begin = source.beginning(partition);
            Page<E, C> page = source.read(partition, begin, 4);
            assertThat(page.entries()).isNotEmpty();
            C prev = begin;
            for (E e : page.entries()) {
                C after = bounded.after(partition, e);
                assertThat(bounded.compare(partition, prev, after)).isLessThanOrEqualTo(0);
                prev = after;
            }
            assertThat(bounded.compare(partition, prev, page.next())).isZero();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void seeksToLatestSkipsExistingEntries() throws Exception {
        try (CursorSource<E, C> source = newSource()) {
            if (!(source instanceof SeeksToLatest<?> raw)) {
                return;
            }
            SeeksToLatest<C> seeks = (SeeksToLatest<C>) raw;
            source.open();
            String partition = source.partitions().getFirst();
            append(source, partition, 3);
            waitIfNeeded();

            C latest = roundTrip(source.cursors(), seeks.latest(partition));
            Page<E, C> page = source.read(partition, latest, 10);
            assertThat(page.entries()).isEmpty();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void timeSeekableResolvesPastAndFuture() throws Exception {
        try (CursorSource<E, C> source = newSource()) {
            if (!(source instanceof TimeSeekable<?> raw)) {
                return;
            }
            TimeSeekable<C> seekable = (TimeSeekable<C>) raw;
            source.open();
            String partition = source.partitions().getFirst();
            Instant before = Instant.now().minusSeconds(60);
            List<String> expected = append(source, partition, 3);
            waitIfNeeded();

            C fromPast = roundTrip(source.cursors(), seekable.at(partition, before));
            Page<E, C> page = source.read(partition, fromPast, 10);
            assertThat(page.entries().stream().map(this::id).toList()).containsExactlyElementsOf(expected);

            C fromFuture = roundTrip(source.cursors(), seekable.at(partition, Instant.now().plusSeconds(3600)));
            Page<E, C> empty = source.read(partition, fromFuture, 10);
            assertThat(empty.entries()).isEmpty();
        }
    }

    private C roundTrip(CursorCodec<C> codec, C cursor) {
        String encoded = codec.encode(cursor);
        assertThat(encoded.length()).isLessThanOrEqualTo(CursorCodec.MAX_LENGTH);
        C decoded = codec.decode(encoded);
        assertThat(decoded).isEqualTo(cursor);
        return decoded;
    }

    private void waitIfNeeded() throws InterruptedException {
        Duration d = patience();
        if (!d.isZero() && !d.isNegative()) {
            Thread.sleep(d.toMillis());
        }
    }
}
