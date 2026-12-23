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

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Technology Compatibility Kit for {@link CursorSource} implementations.
 *
 * <p>Subclass this in a source module's tests to verify repeatable paging, cursor codec round-trips,
 * empty-feed cursor stability, and any optional capabilities ({@link Bounded}, {@link TimeSeekable},
 * {@link SeeksToLatest}).
 */
@Experimental
public abstract class CursorSourceTck<E, C> {

    private interface Check<E, C> {
        void run(CursorSource<E, C> source, String partition, List<String> appended) throws Exception;
    }

    protected abstract CursorSource<E, C> newSource() throws Exception;

    protected abstract List<String> append(CursorSource<E, C> source, String partition, int count) throws Exception;

    protected abstract String id(E entry);

    /** How long after an append its entries can be read. */
    protected Duration patience() {
        return Duration.ZERO;
    }

    /** Runs {@code test} on a new source with these entries, if the source has the capability. */
    private void with(Class<?> capability, int entries, Check<E, C> test) throws Exception {
        try (CursorSource<E, C> source = newSource()) {
            if (source.supports(capability)) {
                source.open();
                String partition = source.partitions().getFirst();
                List<String> appended = entries == 0 ? List.of() : append(source, partition, entries);
                Thread.sleep(patience());
                test.run(source, partition, appended);
            }
        }
    }

    @Test
    void emptyFeedKeepsCursor() throws Exception {
        with(CursorSource.class, 0, (source, partition, _) -> {
            C begin = source.beginning(partition);
            Page<E, C> page = source.read(partition, begin, 10);
            assertThat(page.entries()).isEmpty();
            assertThat(page.next()).isEqualTo(begin);
        });
    }

    @Test
    void readsEntriesInOrderAndRespectsPageSize() throws Exception {
        with(CursorSource.class, 7, (source, partition, appended) -> {
            C cursor = source.beginning(partition);
            List<String> seen = new ArrayList<>();
            for (int reads = 0; seen.size() < appended.size() && reads < 20; reads++) {
                Page<E, C> page = source.read(partition, cursor, 3);
                assertThat(page.entries()).hasSizeLessThanOrEqualTo(3);
                seen.addAll(ids(page));
                cursor = roundTrip(source.cursors(), page.next());
            }
            assertThat(seen).containsExactlyElementsOf(appended);
        });
    }

    @Test
    void readIsRepeatableFromSameCursor() throws Exception {
        with(CursorSource.class, 5, (source, partition, _) -> {
            C begin = source.beginning(partition);
            Page<E, C> first = source.read(partition, begin, 3);
            Page<E, C> second = source.read(partition, begin, 3);
            assertThat(ids(first)).containsExactlyElementsOf(ids(second));
            assertThat(first.next()).isEqualTo(second.next());
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    void boundedCapabilityOrdersEntriesAndMatchesPageNext() throws Exception {
        with(Bounded.class, 4, (source, partition, _) -> {
            Bounded<E, C> bounded = (Bounded<E, C>) source;
            C last = source.beginning(partition);
            Page<E, C> page = source.read(partition, last, 4);
            assertThat(page.entries()).isNotEmpty();
            for (E entry : page.entries()) {
                C after = bounded.after(partition, entry);
                assertThat(bounded.compare(partition, last, after)).isLessThanOrEqualTo(0);
                last = after;
            }
            assertThat(bounded.compare(partition, last, page.next())).isZero();
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    void seeksToLatestSkipsExistingEntries() throws Exception {
        with(SeeksToLatest.class, 3, (source, partition, _) -> {
            C latest = roundTrip(source.cursors(), ((SeeksToLatest<C>) source).latest(partition));
            assertThat(source.read(partition, latest, 10).entries()).isEmpty();
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    void timeSeekableResolvesPastAndFuture() throws Exception {
        Instant before = Instant.now().minusSeconds(60);
        with(TimeSeekable.class, 3, (source, partition, appended) -> {
            TimeSeekable<C> seekable = (TimeSeekable<C>) source;
            C past = roundTrip(source.cursors(), seekable.at(partition, before));
            assertThat(ids(source.read(partition, past, 10))).containsExactlyElementsOf(appended);
            C future = roundTrip(source.cursors(), seekable.at(partition, Instant.now().plusSeconds(3600)));
            assertThat(source.read(partition, future, 10).entries()).isEmpty();
        });
    }

    private List<String> ids(Page<E, C> page) {
        return page.entries().stream().map(this::id).toList();
    }

    private C roundTrip(CursorCodec<C> codec, C cursor) {
        String encoded = codec.encode(cursor);
        assertThat(encoded.length()).isLessThanOrEqualTo(CursorCodec.MAX_LENGTH);
        C decoded = codec.decode(encoded);
        assertThat(decoded).isEqualTo(cursor);
        return decoded;
    }
}
