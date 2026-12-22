package io.github.khopland.varde.feed;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Stream;

import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class FeedLagTest {

    @Test
    @Timeout(60)
    void aSourceThatDoesNotAnswerHoldsUpNoStatusAndHidesNoOtherLag() {
        CountDownLatch never = new CountDownLatch(1);
        // Kafka's client fails when it is interrupted, and the next call to it blocks again
        Feed<String> down = feed("down", cursor -> {
            never.await();
            return 0;
        });
        Feed<String> up = feed("up", cursor -> 10 - cursor);
        List<FeedRow> rows = Stream.of(row(1, "down", ""), row(2, "down", "a"), row(3, "down", "b"), row(4, "up", ""), row(5, "up", "a")).toList();

        List<FeedStatus> statuses = Feed.statuses(List.of(down, up), rows, Duration.ofMillis(300));

        assertThat(statuses).extracting(FeedStatus::feed).containsExactly("down", "up");
        assertThat(statuses.getFirst().partitions()).extracting(PartitionStatus::partition).containsExactly("a", "b");
        assertThat(statuses.getFirst().partitions()).extracting(PartitionStatus::lag).containsOnlyNulls();
        assertThat(statuses.getLast().partitions()).extracting(PartitionStatus::lag).containsExactly(3L);
    }

    @FunctionalInterface
    private interface Behind {
        long behind(long cursor) throws Exception;
    }

    private static Feed<String> feed(String name, Behind behind) {
        class Source implements CursorSource<String, Long>, Lag<Long> {
            @Override
            public CursorCodec<Long> cursors() {
                return CursorCodec.number();
            }

            @Override
            public Long beginning(String partition) {
                return 0L;
            }

            @Override
            public Page<String, Long> read(String partition, Long cursor, int max) {
                return Page.empty(cursor);
            }

            @Override
            public long behind(String partition, Long cursor) throws Exception {
                return behind.behind(cursor);
            }
        }
        return new Feed<>(name, new FeedHandler<>() {
            private final Source source = new Source();

            @Override
            public FeedSource source() {
                return source;
            }

            @Override
            public void onEntry(String entry, FeedContext ctx) {}
        }, FeedOptions.builder().build());
    }

    /** A partition at 7, or the feed's own row if {@code partition} is empty. */
    private static FeedRow row(long id, String feed, String partition) {
        return new FeedRow(id, feed, partition, null, 1, partition.isEmpty() ? null : "7", null, null, false, null, false, 0, 0, 0,
            null, null, null, null, Instant.EPOCH, null, null, null, false, false, 0);
    }
}
