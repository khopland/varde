package io.github.khopland.varde.feed.source;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class LiveBridgeTest {

    private static final String P = FeedSource.SINGLE;
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");

    /** Keeps the sinks of its subscribers, and counts down when one leaves. */
    private static final class FakeSource implements LiveSource<String> {
        private final Map<String, Consumer<? super String>> sinks = new ConcurrentHashMap<>();
        private final AtomicInteger subscribed = new AtomicInteger();
        private final AtomicInteger closes = new AtomicInteger();
        private final CountDownLatch left = new CountDownLatch(1);
        private boolean failOpen;

        @Override
        public List<String> partitions() {
            return List.of(P);
        }

        @Override
        public void open() {
            if (failOpen) {
                throw new IllegalStateException("can't open");
            }
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }

        @Override
        public AutoCloseable subscribe(String partition, Consumer<? super String> sink) {
            subscribed.incrementAndGet();
            sinks.put(partition, sink);
            return () -> {
                sinks.remove(partition);
                left.countDown();
            };
        }
    }

    private Instant now = START;
    private final FakeSource source = new FakeSource();

    private final Clock clock = new Clock() {
        @Override
        public java.time.ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    };

    private LiveBridge<String> bridge(LiveSource<String> from, Duration waitTime, Clock at) {
        return new LiveBridge<>(from, 100, waitTime, Duration.ofSeconds(10), at);
    }

    @Test
    void anEmptyPollLeavesTheCursorAlone() throws Exception {
        LiveBridge<String> bridge = bridge(source, Duration.ZERO, clock);
        bridge.open();
        String claimed = bridge.read(P, "", 10).next();
        assertThat(claimed).isNotEmpty();

        now = now.plusSeconds(4);
        Page<String, String> empty = bridge.read(P, claimed, 10);
        assertThat(empty.next()).isEqualTo(claimed);
        assertThat(empty.more()).isFalse();

        source.sinks.get(P).accept("a");
        Page<String, String> page = bridge.read(P, claimed, 10);
        assertThat(page.entries()).containsExactly("a");
        assertThat(page.next()).isNotEqualTo(claimed);
        bridge.close();
    }

    @Test
    void aQuietPartitionIsNotTakenFromTheInstanceThatReadsIt() throws Exception {
        LiveBridge<String> bridge = bridge(source, Duration.ZERO, clock);
        FakeSource elsewhere = new FakeSource();
        LiveBridge<String> other = bridge(elsewhere, Duration.ZERO, Clock.fixed(START.plusSeconds(60), ZoneOffset.UTC));
        bridge.open();
        other.open();
        String cursor = bridge.read(P, "", 10).next();
        for (int i = 0; i < 14; i++) {
            now = now.plusSeconds(4);
            cursor = bridge.read(P, cursor, 10).next();
        }
        // 60 seconds in, the other one sees that the partition was read not long ago.
        assertThat(other.read(P, cursor, 10).next()).isEqualTo(cursor);
        assertThat(elsewhere.subscribed).hasValue(0);
        bridge.close();
        other.close();
    }

    @Test
    void aSubscriptionThatIsNoLongerReadEndsWhenSomethingComes() throws Exception {
        LiveBridge<String> bridge = bridge(source, Duration.ZERO, clock);
        bridge.open();
        String cursor = bridge.read(P, "", 10).next();
        now = now.plus(Duration.ofMinutes(4));
        source.sinks.get(P).accept("a");
        now = now.plus(Duration.ofMinutes(2));
        source.sinks.get(P).accept("b");
        assertThat(source.left.await(30, TimeUnit.SECONDS)).isTrue();

        bridge.read(P, cursor, 10);
        assertThat(source.subscribed).hasValue(2);
        assertThat(bridge.dropped()).isEqualTo(2);
        bridge.close();
    }

    @Test
    void aReadWaitsForAMessageAndAFullBufferKeepsTheNewest() throws Exception {
        LiveBridge<String> bridge = new LiveBridge<>(source, 2, Duration.ofSeconds(30), Duration.ofSeconds(10), clock);
        bridge.open();
        Thread publisher = Thread.ofVirtual().start(() -> {
            while (source.sinks.get(P) == null) {
                Thread.onSpinWait();
            }
            source.sinks.get(P).accept("a");
        });
        assertThat(bridge.read(P, "", 10).entries()).containsExactly("a");
        publisher.join();

        List.of("b", "c", "d").forEach(source.sinks.get(P));
        Page<String, String> page = bridge.read(P, "", 1);
        assertThat(page.entries()).containsExactly("c");
        assertThat(page.more()).isTrue();
        assertThat(bridge.dropped()).isEqualTo(1);
        bridge.close();
    }

    @Test
    void aFailedOpenCanBeTriedAgainAndAClosedBridgeSubscribesNoMore() throws Exception {
        LiveBridge<String> bridge = bridge(source, Duration.ZERO, clock);
        source.failOpen = true;
        assertThatThrownBy(bridge::open).hasMessage("can't open");
        source.failOpen = false;
        bridge.open();
        bridge.read(P, "", 10);
        bridge.close();
        assertThat(source.closes).hasValue(1);
        assertThat(source.sinks).isEmpty();
        assertThatThrownBy(() -> bridge.read(P, "", 10)).isInstanceOf(IllegalStateException.class).hasMessageContaining("closed");
        assertThat(source.sinks).isEmpty();
    }
}
