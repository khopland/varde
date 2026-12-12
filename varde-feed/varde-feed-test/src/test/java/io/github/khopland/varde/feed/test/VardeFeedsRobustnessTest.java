package io.github.khopland.varde.feed.test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.PoisonPolicy;
import io.github.khopland.varde.feed.ReplayStatus;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Regression tests for keeper scheduling, startup with unreachable sources, replays, and feed-wide pause. */
class VardeFeedsRobustnessTest {

    private static final TopicRef<String> OUT = TopicRef.of("robust-out", String.class);
    private static final TopicRef<String> IDLE_POLLS = TopicRef.of("feed.idle", String.class);
    private static final TopicRef<String> REPLAY_POLLS = TopicRef.of("feed.replayable", String.class);
    private static final TopicRef<String> FLAKY_POLLS = TopicRef.of("feed.unreachable", String.class);
    private static final TopicRef<String> BROKEN_POLLS = TopicRef.of("feed.broken", String.class);

    private final List<String> received = new CopyOnWriteArrayList<>();
    private final MemoryFeed<String> idleSource = MemoryFeed.of();
    private final MemoryFeed<String> multiSource = MemoryFeed.partitioned("a");
    private final SlowLogSource replaySource = new SlowLogSource();
    private final UnreachableSource unreachable = new UnreachableSource();
    private final MemoryFeed<String> brokenSource = MemoryFeed.of();
    private final AtomicBoolean broken = new AtomicBoolean();
    private final HookedSource hooked = new HookedSource();

    private final VardeFeeds feeds = VardeFeeds.builder()
        .keeperInterval(Duration.ofMillis(25))
        .feed(Feed.of("idle", idleSource).to(OUT, e -> e).pollInterval(Duration.ofHours(1)))
        .feed(Feed.of("multi", multiSource).to(OUT, e -> e).pollInterval(Duration.ofSeconds(10)))
        .feed(Feed.of("replayable", replaySource).to(OUT, e -> e).pageSize(10).pollInterval(Duration.ofSeconds(10)))
        .feed(Feed.of("unreachable", unreachable).to(OUT, e -> e).pollInterval(Duration.ofSeconds(10)))
        .feed(Feed.of("hooked", hooked).to(OUT, e -> e).pollInterval(Duration.ofSeconds(10)))
        .feed(Feed.of("broken", brokenSource)
            .to(OUT, e -> {
                if (broken.get()) {
                    throw new IllegalStateException("decoder boom");
                }
                return e;
            })
            .pollInterval(Duration.ofSeconds(10)))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(feeds)
            .topic(OUT, TopicOptions.builder().concurrency(1).batchSize(1).build(), task -> {
                received.add(task.payload());
                return Decision.success();
            }));

    private void pollReady(TopicRef<?> topic) {
        try (var _ = ext.tester().claimOnly(topic)) {
            ext.tester().awaitIdle();
        }
    }

    private long queued(TopicRef<?> topic) {
        VardeAdmin.TopicStats stats = ext.varde().admin().stats(topic);
        return stats.ready() + stats.active() + stats.scheduled();
    }

    @Test
    void keeperNeitherPilesUpPollTasksNorPullsScheduledPollsForward() throws Exception {
        for (int round = 0; round < 3; round++) {
            pollReady(IDLE_POLLS);
            Thread.sleep(200); // several keeper runs
            VardeAdmin.TopicStats stats = ext.varde().admin().stats(IDLE_POLLS);
            assertThat(stats.ready()).as("keeper must not make the hourly poll due now").isZero();
            assertThat(queued(IDLE_POLLS)).as("one pending poll for the idle partition").isEqualTo(1);
            ext.tester().advanceClock(Duration.ofHours(2));
        }
        idleSource.append("late");
        pollReady(IDLE_POLLS);
        ext.tester().drainOnly(OUT);
        assertThat(received).containsExactly("late");
    }

    @Test
    void unreachableSourceAtStartupDoesNotStopVardeAndIsSeededLater() {
        assertThat(feeds.isRunning()).isTrue();
        assertThat(queued(FLAKY_POLLS)).isZero();

        unreachable.reachable.set(true);
        unreachable.items.add("hello");
        feeds.seedAllPartitions();
        pollReady(FLAKY_POLLS);
        ext.tester().drainOnly(OUT);
        assertThat(received).containsExactly("hello");
    }

    @Test
    void replayWaitsThroughEmptyReadsUntilTheRangeIsRead() {
        replaySource.items.addAll(List.of("r0", "r1", "r2"));
        pollReady(REPLAY_POLLS);
        ext.tester().drainOnly(OUT);
        received.clear();

        replaySource.emptyReads.set(2);
        String id = feeds.replay("replayable", "0", "0", "3");
        pollReady(REPLAY_POLLS);
        assertThat(feeds.replays("replayable", true)).singleElement()
            .extracting(ReplayStatus::state).isEqualTo(ReplayStatus.State.RUNNING);

        for (int i = 0; i < 3; i++) {
            ext.tester().advanceClock(Duration.ofSeconds(15));
            pollReady(REPLAY_POLLS);
        }
        ext.tester().drainOnly(OUT);
        ReplayStatus status = feeds.replays("replayable", true).getFirst();
        assertThat(status.id()).isEqualTo(id);
        assertThat(status.state()).isEqualTo(ReplayStatus.State.COMPLETED);
        assertThat(status.itemsReplayed()).isEqualTo(3);
        assertThat(received).containsExactly("r0", "r1", "r2");
    }

    @Test
    void replayPastTheEndOfTheSourceFinishesOnceCaughtUp() {
        replaySource.items.addAll(List.of("r0", "r1"));
        feeds.replay("replayable", "0", "0", "100");
        for (int i = 0; i < 3; i++) {
            pollReady(REPLAY_POLLS);
            ext.tester().advanceClock(Duration.ofSeconds(15));
        }
        ReplayStatus status = feeds.replays("replayable", true).stream()
            .filter(r -> r.toCursor().equals("100")).findFirst().orElseThrow();
        assertThat(status.state()).isEqualTo(ReplayStatus.State.COMPLETED);
        assertThat(status.itemsReplayed()).isEqualTo(2);
    }

    @Test
    void pausingAWholeFeedCoversPartitionsFoundLater() {
        unreachable.reachable.set(true);
        feeds.pause("multi");
        multiSource.addPartition("b");
        feeds.seedAllPartitions();
        assertThat(feeds.status("multi")).extracting(PartitionStatus::partition, PartitionStatus::paused)
            .containsExactly(
                org.assertj.core.groups.Tuple.tuple("a", true),
                org.assertj.core.groups.Tuple.tuple("b", true));

        // Pausing the feed doesn't touch the partitions' own flags
        assertThat(feeds.status("multi")).extracting(PartitionStatus::partitionPaused).containsOnly(false);
        assertThat(feeds.status("multi")).extracting(PartitionStatus::feedPaused).containsOnly(true);

        feeds.resume("multi");
        multiSource.addPartition("c");
        feeds.seedAllPartitions();
        assertThat(feeds.status("multi")).extracting(PartitionStatus::paused).containsOnly(false);
    }

    @Test
    void resumingAFeedLeavesPartitionsPausedOnTheirOwnPaused() {
        unreachable.reachable.set(true);
        multiSource.addPartition("b");
        feeds.seedAllPartitions();

        feeds.pause("multi", "b");
        feeds.pause("multi");
        feeds.resume("multi");
        assertThat(feeds.status("multi")).extracting(PartitionStatus::partition, PartitionStatus::paused)
            .containsExactly(
                org.assertj.core.groups.Tuple.tuple("a", false),
                org.assertj.core.groups.Tuple.tuple("b", true));

        // Resuming a partition while its feed is paused keeps it paused by the feed
        feeds.pause("multi");
        feeds.resume("multi", "b");
        PartitionStatus b = feeds.status("multi").get(1);
        assertThat(b.partitionPaused()).isFalse();
        assertThat(b.feedPaused()).isTrue();
        assertThat(b.paused()).isTrue();
    }

    @Test
    void pausingAFeedFencesAPollAlreadyRunning() {
        TopicRef<String> polls = TopicRef.of("feed.hooked", String.class);
        hooked.items.add("m1");
        // The feed is paused while the poll is between its read and its commit
        hooked.onRead = () -> feeds.pause("hooked");
        pollReady(polls);
        ext.tester().drainOnly(OUT);
        assertThat(received).isEmpty();
        PartitionStatus fenced = feeds.status("hooked").getFirst();
        assertThat(fenced.cursor()).isEqualTo("0");
        assertThat(fenced.failing()).isFalse();

        hooked.onRead = () -> { };
        feeds.resume("hooked");
        pollReady(polls);
        ext.tester().drainOnly(OUT);
        assertThat(received).containsExactly("m1");
        assertThat(feeds.status("hooked").getFirst().cursor()).isEqualTo("1");
    }

    @Test
    void failingCursorFeedIsMarkedFailingAndKeeperAddsNoPollsWhileItRetries() throws Exception {
        pollReady(BROKEN_POLLS);
        broken.set(true);
        brokenSource.append("b1");
        ext.tester().advanceClock(Duration.ofSeconds(15));
        pollReady(BROKEN_POLLS);

        PartitionStatus failing = feeds.status("broken").getFirst();
        assertThat(failing.failing()).isTrue();
        assertThat(failing.lastError()).contains("decoder boom");

        Thread.sleep(200); // several keeper runs: the retrying poll counts, so none is added
        assertThat(queued(BROKEN_POLLS)).isEqualTo(1);

        broken.set(false);
        ext.tester().advanceClock(Duration.ofMinutes(1));
        pollReady(BROKEN_POLLS);
        ext.tester().drainOnly(OUT);
        assertThat(received).containsExactly("b1");
        assertThat(feeds.status("broken").getFirst().failing()).isFalse();
    }

    @Test
    void cursorFeedsCannotDeadLetter() {
        assertThatThrownBy(() -> Feed.of("c", MemoryFeed.<String>of()).poisonPolicy(PoisonPolicy.DEAD_LETTER))
            .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> feeds.skipFailing("idle")).isInstanceOf(UnsupportedOperationException.class);
    }

    /** A log that can answer with empty reads for a while, as a Kafka consumer's first fetch can. */
    private static final class SlowLogSource implements CursorSource<String, Long>, Bounded<String, Long>, Lag<Long> {
        final List<String> items = new CopyOnWriteArrayList<>();
        final AtomicInteger emptyReads = new AtomicInteger();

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
            int start = Math.toIntExact(cursor);
            if (emptyReads.getAndUpdate(n -> Math.max(0, n - 1)) > 0 || start >= items.size()) {
                return Page.empty(cursor);
            }
            int end = Math.min(items.size(), start + max);
            return Page.of(items.subList(start, end), (long) end, false);
        }

        @Override
        public Long after(String partition, String entry) {
            return (long) items.indexOf(entry) + 1;
        }

        @Override
        public int compare(String partition, Long left, Long right) {
            return Long.compare(left, right);
        }

        @Override
        public long behind(String partition, Long cursor) {
            return Math.max(0, items.size() - cursor);
        }
    }

    /** A source that runs a hook during each read. */
    private static final class HookedSource implements CursorSource<String, Long> {
        final List<String> items = new CopyOnWriteArrayList<>();
        volatile Runnable onRead = () -> { };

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
            onRead.run();
            int start = Math.toIntExact(cursor);
            if (start >= items.size()) {
                return Page.empty(cursor);
            }
            return Page.of(List.copyOf(items.subList(start, items.size())), (long) items.size(), false);
        }
    }

    /** A source whose broker is down until told otherwise. */
    private static final class UnreachableSource implements CursorSource<String, Long> {
        final AtomicBoolean reachable = new AtomicBoolean();
        final List<String> items = new CopyOnWriteArrayList<>();

        @Override
        public List<String> partitions() {
            if (!reachable.get()) {
                throw new IllegalStateException("broker unreachable");
            }
            return List.of(SINGLE);
        }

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
            int start = Math.toIntExact(cursor);
            if (start >= items.size()) {
                return Page.empty(cursor);
            }
            return Page.of(List.copyOf(items.subList(start, items.size())), (long) items.size(), false);
        }
    }
}
