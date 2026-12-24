package io.github.khopland.varde.feed.test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.PoisonPolicy;
import io.github.khopland.varde.feed.Position;
import io.github.khopland.varde.feed.ReplayStatus;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Regression tests for keeper scheduling, startup with unreachable sources, replays, and feed-wide pause. */
final class VardeFeedsRobustnessTest {

    private static final String IDLE_POLLS = "feed.idle";
    private static final String REPLAY_POLLS = "feed.replayable";
    private static final String FLAKY_POLLS = "feed.unreachable";
    private static final String BROKEN_POLLS = "feed.broken";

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
        .handler(new IdleFeed(idleSource))
        .handler(new MultiFeed(multiSource))
        .handler(new ReplayableFeed(replaySource))
        .handler(new UnreachableFeed(unreachable))
        .handler(new HookedFeed(hooked))
        .handler(new BrokenFeed(brokenSource, broken))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
            .configure(feeds)
            .handler(new RobustOutHandler(received))
        );

    private void pollReady(String topicName) {
        try (var _ = ext.tester().claimOnly(topicName)) {
            ext.tester().awaitIdle();
        }
    }

    private long queued(String topicName) {
        VardeAdmin.TopicStats stats = ext.varde().admin().topic(topicName).stats();
        return stats.ready() + stats.active() + stats.scheduled();
    }

    @Test
    void keeperNeitherPilesUpPollTasksNorPullsScheduledPollsForward() throws Exception {
        for (int round = 0; round < 3; round++) {
            pollReady(IDLE_POLLS);
            Thread.sleep(200); // several keeper runs
            VardeAdmin.TopicStats stats = ext.varde().admin().topic(IDLE_POLLS).stats();
            assertThat(stats.ready()).as("keeper must not make the hourly poll due now").isZero();
            assertThat(queued(IDLE_POLLS)).as("one pending poll for the idle partition").isEqualTo(1);
            ext.tester().advanceClock(Duration.ofHours(2));
        }
        idleSource.append("late");
        pollReady(IDLE_POLLS);
        ext.tester().drainOnly(RobustOutHandler.class);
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
        ext.tester().drainOnly(RobustOutHandler.class);
        assertThat(received).containsExactly("hello");
    }

    @Test
    void replayWaitsThroughEmptyReadsUntilTheRangeIsRead() {
        replaySource.items.addAll(List.of("r0", "r1", "r2"));
        pollReady(REPLAY_POLLS);
        ext.tester().drainOnly(RobustOutHandler.class);
        received.clear();

        replaySource.emptyReads.set(2);
        String id = feeds.feed("replayable").partition("0").replay(Position.cursor("0"), Position.cursor("3"));
        pollReady(REPLAY_POLLS);
        assertThat(feeds.feed("replayable").replays()).singleElement()
            .extracting(ReplayStatus::state).isEqualTo(ReplayStatus.State.RUNNING);

        for (int i = 0; i < 3; i++) {
            ext.tester().advanceClock(Duration.ofSeconds(15));
            pollReady(REPLAY_POLLS);
        }
        ext.tester().drainOnly(RobustOutHandler.class);
        ReplayStatus status = feeds.feed("replayable").replays().getFirst();
        assertThat(status.id()).isEqualTo(id);
        assertThat(status.state()).isEqualTo(ReplayStatus.State.COMPLETED);
        assertThat(status.itemsReplayed()).isEqualTo(3);
        assertThat(received).containsExactly("r0", "r1", "r2");
    }

    @Test
    void replayPastTheEndOfTheSourceFinishesOnceCaughtUp() {
        replaySource.items.addAll(List.of("r0", "r1"));
        feeds.feed("replayable").partition("0").replay(Position.cursor("0"), Position.cursor("100"));
        for (int i = 0; i < 3; i++) {
            pollReady(REPLAY_POLLS);
            ext.tester().advanceClock(Duration.ofSeconds(15));
        }
        ReplayStatus status = feeds.feed("replayable").replays().stream()
            .filter(r -> r.toCursor().equals("100")).findFirst().orElseThrow();
        assertThat(status.state()).isEqualTo(ReplayStatus.State.COMPLETED);
        assertThat(status.itemsReplayed()).isEqualTo(2);
    }

    @Test
    void pausingAWholeFeedCoversPartitionsFoundLater() {
        unreachable.reachable.set(true);
        feeds.feed("multi").pause();
        multiSource.addPartition("b");
        feeds.seedAllPartitions();
        assertThat(feeds.feed("multi").status().partitions()).extracting(PartitionStatus::partition, PartitionStatus::paused)
            .containsExactly(
                org.assertj.core.groups.Tuple.tuple("a", true),
                org.assertj.core.groups.Tuple.tuple("b", true));

        // Pausing the feed doesn't touch the partitions' own flags
        assertThat(feeds.feed("multi").status().partitions()).extracting(PartitionStatus::partitionPaused).containsOnly(false);
        assertThat(feeds.feed("multi").status().partitions()).extracting(PartitionStatus::feedPaused).containsOnly(true);

        feeds.feed("multi").resume();
        multiSource.addPartition("c");
        feeds.seedAllPartitions();
        assertThat(feeds.feed("multi").status().partitions()).extracting(PartitionStatus::paused).containsOnly(false);
    }

    @Test
    void resumingAFeedLeavesPartitionsPausedOnTheirOwnPaused() {
        unreachable.reachable.set(true);
        multiSource.addPartition("b");
        feeds.seedAllPartitions();

        feeds.feed("multi").partition("b").pause();
        feeds.feed("multi").pause();
        feeds.feed("multi").resume();
        assertThat(feeds.feed("multi").status().partitions()).extracting(PartitionStatus::partition, PartitionStatus::paused)
            .containsExactly(
                org.assertj.core.groups.Tuple.tuple("a", false),
                org.assertj.core.groups.Tuple.tuple("b", true));

        // Resuming a partition while its feed is paused keeps it paused by the feed
        feeds.feed("multi").pause();
        feeds.feed("multi").partition("b").resume();
        PartitionStatus b = feeds.feed("multi").status().partitions().get(1);
        assertThat(b.partitionPaused()).isFalse();
        assertThat(b.feedPaused()).isTrue();
        assertThat(b.paused()).isTrue();
    }

    @Test
    void resettingAFeedResumesThePartitionsThatWerePausedOnTheirOwn() {
        unreachable.reachable.set(true);
        multiSource.addPartition("b");
        multiSource.addPartition("c");
        feeds.seedAllPartitions();
        feeds.feed("multi").partition("b").pause("it failed", "varde-auto-stop");
        feeds.feed("multi").partition("c").pause();

        feeds.feed("multi").partition("b").reset();
        assertThat(feeds.feed("multi").status().partitions()).extracting(PartitionStatus::paused).containsExactly(false, false, true);

        feeds.feed("multi").pause();
        feeds.feed("multi").reset();
        assertThat(feeds.feed("multi").status().partitions()).extracting(PartitionStatus::paused).containsOnly(false);
        assertThat(feeds.feed("multi").status().paused()).isFalse();
    }

    @Test
    void pausingAFeedFencesAPollAlreadyRunning() {
        String polls = "feed.hooked";
        hooked.items.add("m1");
        // The feed is paused while the poll is between its read and its commit
        hooked.onRead = () -> feeds.feed("hooked").pause();
        pollReady(polls);
        ext.tester().drainOnly(RobustOutHandler.class);
        assertThat(received).isEmpty();
        PartitionStatus fenced = feeds.feed("hooked").status().partitions().getFirst();
        assertThat(fenced.cursor()).isEqualTo("0");
        assertThat(fenced.failing()).isFalse();

        hooked.onRead = () -> { };
        feeds.feed("hooked").resume();
        pollReady(polls);
        ext.tester().drainOnly(RobustOutHandler.class);
        assertThat(received).containsExactly("m1");
        assertThat(feeds.feed("hooked").status().partitions().getFirst().cursor()).isEqualTo("1");
    }

    @Test
    void failingCursorFeedIsMarkedFailingAndKeeperAddsNoPollsWhileItRetries() throws Exception {
        pollReady(BROKEN_POLLS);
        broken.set(true);
        brokenSource.append("b1");
        ext.tester().advanceClock(Duration.ofSeconds(15));
        pollReady(BROKEN_POLLS);

        PartitionStatus failing = feeds.feed("broken").status().partitions().getFirst();
        assertThat(failing.failing()).isTrue();
        assertThat(failing.lastError()).contains("decoder boom");

        Thread.sleep(200); // several keeper runs: the retrying poll counts, so none is added
        assertThat(queued(BROKEN_POLLS)).isEqualTo(1);

        broken.set(false);
        ext.tester().advanceClock(Duration.ofMinutes(1));
        pollReady(BROKEN_POLLS);
        ext.tester().drainOnly(RobustOutHandler.class);
        assertThat(received).containsExactly("b1");
        assertThat(feeds.feed("broken").status().partitions().getFirst().failing()).isFalse();
    }

    @Test
    void cursorFeedsAllowDeadLetterAndSkipFailing() {
        assertThat(VardeFeeds.of(new DeadLetterCursorFeed()).feeds()).hasSize(1);
        feeds.feed("idle").skipFailing();
        assertThat(feeds.feed("idle").status().partitions()).isNotEmpty();
    }

    // -------------------------------------------------------------------------
    // Topic & Feed handlers
    // -------------------------------------------------------------------------

    @VardeName("robust-out")
    private static final class RobustOutHandler implements TopicHandler<String> {
        private final List<String> received;

        RobustOutHandler(List<String> received) {
            this.received = received;
        }

        @Override
        public Decision handle(Task<String> task) {
            received.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("idle")
    private static final class IdleFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;

        IdleFeed(MemoryFeed<String> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofHours(1));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(RobustOutHandler.class, entry, entry);
        }
    }

    @VardeName("multi")
    private static final class MultiFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;

        MultiFeed(MemoryFeed<String> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(RobustOutHandler.class, entry, entry);
        }
    }

    @VardeName("replayable")
    private static final class ReplayableFeed implements FeedHandler<String> {
        private final SlowLogSource source;

        ReplayableFeed(SlowLogSource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(10).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(RobustOutHandler.class, entry, entry);
        }
    }

    @VardeName("unreachable")
    private static final class UnreachableFeed implements FeedHandler<String> {
        private final UnreachableSource source;

        UnreachableFeed(UnreachableSource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(RobustOutHandler.class, entry, entry);
        }
    }

    @VardeName("hooked")
    private static final class HookedFeed implements FeedHandler<String> {
        private final HookedSource source;

        HookedFeed(HookedSource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(RobustOutHandler.class, entry, entry);
        }
    }

    @VardeName("broken")
    private static final class BrokenFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;
        private final AtomicBoolean broken;

        BrokenFeed(MemoryFeed<String> source, AtomicBoolean broken) {
            this.source = source;
            this.broken = broken;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            if (broken.get()) {
                throw new IllegalStateException("decoder boom");
            }
            ctx.push(RobustOutHandler.class, entry, entry);
        }
    }

    @VardeName("c")
    private static final class DeadLetterCursorFeed implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return MemoryFeed.<String>of();
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.poisonPolicy(PoisonPolicy.DEAD_LETTER);
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(RobustOutHandler.class, entry, entry);
        }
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
