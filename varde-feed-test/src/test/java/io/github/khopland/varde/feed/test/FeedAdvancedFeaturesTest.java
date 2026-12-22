package io.github.khopland.varde.feed.test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedDirection;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.FeedStatus;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.PeekPage;
import io.github.khopland.varde.feed.Position;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end tests for persistent cross-page deduplication, backward and one-shot reading,
 * {@code stopWhen}, manual completion, synthetic {@code inject}, {@code startPaused}, pause
 * metadata, and read-only peeking.
 */
final class FeedAdvancedFeaturesTest {

    record Entry(String key, int seq) {}

    private final List<String> dedupOut = new CopyOnWriteArrayList<>();
    private final List<String> onceOut = new CopyOnWriteArrayList<>();
    private final List<String> stopOut = new CopyOnWriteArrayList<>();
    private final List<String> backOut = new CopyOnWriteArrayList<>();
    private final List<String> btfOut = new CopyOnWriteArrayList<>();
    private final List<String> pubOut = new CopyOnWriteArrayList<>();
    private final List<String> pausedOut = new CopyOnWriteArrayList<>();

    private final MemoryFeed<Entry> dedupSource = MemoryFeed.of();
    private final MemoryFeed<Entry> onceSource = MemoryFeed.of();
    private final MemoryFeed<Entry> stopSource = MemoryFeed.of();
    private final MemoryFeed<Entry> backSource = MemoryFeed.of();
    private final MemoryFeed<Entry> btfSource = MemoryFeed.of();
    private final MemoryFeed<Entry> pubSource = MemoryFeed.of();
    private final MemoryFeed<Entry> pausedSource = MemoryFeed.of();

    private final VardeFeeds feeds = VardeFeeds.builder()
        .handler(new DedupFeed(dedupSource))
        .handler(new OnceFeed(onceSource))
        .handler(new StopFeed(stopSource))
        .handler(new BackFeed(backSource))
        .handler(new BtfFeed(btfSource))
        .handler(new PubFeed(pubSource))
        .handler(new PausedFeed(pausedSource))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
            .configure(feeds)
            .handler(new DedupOutHandler(dedupOut))
            .handler(new OnceOutHandler(onceOut))
            .handler(new StopOutHandler(stopOut))
            .handler(new BackOutHandler(backOut))
            .handler(new BtfOutHandler(btfOut))
            .handler(new PubOutHandler(pubOut))
            .handler(new PausedOutHandler(pausedOut))
        );

    private void pollFeedOnce(String feedName) {
        feeds.feed(feedName).pollNow();
        try (var _ = ext.tester().claimOnly("feed." + feedName)) {
            ext.tester().awaitIdle();
        }
    }

    @Test
    void persistentCrossPageDeduplicationAndClear() {
        // Page 1: [a#1, a#2] (within-page dup); Page 2: [b#3, a#4] (cross-page dup); Page 3: [c#5]
        dedupSource.append(List.of(
            new Entry("a", 1),
            new Entry("a", 2),
            new Entry("b", 3),
            new Entry("a", 4),
            new Entry("c", 5)
        ));

        pollFeedOnce("dedup");
        pollFeedOnce("dedup");
        pollFeedOnce("dedup");
        ext.tester().drainOnly(DedupOutHandler.class);

        assertThat(dedupOut).containsExactly("a#1", "b#3", "c#5");

        // Clear dedup keys and append "a#6": now accepted
        int cleared = feeds.feed("dedup").clearDeduplicationKeys();
        assertThat(cleared).isEqualTo(3);

        dedupSource.append(new Entry("a", 6));
        pollFeedOnce("dedup");
        ext.tester().drainOnly(DedupOutHandler.class);
        assertThat(dedupOut).containsExactly("a#1", "b#3", "c#5", "a#6");

        // reset clears dedup keys and replays from beginning
        dedupOut.clear();
        feeds.feed("dedup").reset();
        pollFeedOnce("dedup");
        pollFeedOnce("dedup");
        pollFeedOnce("dedup");
        ext.tester().drainOnly(DedupOutHandler.class);
        assertThat(dedupOut).containsExactly("a#1", "b#3", "c#5");
    }

    @Test
    void forwardOnceStopWhenAndManualComplete() {
        // 1) FORWARD_ONCE drains existing entries and marks partition completed
        onceSource.append(List.of(new Entry("o1", 1), new Entry("o2", 2), new Entry("o3", 3)));
        pollFeedOnce("once");
        pollFeedOnce("once");
        ext.tester().drainOnly(OnceOutHandler.class);
        assertThat(onceOut).containsExactly("o1#1", "o2#2", "o3#3");

        PartitionStatus onceStatus = feeds.feed("once").status().partitions().getFirst();
        assertThat(onceStatus.completed()).isTrue();
        assertThat(onceStatus.completedAt()).isNotNull();

        // Further entries are NOT polled once completed
        onceSource.append(new Entry("o4", 4));
        pollFeedOnce("once");
        ext.tester().drainOnly(OnceOutHandler.class);
        assertThat(onceOut).containsExactly("o1#1", "o2#2", "o3#3");

        // 2) stopWhen stops before matching entry and marks completed
        stopSource.append(List.of(new Entry("s1", 1), new Entry("s2", 2), new Entry("STOP", 3), new Entry("s4", 4)));
        pollFeedOnce("stop");
        ext.tester().drainOnly(StopOutHandler.class);
        assertThat(stopOut).containsExactly("s1#1", "s2#2");
        assertThat(feeds.feed("stop").status().partitions().getFirst().completed()).isTrue();

        // 3) Manual complete stops a running feed, and reset re-enables it
        feeds.feed("dedup").complete();
        assertThat(feeds.feed("dedup").status().partitions().getFirst().completed()).isTrue();
        dedupSource.append(new Entry("after-complete", 99));
        pollFeedOnce("dedup");
        ext.tester().drainOnly(DedupOutHandler.class);
        assertThat(dedupOut).isEmpty();

        feeds.feed("dedup").reset();
        assertThat(feeds.feed("dedup").status().partitions().getFirst().completed()).isFalse();
        pollFeedOnce("dedup");
        ext.tester().drainOnly(DedupOutHandler.class);
        assertThat(dedupOut).containsExactly("after-complete#99");
    }

    @Test
    void backwardAndBackwardThenForwardReading() {
        // Seed entries before seeking/starting backward passes
        for (int i = 1; i <= 5; i++) {
            backSource.append(new Entry("b" + i, i));
            btfSource.append(new Entry("f" + i, i));
        }
        // Reset both feeds now that entries exist so initial cursor = latest (5)
        feeds.feed("back").reset();
        feeds.feed("btf").reset();

        // BACKWARD_ONCE: reads 5,4 then 3,2 then 1, then marks completed
        pollFeedOnce("back");
        pollFeedOnce("back");
        pollFeedOnce("back");
        ext.tester().drainOnly(BackOutHandler.class);
        assertThat(backOut).containsExactly("b5#5", "b4#4", "b3#3", "b2#2", "b1#1");
        assertThat(feeds.feed("back").status().partitions().getFirst().completed()).isTrue();

        // BACKWARD_THEN_FORWARD: scans 5..1 backward, switches to forward cursor 5 (initialScanDone=true)
        pollFeedOnce("btf");
        pollFeedOnce("btf");
        pollFeedOnce("btf");
        ext.tester().drainOnly(BtfOutHandler.class);
        assertThat(btfOut).containsExactly("f5#5", "f4#4", "f3#3", "f2#2", "f1#1");

        PartitionStatus btfStatus = feeds.feed("btf").status().partitions().getFirst();
        assertThat(btfStatus.completed()).isFalse();
        assertThat(btfStatus.initialScanDone()).isTrue();
        assertThat(btfStatus.cursor()).isEqualTo("5");

        // Append new entries 6, 7 and poll forward: emits only 6, 7
        btfSource.append(List.of(new Entry("f6", 6), new Entry("f7", 7)));
        pollFeedOnce("btf");
        ext.tester().drainOnly(BtfOutHandler.class);
        assertThat(btfOut).containsExactly("f5#5", "f4#4", "f3#3", "f2#2", "f1#1", "f6#6", "f7#7");
    }

    @Test
    void injectAppliesFilterAndMutualDeduplicationWithoutMovingCursor() {
        pubSource.append(List.of(new Entry("k1", 1), new Entry("k2", 2)));
        String cursorBefore = feeds.feed("pub").status().partitions().getFirst().cursor();

        // Inject: k1 emitted, skip-1 filtered, k1 dup skipped
        int emitted = feeds.of(PubFeed.class).inject(List.of(
            new Entry("k1", 100),
            new Entry("skip-1", 101),
            new Entry("k1", 102)
        ));
        assertThat(emitted).isEqualTo(1);
        assertThat(feeds.feed("pub").status().partitions().getFirst().cursor()).isEqualTo(cursorBefore);

        ext.tester().drainOnly(PubOutHandler.class);
        assertThat(pubOut).containsExactly("k1#100");

        // Live poll now reads k1 and k2 from source; k1 is suppressed because inject already claimed it!
        pollFeedOnce("pub");
        ext.tester().drainOnly(PubOutHandler.class);
        assertThat(pubOut).containsExactly("k1#100", "k2#2");
    }

    @Test
    void startPausedPauseMetadataFeedStatusAndReadOnlyPeek() {
        // Per-feed startPaused(true) started paused
        FeedStatus status = feeds.feed("paused-feed").status();
        assertThat(status.paused()).isTrue();
        assertThat(status.direction()).isEqualTo(FeedDirection.FORWARD);
        assertThat(status.deduplicated()).isFalse();

        // Pause with metadata updates FeedStatus and PartitionStatus
        feeds.feed("dedup").pause("upstream outage", "oncall");
        FeedStatus dedupStatus = feeds.feed("dedup").status();
        assertThat(dedupStatus.paused()).isTrue();
        assertThat(dedupStatus.pausedAt()).isNotNull();
        assertThat(dedupStatus.pausedReason()).isEqualTo("upstream outage");
        assertThat(dedupStatus.pausedBy()).isEqualTo("oncall");
        assertThat(dedupStatus.deduplicated()).isTrue();

        feeds.feed("dedup").partition(FeedSource.SINGLE).pause("partition hold", "alice");
        PartitionStatus part = feeds.feed("dedup").status().partitions().getFirst();
        assertThat(part.paused()).isTrue();
        assertThat(part.pausedReason()).isEqualTo("partition hold");
        assertThat(part.pausedBy()).isEqualTo("alice");

        feeds.feed("dedup").resume();
        feeds.feed("dedup").partition(FeedSource.SINGLE).resume();
        assertThat(feeds.feed("dedup").status().paused()).isFalse();
        assertThat(feeds.feed("dedup").status().pausedReason()).isNull();

        // Read-only peek operations never move cursor or emit tasks
        pausedSource.append(List.of(new Entry("p1", 1), new Entry("p2", 2), new Entry("p3", 3), new Entry("p4", 4)));
        String cursorBefore = feeds.feed("paused-feed").status().partitions().getFirst().cursor();

        PeekPage<?> beginning = feeds.feed("paused-feed").partition(FeedSource.SINGLE).peek(Position.BEGINNING, 2);
        assertThat(beginning.entries()).hasSize(2);
        assertThat(beginning.nextCursor()).isEqualTo("2");
        assertThat(beginning.more()).isTrue();

        PeekPage<?> at2 = feeds.feed("paused-feed").partition(FeedSource.SINGLE).peek(Position.cursor("2"), 2);
        assertThat(at2.entries()).hasSize(2);
        assertThat(at2.nextCursor()).isEqualTo("4");

        PeekPage<?> back = feeds.feed("paused-feed").partition(FeedSource.SINGLE).peekBackward(Position.cursor("4"), 2);
        assertThat(back.entries()).hasSize(2);
        assertThat(back.nextCursor()).isEqualTo("2");

        PeekPage<?> current = feeds.feed("paused-feed").partition(FeedSource.SINGLE).peek(Position.CURRENT, 3);
        assertThat(current.entries()).hasSize(3);

        assertThat(feeds.feed("paused-feed").status().partitions().getFirst().cursor()).isEqualTo(cursorBefore);
        assertThat(pausedOut).isEmpty();

        // Global defaultFeedOptions(options -> options.startPaused(true)) starts new feeds paused, unless overridden with startPaused(false)
        MemoryFeed<Entry> globalSrc = MemoryFeed.of();
        MemoryFeed<Entry> optOutSrc = MemoryFeed.of();
        VardeFeeds f1 = VardeFeeds.builder()
            .defaultFeedOptions(options -> options.startPaused(true))
            .handler(new GlobalPausedFeed(globalSrc))
            .handler(new GlobalOptOutFeed(optOutSrc))
            .build();
        try (Varde v1 = Varde.builder(ext.dataSource())
                .migrateSchema(false)
                .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
                .configure(f1)
                .handler(new GlobalPausedOutHandler())
                .build()) {
            v1.start();
            assertThat(f1.feed("global-paused-feed").status().paused()).isTrue();
            assertThat(f1.feed("global-optout-feed").status().paused()).isFalse();
            f1.feed("global-paused-feed").resume();
        }

        VardeFeeds f2 = VardeFeeds.builder()
            .defaultFeedOptions(options -> options.startPaused(true))
            .handler(new GlobalPausedFeed(globalSrc))
            .build();
        try (Varde v2 = Varde.builder(ext.dataSource())
                .migrateSchema(false)
                .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
                .configure(f2)
                .handler(new GlobalPausedOutHandler())
                .build()) {
            v2.start();
            assertThat(f2.feed("global-paused-feed").status().paused()).isFalse();
        }
    }

    // -------------------------------------------------------------------------
    // Topic handlers
    // -------------------------------------------------------------------------

    @VardeName("feed-dedup-out")
    private static final class DedupOutHandler implements TopicHandler<String> {
        private final List<String> out;

        DedupOutHandler(List<String> out) {
            this.out = out;
        }

        @Override
        public Decision handle(Task<String> task) {
            out.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("feed-once-out")
    private static final class OnceOutHandler implements TopicHandler<String> {
        private final List<String> out;

        OnceOutHandler(List<String> out) {
            this.out = out;
        }

        @Override
        public Decision handle(Task<String> task) {
            out.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("feed-stop-out")
    private static final class StopOutHandler implements TopicHandler<String> {
        private final List<String> out;

        StopOutHandler(List<String> out) {
            this.out = out;
        }

        @Override
        public Decision handle(Task<String> task) {
            out.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("feed-back-out")
    private static final class BackOutHandler implements TopicHandler<String> {
        private final List<String> out;

        BackOutHandler(List<String> out) {
            this.out = out;
        }

        @Override
        public Decision handle(Task<String> task) {
            out.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("feed-btf-out")
    private static final class BtfOutHandler implements TopicHandler<String> {
        private final List<String> out;

        BtfOutHandler(List<String> out) {
            this.out = out;
        }

        @Override
        public Decision handle(Task<String> task) {
            out.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("feed-pub-out")
    private static final class PubOutHandler implements TopicHandler<String> {
        private final List<String> out;

        PubOutHandler(List<String> out) {
            this.out = out;
        }

        @Override
        public Decision handle(Task<String> task) {
            out.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("feed-paused-out")
    private static final class PausedOutHandler implements TopicHandler<String> {
        private final List<String> out;

        PausedOutHandler(List<String> out) {
            this.out = out;
        }

        @Override
        public Decision handle(Task<String> task) {
            out.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("g-paused-out")
    private static final class GlobalPausedOutHandler implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    // -------------------------------------------------------------------------
    // Feed handlers
    // -------------------------------------------------------------------------

    @VardeName("dedup")
    private static final class DedupFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        DedupFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public String dedupKey(Entry entry) {
            return entry.key();
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.push(DedupOutHandler.class, value, value);
        }
    }

    @VardeName("once")
    private static final class OnceFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        OnceFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public FeedDirection direction() {
            return FeedDirection.FORWARD_ONCE;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.push(OnceOutHandler.class, value, value);
        }
    }

    @VardeName("stop")
    private static final class StopFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        StopFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public boolean stopWhen(Entry entry) {
            return entry.key().equals("STOP");
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(5).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.push(StopOutHandler.class, value, value);
        }
    }

    @VardeName("back")
    private static final class BackFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        BackFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public FeedDirection direction() {
            return FeedDirection.BACKWARD_ONCE;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.push(BackOutHandler.class, value, value);
        }
    }

    @VardeName("btf")
    private static final class BtfFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        BtfFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public FeedDirection direction() {
            return FeedDirection.BACKWARD_THEN_FORWARD;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.push(BtfOutHandler.class, value, value);
        }
    }

    @VardeName("pub")
    private static final class PubFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        PubFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public boolean accept(Entry entry) {
            return !entry.key().startsWith("skip");
        }

        @Override
        public String dedupKey(Entry entry) {
            return entry.key();
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(5).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.push(PubOutHandler.class, value, value);
        }
    }

    @VardeName("paused-feed")
    private static final class PausedFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        PausedFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.startPaused(true).pageSize(5).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            String value = entry.key() + "#" + entry.seq();
            ctx.push(PausedOutHandler.class, value, value);
        }
    }

    @VardeName("global-paused-feed")
    private static final class GlobalPausedFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        GlobalPausedFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            ctx.push(GlobalPausedOutHandler.class, entry.key(), entry.key());
        }
    }

    @VardeName("global-optout-feed")
    private static final class GlobalOptOutFeed implements FeedHandler<Entry> {
        private final MemoryFeed<Entry> source;

        GlobalOptOutFeed(MemoryFeed<Entry> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.startPaused(false);
        }

        @Override
        public void onEntry(Entry entry, FeedContext ctx) {
            ctx.push(GlobalPausedOutHandler.class, entry.key(), entry.key());
        }
    }
}
