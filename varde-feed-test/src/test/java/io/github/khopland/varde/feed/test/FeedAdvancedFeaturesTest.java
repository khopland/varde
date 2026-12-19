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
        feeds.admin().pollNow(feedName);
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
        int cleared = feeds.admin().clearDeduplicationKeys("dedup");
        assertThat(cleared).isEqualTo(3);

        dedupSource.append(new Entry("a", 6));
        pollFeedOnce("dedup");
        ext.tester().drainOnly(DedupOutHandler.class);
        assertThat(dedupOut).containsExactly("a#1", "b#3", "c#5", "a#6");

        // resetAndRestart clears dedup keys and replays from beginning
        dedupOut.clear();
        feeds.admin().resetAndRestart("dedup");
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

        PartitionStatus onceStatus = feeds.admin().status("once").getFirst();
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
        assertThat(feeds.admin().status("stop").getFirst().completed()).isTrue();

        // 3) Manual complete stops a running feed, and resetAndRestart re-enables it
        feeds.admin().complete("dedup");
        assertThat(feeds.admin().status("dedup").getFirst().completed()).isTrue();
        dedupSource.append(new Entry("after-complete", 99));
        pollFeedOnce("dedup");
        ext.tester().drainOnly(DedupOutHandler.class);
        assertThat(dedupOut).isEmpty();

        feeds.admin().resetAndRestart("dedup");
        assertThat(feeds.admin().status("dedup").getFirst().completed()).isFalse();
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
        feeds.admin().resetAndRestart("back");
        feeds.admin().resetAndRestart("btf");

        // BACKWARD_ONCE: reads 5,4 then 3,2 then 1, then marks completed
        pollFeedOnce("back");
        pollFeedOnce("back");
        pollFeedOnce("back");
        ext.tester().drainOnly(BackOutHandler.class);
        assertThat(backOut).containsExactly("b5#5", "b4#4", "b3#3", "b2#2", "b1#1");
        assertThat(feeds.admin().status("back").getFirst().completed()).isTrue();

        // BACKWARD_THEN_FORWARD: scans 5..1 backward, switches to forward cursor 5 (initialScanDone=true)
        pollFeedOnce("btf");
        pollFeedOnce("btf");
        pollFeedOnce("btf");
        ext.tester().drainOnly(BtfOutHandler.class);
        assertThat(btfOut).containsExactly("f5#5", "f4#4", "f3#3", "f2#2", "f1#1");

        PartitionStatus btfStatus = feeds.admin().status("btf").getFirst();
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
        String cursorBefore = feeds.admin().status("pub").getFirst().cursor();

        // Inject: k1 emitted, skip-1 filtered, k1 dup skipped
        int emitted = feeds.admin().inject("pub", List.of(
            new Entry("k1", 100),
            new Entry("skip-1", 101),
            new Entry("k1", 102)
        ));
        assertThat(emitted).isEqualTo(1);
        assertThat(feeds.admin().status("pub").getFirst().cursor()).isEqualTo(cursorBefore);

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
        FeedStatus status = feeds.admin().feedStatus("paused-feed");
        assertThat(status.paused()).isTrue();
        assertThat(status.direction()).isEqualTo(FeedDirection.FORWARD);
        assertThat(status.deduplicated()).isFalse();

        // Pause with metadata updates FeedStatus and PartitionStatus
        feeds.admin().pause("dedup", "upstream outage", "oncall");
        FeedStatus dedupStatus = feeds.admin().feedStatus("dedup");
        assertThat(dedupStatus.paused()).isTrue();
        assertThat(dedupStatus.pausedAt()).isNotNull();
        assertThat(dedupStatus.pausedReason()).isEqualTo("upstream outage");
        assertThat(dedupStatus.pausedBy()).isEqualTo("oncall");
        assertThat(dedupStatus.deduplicated()).isTrue();

        feeds.admin().pause("dedup", FeedSource.SINGLE, "partition hold", "alice");
        PartitionStatus part = feeds.admin().status("dedup").getFirst();
        assertThat(part.paused()).isTrue();
        assertThat(part.pausedReason()).isEqualTo("partition hold");
        assertThat(part.pausedBy()).isEqualTo("alice");

        feeds.admin().resume("dedup");
        feeds.admin().resume("dedup", FeedSource.SINGLE);
        assertThat(feeds.admin().feedStatus("dedup").paused()).isFalse();
        assertThat(feeds.admin().feedStatus("dedup").pausedReason()).isNull();

        // Read-only peek operations never move cursor or emit tasks
        pausedSource.append(List.of(new Entry("p1", 1), new Entry("p2", 2), new Entry("p3", 3), new Entry("p4", 4)));
        String cursorBefore = feeds.admin().status("paused-feed").getFirst().cursor();

        PeekPage<?> beginning = feeds.admin().peekBeginning("paused-feed", FeedSource.SINGLE, 2);
        assertThat(beginning.entries()).hasSize(2);
        assertThat(beginning.nextCursor()).isEqualTo("2");
        assertThat(beginning.more()).isTrue();

        PeekPage<?> at2 = feeds.admin().peekAt("paused-feed", FeedSource.SINGLE, "2", 2);
        assertThat(at2.entries()).hasSize(2);
        assertThat(at2.nextCursor()).isEqualTo("4");

        PeekPage<?> back = feeds.admin().peekBackward("paused-feed", FeedSource.SINGLE, "4", 2);
        assertThat(back.entries()).hasSize(2);
        assertThat(back.nextCursor()).isEqualTo("2");

        PeekPage<?> current = feeds.admin().peekCurrent("paused-feed", FeedSource.SINGLE, 3);
        assertThat(current.entries()).hasSize(3);

        assertThat(feeds.admin().status("paused-feed").getFirst().cursor()).isEqualTo(cursorBefore);
        assertThat(pausedOut).isEmpty();

        // Global startNewFeedsPaused(true) starts new feeds paused, unless overridden with startPaused(false)
        MemoryFeed<Entry> globalSrc = MemoryFeed.of();
        MemoryFeed<Entry> optOutSrc = MemoryFeed.of();
        VardeFeeds f1 = VardeFeeds.builder()
            .startNewFeedsPaused(true)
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
            assertThat(f1.admin().feedStatus("global-paused-feed").paused()).isTrue();
            assertThat(f1.admin().feedStatus("global-optout-feed").paused()).isFalse();
            f1.admin().resume("global-paused-feed");
        }

        VardeFeeds f2 = VardeFeeds.builder()
            .startNewFeedsPaused(true)
            .handler(new GlobalPausedFeed(globalSrc))
            .build();
        try (Varde v2 = Varde.builder(ext.dataSource())
                .migrateSchema(false)
                .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
                .configure(f2)
                .handler(new GlobalPausedOutHandler())
                .build()) {
            v2.start();
            assertThat(f2.admin().feedStatus("global-paused-feed").paused()).isFalse();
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
