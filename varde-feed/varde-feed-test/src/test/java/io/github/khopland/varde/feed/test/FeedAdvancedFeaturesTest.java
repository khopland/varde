package io.github.khopland.varde.feed.test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.FeedDirection;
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
 * {@code stopWhen}, manual completion, synthetic {@code publish}, {@code startPaused}, pause
 * metadata, and read-only peeking.
 */
class FeedAdvancedFeaturesTest {

    record Entry(String key, int seq) {}

    private static final TopicRef<String> DEDUP_OUT = TopicRef.of("feed-dedup-out", String.class);
    private static final TopicRef<String> ONCE_OUT = TopicRef.of("feed-once-out", String.class);
    private static final TopicRef<String> STOP_OUT = TopicRef.of("feed-stop-out", String.class);
    private static final TopicRef<String> BACK_OUT = TopicRef.of("feed-back-out", String.class);
    private static final TopicRef<String> BTF_OUT = TopicRef.of("feed-btf-out", String.class);
    private static final TopicRef<String> PUB_OUT = TopicRef.of("feed-pub-out", String.class);
    private static final TopicRef<String> PAUSED_OUT = TopicRef.of("feed-paused-out", String.class);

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
        .feed(Feed.of("dedup", dedupSource)
            .to(DEDUP_OUT, e -> e.key() + "#" + e.seq(), e -> e.key() + "#" + e.seq())
            .deduplicateBy(Entry::key)
            .pageSize(2)
            .pollInterval(Duration.ofSeconds(10)))
        .feed(Feed.of("once", onceSource)
            .to(ONCE_OUT, e -> e.key() + "#" + e.seq(), e -> e.key() + "#" + e.seq())
            .direction(FeedDirection.FORWARD_ONCE)
            .pageSize(2)
            .pollInterval(Duration.ofSeconds(10)))
        .feed(Feed.of("stop", stopSource)
            .to(STOP_OUT, e -> e.key() + "#" + e.seq(), e -> e.key() + "#" + e.seq())
            .stopWhen(e -> e.key().equals("STOP"))
            .pageSize(5)
            .pollInterval(Duration.ofSeconds(10)))
        .feed(Feed.of("back", backSource)
            .to(BACK_OUT, e -> e.key() + "#" + e.seq(), e -> e.key() + "#" + e.seq())
            .direction(FeedDirection.BACKWARD)
            .pageSize(2)
            .pollInterval(Duration.ofSeconds(10)))
        .feed(Feed.of("btf", btfSource)
            .to(BTF_OUT, e -> e.key() + "#" + e.seq(), e -> e.key() + "#" + e.seq())
            .direction(FeedDirection.BACKWARD_THEN_FORWARD)
            .pageSize(2)
            .pollInterval(Duration.ofSeconds(10)))
        .feed(Feed.of("pub", pubSource)
            .to(PUB_OUT, e -> e.key() + "#" + e.seq(), e -> e.key() + "#" + e.seq())
            .filter(e -> !e.key().startsWith("skip"))
            .deduplicateBy(Entry::key)
            .pageSize(5)
            .pollInterval(Duration.ofSeconds(10)))
        .feed(Feed.of("paused-feed", pausedSource)
            .to(PAUSED_OUT, e -> e.key() + "#" + e.seq(), e -> e.key() + "#" + e.seq())
            .startPaused(true)
            .pageSize(5)
            .pollInterval(Duration.ofSeconds(10)))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .configure(feeds)
            .topic(DEDUP_OUT, seq(), t -> { dedupOut.add(t.payload()); return Decision.success(); })
            .topic(ONCE_OUT, seq(), t -> { onceOut.add(t.payload()); return Decision.success(); })
            .topic(STOP_OUT, seq(), t -> { stopOut.add(t.payload()); return Decision.success(); })
            .topic(BACK_OUT, seq(), t -> { backOut.add(t.payload()); return Decision.success(); })
            .topic(BTF_OUT, seq(), t -> { btfOut.add(t.payload()); return Decision.success(); })
            .topic(PUB_OUT, seq(), t -> { pubOut.add(t.payload()); return Decision.success(); })
            .topic(PAUSED_OUT, seq(), t -> { pausedOut.add(t.payload()); return Decision.success(); })
        );

    private static TopicOptions seq() {
        return TopicOptions.builder().concurrency(1).batchSize(1).build();
    }

    private void pollFeedOnce(String feedName) {
        feeds.pollNow(feedName);
        try (var _ = ext.tester().claimOnly(TopicRef.of("feed." + feedName, String.class))) {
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
        ext.tester().drainOnly(DEDUP_OUT);

        assertThat(dedupOut).containsExactly("a#1", "b#3", "c#5");

        // Clear dedup keys and append "a#6": now accepted
        int cleared = feeds.clearDeduplicationKeys("dedup");
        assertThat(cleared).isEqualTo(3);

        dedupSource.append(new Entry("a", 6));
        pollFeedOnce("dedup");
        ext.tester().drainOnly(DEDUP_OUT);
        assertThat(dedupOut).containsExactly("a#1", "b#3", "c#5", "a#6");

        // resetAndRestart clears dedup keys and replays from beginning
        dedupOut.clear();
        feeds.resetAndRestart("dedup");
        pollFeedOnce("dedup");
        pollFeedOnce("dedup");
        pollFeedOnce("dedup");
        ext.tester().drainOnly(DEDUP_OUT);
        assertThat(dedupOut).containsExactly("a#1", "b#3", "c#5");
    }

    @Test
    void forwardOnceStopWhenAndManualComplete() {
        // 1) FORWARD_ONCE drains existing entries and marks partition completed
        onceSource.append(List.of(new Entry("o1", 1), new Entry("o2", 2), new Entry("o3", 3)));
        pollFeedOnce("once");
        pollFeedOnce("once");
        ext.tester().drainOnly(ONCE_OUT);
        assertThat(onceOut).containsExactly("o1#1", "o2#2", "o3#3");

        PartitionStatus onceStatus = feeds.status("once").getFirst();
        assertThat(onceStatus.completed()).isTrue();
        assertThat(onceStatus.completedAt()).isNotNull();

        // Further entries are NOT polled once completed
        onceSource.append(new Entry("o4", 4));
        pollFeedOnce("once");
        ext.tester().drainOnly(ONCE_OUT);
        assertThat(onceOut).containsExactly("o1#1", "o2#2", "o3#3");

        // 2) stopWhen stops before matching entry and marks completed
        stopSource.append(List.of(new Entry("s1", 1), new Entry("s2", 2), new Entry("STOP", 3), new Entry("s4", 4)));
        pollFeedOnce("stop");
        ext.tester().drainOnly(STOP_OUT);
        assertThat(stopOut).containsExactly("s1#1", "s2#2");
        assertThat(feeds.status("stop").getFirst().completed()).isTrue();

        // 3) Manual complete stops a running feed, and resetAndRestart re-enables it
        feeds.complete("dedup");
        assertThat(feeds.status("dedup").getFirst().completed()).isTrue();
        dedupSource.append(new Entry("after-complete", 99));
        pollFeedOnce("dedup");
        ext.tester().drainOnly(DEDUP_OUT);
        assertThat(dedupOut).isEmpty();

        feeds.resetAndRestart("dedup");
        assertThat(feeds.status("dedup").getFirst().completed()).isFalse();
        pollFeedOnce("dedup");
        ext.tester().drainOnly(DEDUP_OUT);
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
        feeds.resetAndRestart("back");
        feeds.resetAndRestart("btf");

        // BACKWARD: reads 5,4 then 3,2 then 1, then marks completed
        pollFeedOnce("back");
        pollFeedOnce("back");
        pollFeedOnce("back");
        ext.tester().drainOnly(BACK_OUT);
        assertThat(backOut).containsExactly("b5#5", "b4#4", "b3#3", "b2#2", "b1#1");
        assertThat(feeds.status("back").getFirst().completed()).isTrue();

        // BACKWARD_THEN_FORWARD: scans 5..1 backward, switches to forward cursor 5 (initialScanDone=true)
        pollFeedOnce("btf");
        pollFeedOnce("btf");
        pollFeedOnce("btf");
        ext.tester().drainOnly(BTF_OUT);
        assertThat(btfOut).containsExactly("f5#5", "f4#4", "f3#3", "f2#2", "f1#1");

        PartitionStatus btfStatus = feeds.status("btf").getFirst();
        assertThat(btfStatus.completed()).isFalse();
        assertThat(btfStatus.initialScanDone()).isTrue();
        assertThat(btfStatus.cursor()).isEqualTo("5");

        // Append new entries 6, 7 and poll forward: emits only 6, 7
        btfSource.append(List.of(new Entry("f6", 6), new Entry("f7", 7)));
        pollFeedOnce("btf");
        ext.tester().drainOnly(BTF_OUT);
        assertThat(btfOut).containsExactly("f5#5", "f4#4", "f3#3", "f2#2", "f1#1", "f6#6", "f7#7");
    }

    @Test
    void syntheticPublishAppliesFilterAndMutualDeduplicationWithoutMovingCursor() {
        pubSource.append(List.of(new Entry("k1", 1), new Entry("k2", 2)));
        String cursorBefore = feeds.status("pub").getFirst().cursor();

        // Synthetic publish: k1 emitted, skip-1 filtered, k1 dup skipped
        int emitted = feeds.publish("pub", List.of(
            new Entry("k1", 100),
            new Entry("skip-1", 101),
            new Entry("k1", 102)
        ));
        assertThat(emitted).isEqualTo(1);
        assertThat(feeds.status("pub").getFirst().cursor()).isEqualTo(cursorBefore);

        ext.tester().drainOnly(PUB_OUT);
        assertThat(pubOut).containsExactly("k1#100");

        // Live poll now reads k1 and k2 from source; k1 is suppressed because publish already claimed it!
        pollFeedOnce("pub");
        ext.tester().drainOnly(PUB_OUT);
        assertThat(pubOut).containsExactly("k1#100", "k2#2");
    }

    @Test
    void startPausedPauseMetadataFeedStatusAndReadOnlyPeek() {
        // Per-feed startPaused(true) started paused
        FeedStatus status = feeds.feedStatus("paused-feed");
        assertThat(status.paused()).isTrue();
        assertThat(status.direction()).isEqualTo(FeedDirection.FORWARD);
        assertThat(status.deduplicated()).isFalse();

        // Pause with metadata updates FeedStatus and PartitionStatus
        feeds.pause("dedup", "upstream outage", "oncall");
        FeedStatus dedupStatus = feeds.feedStatus("dedup");
        assertThat(dedupStatus.paused()).isTrue();
        assertThat(dedupStatus.pausedAt()).isNotNull();
        assertThat(dedupStatus.pausedReason()).isEqualTo("upstream outage");
        assertThat(dedupStatus.pausedBy()).isEqualTo("oncall");
        assertThat(dedupStatus.deduplicated()).isTrue();

        feeds.pause("dedup", FeedSource.SINGLE, "partition hold", "alice");
        PartitionStatus part = feeds.status("dedup").getFirst();
        assertThat(part.paused()).isTrue();
        assertThat(part.pausedReason()).isEqualTo("partition hold");
        assertThat(part.pausedBy()).isEqualTo("alice");

        feeds.resume("dedup");
        feeds.resume("dedup", FeedSource.SINGLE);
        assertThat(feeds.feedStatus("dedup").paused()).isFalse();
        assertThat(feeds.feedStatus("dedup").pausedReason()).isNull();

        // Read-only peek operations never move cursor or emit tasks
        pausedSource.append(List.of(new Entry("p1", 1), new Entry("p2", 2), new Entry("p3", 3), new Entry("p4", 4)));
        String cursorBefore = feeds.status("paused-feed").getFirst().cursor();

        PeekPage<?> beginning = feeds.peekBeginning("paused-feed", FeedSource.SINGLE, 2);
        assertThat(beginning.entries()).hasSize(2);
        assertThat(beginning.nextCursor()).isEqualTo("2");
        assertThat(beginning.more()).isTrue();

        PeekPage<?> at2 = feeds.peekAt("paused-feed", FeedSource.SINGLE, "2", 2);
        assertThat(at2.entries()).hasSize(2);
        assertThat(at2.nextCursor()).isEqualTo("4");

        PeekPage<?> back = feeds.peekBackward("paused-feed", FeedSource.SINGLE, "4", 2);
        assertThat(back.entries()).hasSize(2);
        assertThat(back.nextCursor()).isEqualTo("2");

        PeekPage<?> current = feeds.peekCurrent("paused-feed", FeedSource.SINGLE, 3);
        assertThat(current.entries()).hasSize(3);

        assertThat(feeds.status("paused-feed").getFirst().cursor()).isEqualTo(cursorBefore);
        assertThat(pausedOut).isEmpty();

        // Global startNewFeedsPaused(true) starts new feeds paused, unless overridden with startPaused(false)
        MemoryFeed<Entry> globalSrc = MemoryFeed.of();
        MemoryFeed<Entry> optOutSrc = MemoryFeed.of();
        TopicRef<String> gOut = TopicRef.of("g-paused-out", String.class);
        VardeFeeds f1 = VardeFeeds.builder()
            .startNewFeedsPaused(true)
            .feed(Feed.of("global-paused-feed", globalSrc).to(gOut, Entry::key, Entry::key))
            .feed(Feed.of("global-optout-feed", optOutSrc).to(gOut, Entry::key, Entry::key).startPaused(false))
            .build();
        try (Varde v1 = Varde.builder(ext.dataSource())
                .migrateSchema(false)
                .configure(f1)
                .topic(gOut, seq(), t -> Decision.success())
                .build()) {
            v1.start();
            assertThat(f1.feedStatus("global-paused-feed").paused()).isTrue();
            assertThat(f1.feedStatus("global-optout-feed").paused()).isFalse();
            f1.resume("global-paused-feed");
        }

        VardeFeeds f2 = VardeFeeds.builder()
            .startNewFeedsPaused(true)
            .feed(Feed.of("global-paused-feed", globalSrc).to(gOut, Entry::key, Entry::key))
            .build();
        try (Varde v2 = Varde.builder(ext.dataSource())
                .migrateSchema(false)
                .configure(f2)
                .topic(gOut, seq(), t -> Decision.success())
                .build()) {
            v2.start();
            assertThat(f2.feedStatus("global-paused-feed").paused()).isFalse();
        }
    }
}
