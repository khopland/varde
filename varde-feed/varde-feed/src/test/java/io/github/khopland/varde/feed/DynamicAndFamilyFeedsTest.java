package io.github.khopland.varde.feed;

import java.time.Duration;
import java.time.Year;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopic;
import io.github.khopland.varde.KeyTopicFamily;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeBinding;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.PartitionedSource;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class DynamicAndFamilyFeedsTest {

    private final VardeFeeds feeds = VardeFeeds.builder().build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(feeds));

    private void pollFeed(String feedName) {
        try (var _ = ext.tester().claimOnly(TopicRef.of("feed." + feedName, String.class))) {
            ext.tester().awaitIdle();
        }
    }

    @Test
    void runtimeMountAndUnmountWhileRunningLeavesOtherFeedsIntact() {
        assertThat(feeds.isRunning()).isTrue();

        List<String> receivedA = new CopyOnWriteArrayList<>();
        List<String> receivedB = new CopyOnWriteArrayList<>();

        Topic<String> topicA = ext.varde().topic("rt-a", String.class);
        Topic<String> topicB = ext.varde().topic("rt-b", String.class);
        TopicOptions seq = TopicOptions.builder().concurrency(1).batchSize(1).build();

        try (VardeBinding _bA = topicA.handle(seq, t -> { receivedA.add(t.payload()); return Decision.success(); });
             VardeBinding _bB = topicB.handle(seq, t -> { receivedB.add(t.payload()); return Decision.success(); })) {

            InMemorySource srcA = new InMemorySource();
            InMemorySource srcB = new InMemorySource();
            srcA.append("a1", "a2");
            srcB.append("b1");

            FeedHandle<String> handleA = feeds.mount(
                Feed.of("rt-feed-a", srcA).to(topicA, s -> s).pollInterval(Duration.ofSeconds(5)));
            FeedHandle<String> handleB = feeds.mount(
                Feed.of("rt-feed-b", srcB).to(topicB, s -> s).pollInterval(Duration.ofSeconds(5)));

            assertThat(handleA.isMounted()).isTrue();
            assertThat(handleB.isMounted()).isTrue();
            assertThat(srcA.openCount.get()).isEqualTo(1);
            assertThat(srcB.openCount.get()).isEqualTo(1);

            pollFeed("rt-feed-a");
            pollFeed("rt-feed-b");
            ext.tester().drainOnly(topicA.ref());
            ext.tester().drainOnly(topicB.ref());

            assertThat(receivedA).containsExactly("a1", "a2");
            assertThat(receivedB).containsExactly("b1");

            // Unmount only feed A; feed B keeps running and feed A's source is closed
            handleA.unmount();
            assertThat(handleA.isMounted()).isFalse();
            assertThat(handleB.isMounted()).isTrue();
            assertThat(srcA.closeCount.get()).isEqualTo(1);
            assertThat(srcB.closeCount.get()).isZero();

            // Idempotent unmount/close
            handleA.close();
            assertThat(srcA.closeCount.get()).isEqualTo(1);

            srcB.append("b2");
            ext.tester().advanceClock(Duration.ofSeconds(10));
            pollFeed("rt-feed-b");
            ext.tester().drainOnly(topicB.ref());
            assertThat(receivedB).containsExactly("b1", "b2");

            // Re-mounting a feed with the same name works cleanly after unmount
            InMemorySource srcA2 = new InMemorySource();
            srcA2.append("a1", "a2", "a3");
            try (FeedHandle<String> remountedA = feeds.mount(
                    Feed.of("rt-feed-a", srcA2).to(topicA, s -> s).pollInterval(Duration.ofSeconds(5)))) {
                assertThat(remountedA.isMounted()).isTrue();
                pollFeed("rt-feed-a");
                ext.tester().drainOnly(topicA.ref());
                // Cursor was persisted at 2, so only a3 is new
                assertThat(receivedA).containsExactly("a1", "a2", "a3");
            }
            handleB.unmount();
        }
    }

    @Test
    void fluentTopicAndKeyTopicDispatchSupportsFilterPushReplaceCoalesceAndDelay() {
        List<String> typedPayloads = new CopyOnWriteArrayList<>();
        List<String> keyIds = new CopyOnWriteArrayList<>();
        List<String> delayedIds = new CopyOnWriteArrayList<>();

        Topic<String> typedTopic = ext.varde().topic("disp-typed", String.class);
        KeyTopic keyTopic = ext.varde().keyTopic("disp-keys");
        KeyTopic delayedTopic = ext.varde().keyTopic("disp-delayed");
        TopicOptions seq = TopicOptions.builder().concurrency(1).batchSize(1).build();

        try (VardeBinding _b1 = typedTopic.handle(seq, t -> { typedPayloads.add(t.identifier() + "=" + t.payload()); return Decision.success(); });
             VardeBinding _b2 = keyTopic.handleKey(seq, id -> { keyIds.add(id); return Decision.success(); });
             VardeBinding _b3 = delayedTopic.handleKey(seq, id -> { delayedIds.add(id); return Decision.success(); })) {

            InMemorySource source = new InMemorySource();
            source.append(
                "skip:ignored",
                "replace:k1:v1",
                "replace:k1:v2",
                "coalesce:k2",
                "coalesce:k2",
                "delay:k3"
            );

            Feed<String> feed = Feed.of("dispatch-demo", source)
                .filter(e -> !e.startsWith("skip:"))
                .dispatch((entry, sink) -> {
                    String[] parts = entry.split(":");
                    switch (parts[0]) {
                        case "replace" -> sink.replace(typedTopic, parts[1], parts[2]);
                        case "coalesce" -> sink.coalesce(keyTopic, parts[1]);
                        case "delay" -> sink.draft(delayedTopic, parts[1]).delay(Duration.ofMinutes(5)).push();
                        default -> sink.push(typedTopic, entry, entry);
                    }
                })
                .pageSize(10)
                .pollInterval(Duration.ofSeconds(5));

            try (FeedHandle<String> _handle = feeds.mount(feed)) {
                pollFeed("dispatch-demo");

                // Drain typed & key topics: replace kept v2, coalesce collapsed duplicate k2
                ext.tester().drainOnly(typedTopic.ref());
                ext.tester().drainOnly(keyTopic.ref());
                assertThat(typedPayloads).containsExactly("k1=v2");
                assertThat(keyIds).containsExactly("k2");

                // Delayed task is scheduled (not ready) before the delay elapses
                var delayedStats = ext.varde().admin().stats(delayedTopic.ref());
                assertThat(delayedStats.ready()).isZero();
                assertThat(delayedStats.scheduled()).isEqualTo(1);
                try (var _ = ext.tester().claimOnly(delayedTopic.ref())) {
                    ext.tester().awaitIdle();
                }
                assertThat(delayedIds).isEmpty();

                // Advance clock past delay -> delayed task runs
                ext.tester().advanceClock(Duration.ofMinutes(6));
                ext.tester().drainOnly(delayedTopic.ref());
                assertThat(delayedIds).containsExactly("k3");
            }
        }
    }

    @Test
    void dynamicPartitionedSourceCoupledToKeyTopicFamilyReactsToActivateAndDeactivate() {
        List<String> processed = new CopyOnWriteArrayList<>();
        KeyTopicFamily<Year> billing = ext.varde()
            .yearlyKeyTopic("billing")
            .options(TopicOptions.builder().concurrency(1).batchSize(1).build())
            .keys(Year.of(2025));

        Map<Year, InMemorySource> sourcesByYear = new ConcurrentHashMap<>();
        sourcesByYear.put(Year.of(2025), new InMemorySource());
        sourcesByYear.put(Year.of(2027), new InMemorySource());
        sourcesByYear.get(Year.of(2025)).append("acct-1", "acct-2");
        sourcesByYear.get(Year.of(2027)).append("acct-99");

        try (VardeBinding _familyBinding = billing.handleKey((year, id) -> {
                processed.add(year + ":" + id);
                return Decision.success();
            })) {

            PartitionedSource<Year, String, Long> partitioned = PartitionedSource.dynamic(
                billing,
                year -> sourcesByYear.computeIfAbsent(year, _y -> new InMemorySource())
            );

            Feed<String> feed = Feed.of("invoices-yearly", partitioned)
                .dispatch((acct, sink) -> {
                    Year year = partitioned.keyOf(sink.partition());
                    sink.replace(billing.at(year), acct);
                })
                .pollInterval(Duration.ofSeconds(5));

            try (FeedHandle<String> _handle = feeds.mount(feed)) {
                assertThat(sourcesByYear.get(Year.of(2025)).openCount.get()).isEqualTo(1);
                assertThat(sourcesByYear.get(Year.of(2027)).openCount.get()).isZero();

                pollFeed("invoices-yearly");
                ext.tester().drainOnly(billing.ref(Year.of(2025)));
                assertThat(processed).containsExactly("2025:acct-1", "2025:acct-2");

                // Activating 2027 opens its child source and seeds its feed partition immediately
                billing.activate(Year.of(2027));
                assertThat(sourcesByYear.get(Year.of(2027)).openCount.get()).isEqualTo(1);

                pollFeed("invoices-yearly");
                ext.tester().drainOnly(billing.ref(Year.of(2027)));
                assertThat(processed).containsExactly("2025:acct-1", "2025:acct-2", "2027:acct-99");

                // Deactivating 2025 closes its child source and stops ingesting new 2025 entries
                billing.deactivate(Year.of(2025));
                assertThat(sourcesByYear.get(Year.of(2025)).closeCount.get()).isEqualTo(1);
                assertThat(partitioned.isPartitionActive("2025")).isFalse();

                sourcesByYear.get(Year.of(2025)).append("acct-after-deactivate");
                sourcesByYear.get(Year.of(2027)).append("acct-100");
                ext.tester().advanceClock(Duration.ofSeconds(10));
                pollFeed("invoices-yearly");
                ext.tester().drainOnly(billing.ref(Year.of(2027)));

                assertThat(processed).containsExactly("2025:acct-1", "2025:acct-2", "2027:acct-99", "2027:acct-100");
            }
        }
    }

    @Test
    void resetAndRestartResetsCheckpointRunsOnResetHooksAndReingests() {
        List<String> processed = new CopyOnWriteArrayList<>();
        List<String> resetEvents = new CopyOnWriteArrayList<>();

        KeyTopicFamily<Year> reconcile = ext.varde()
            .yearlyKeyTopic("reconcile")
            .options(TopicOptions.builder().concurrency(1).batchSize(1).build())
            .keys(Year.of(2026));

        InMemorySource src2026 = new InMemorySource();
        src2026.append("id-1", "id-2");

        try (VardeBinding _familyBinding = reconcile.handleKey((year, id) -> {
                processed.add(year + ":" + id);
                return Decision.success();
            })) {

            PartitionedSource<Year, String, Long> partitioned = PartitionedSource.dynamic(
                reconcile,
                _year -> src2026
            ).onReset((year, partition) -> {
                resetEvents.add("source:" + year + "/" + partition);
                // Purge pending tasks on the coupled topic when the feed resets
                reconcile.at(year).cancelPending("id-1");
                reconcile.at(year).cancelPending("id-2");
            });

            Feed<String> feed = Feed.of("reconcile-feed", partitioned)
                .onReset(() -> resetEvents.add("feed:all"))
                .onReset(p -> resetEvents.add("feed:" + p))
                .dispatch((id, sink) -> sink.push(reconcile.at(partitioned.keyOf(sink.partition())), id))
                .pollInterval(Duration.ofSeconds(5));

            try (FeedHandle<String> handle = feeds.mount(feed)) {
                pollFeed("reconcile-feed");
                assertThat(handle.status()).hasSize(1);
                assertThat(handle.status().getFirst().cursor()).isEqualTo("2");

                // Tasks are queued (not yet drained); resetAndRestart cancels them via onReset,
                // resets the cursor to 0, and restarts polling!
                handle.resetAndRestart();

                assertThat(resetEvents).containsExactly("feed:all", "feed:2026", "source:2026/2026");
                assertThat(handle.status().getFirst().cursor()).isEqualTo("0");

                pollFeed("reconcile-feed");
                ext.tester().drainOnly(reconcile.ref(Year.of(2026)));

                // Only the post-reset re-ingested tasks ran (the pre-reset ones were cancelled by onReset)
                assertThat(processed).containsExactly("2026:id-1", "2026:id-2");
                assertThat(handle.status().getFirst().cursor()).isEqualTo("2");
            }
        }
    }

    @Test
    void supplierDrivenPartitionedSourceReconcilesAddedAndRemovedPartitions() {
        List<String> processed = new CopyOnWriteArrayList<>();
        KeyTopic target = ext.varde().keyTopic("sup-target");
        TopicOptions seq = TopicOptions.builder().concurrency(1).batchSize(1).build();

        Set<String> activeKeys = new LinkedHashSet<>(List.of("alpha"));
        Map<String, InMemorySource> sources = new ConcurrentHashMap<>();
        sources.put("alpha", new InMemorySource());
        sources.put("beta", new InMemorySource());
        sources.get("alpha").append("a1");
        sources.get("beta").append("b1");

        try (VardeBinding _b = target.handleKey(seq, id -> { processed.add(id); return Decision.success(); })) {
            PartitionedSource<String, String, Long> partitioned = PartitionedSource.dynamic(
                () -> Set.copyOf(activeKeys),
                k -> sources.computeIfAbsent(k, _k -> new InMemorySource())
            );

            Feed<String> feed = Feed.of("supplier-feed", partitioned)
                .dispatch((entry, sink) -> sink.push(target, sink.partition() + ":" + entry))
                .pollInterval(Duration.ofSeconds(5));

            try (FeedHandle<String> _handle = feeds.mount(feed)) {
                pollFeed("supplier-feed");
                ext.tester().drainOnly(target.ref());
                assertThat(processed).containsExactly("alpha:a1");

                // Add beta, remove alpha, reconcile
                activeKeys.remove("alpha");
                activeKeys.add("beta");
                PartitionedSource.PartitionChange change = partitioned.reconcile();
                assertThat(change.added()).containsExactly("beta");
                assertThat(change.removed()).containsExactly("alpha");

                pollFeed("supplier-feed");
                ext.tester().drainOnly(target.ref());
                assertThat(processed).containsExactly("alpha:a1", "beta:b1");
            }
        }
    }

    /** Minimal single-partition in-memory CursorSource for self-contained varde-feed tests. */
    private static final class InMemorySource implements CursorSource<String, Long> {
        private final List<String> items = new ArrayList<>();
        final AtomicInteger openCount = new AtomicInteger();
        final AtomicInteger closeCount = new AtomicInteger();

        synchronized void append(String... entries) {
            for (String e : entries) {
                items.add(e);
            }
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
        public synchronized Page<String, Long> read(String partition, Long cursor, int max) {
            int start = (int) Math.min(cursor, items.size());
            int end = Math.min(start + max, items.size());
            List<String> slice = List.copyOf(items.subList(start, end));
            return new Page<>(slice, (long) end, end < items.size());
        }

        @Override
        public void open() {
            openCount.incrementAndGet();
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
        }
    }
}
