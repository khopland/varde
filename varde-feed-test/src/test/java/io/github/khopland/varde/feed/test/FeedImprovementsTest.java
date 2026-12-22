package io.github.khopland.varde.feed.test;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.DedupScope;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedDirection;
import io.github.khopland.varde.feed.FeedEvent;
import io.github.khopland.varde.feed.FeedFormat;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedObserver;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.FeedPage;
import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.FeedResponse;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.PeekPage;
import io.github.khopland.varde.feed.PoisonPolicy;
import io.github.khopland.varde.feed.Position;
import io.github.khopland.varde.feed.PublishedFeed;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Delivery;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.PartitionedSource;
import io.github.khopland.varde.feed.source.ReverseCursorSource;
import io.github.khopland.varde.feed.source.SeeksToLatest;
import io.github.khopland.varde.feed.source.TimeSeekable;
import io.github.khopland.varde.feed.sql.JdbcFeedSource;
import io.github.khopland.varde.feed.sql.JdbcRow;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

final class FeedImprovementsTest {

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing();

    @Test
    void jdbcFeedSourceSupportsBackwardThenForwardWithoutSkippingOrDuplicating() throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE rev_events (id bigint PRIMARY KEY, payload text NOT NULL)");
            st.execute("INSERT INTO rev_events (id, payload) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')");
        }

        JdbcFeedSource<String> sqlSource = JdbcFeedSource.table(
            ext.dataSource(), "rev_events", "id", rs -> rs.getString("payload"));
        List<String> seen = new CopyOnWriteArrayList<>();

        VardeFeeds feeds = VardeFeeds.of(new JdbcRevFeed(sqlSource, seen));

        try (Varde varde = Varde.builder(ext.dataSource())
                .schema(ext.varde().schema())
                .configure(feeds)
                .build()) {
            varde.start();
            waitUntil(() -> feeds.feed("jdbc-rev").status().partitions().stream().anyMatch(PartitionStatus::initialScanDone));
            // Backward pass includes the newest row (5:e) down to 1:a in reverse order
            assertThat(seen).containsExactly("5:e", "4:d", "3:c", "2:b", "1:a");

            // Insert new rows; forward pass picks up 6:f and 7:g with no duplicate 5:e
            try (Connection conn = ext.dataSource().getConnection();
                 Statement st = conn.createStatement()) {
                st.execute("INSERT INTO rev_events (id, payload) VALUES (6, 'f'), (7, 'g')");
            }
            feeds.feed("jdbc-rev").pollNow();
            waitUntil(() -> seen.size() == 7);
            assertThat(seen).containsExactly("5:e", "4:d", "3:c", "2:b", "1:a", "6:f", "7:g");
        }
    }

    @Test
    void cursorSourceMapAndAckSourceMapPreserveCapabilitiesAndIsolateErrors() throws Exception {
        MemoryFeed<String> rawCursor = MemoryFeed.<String>of().append(List.of("a", "b", "c"));
        CursorSource<String, Long> mapped = rawCursor.map(String::toUpperCase, s -> 0L);

        assertThat(List.of(ReverseCursorSource.class, SeeksToLatest.class, Lag.class)).allMatch(mapped::supports);
        assertThat(List.of(TimeSeekable.class, Bounded.class)).noneMatch(mapped::supports);

        Page<String, Long> fwd = mapped.read(FeedSource.SINGLE, 0L, 10);
        assertThat(fwd.entries()).containsExactly("A", "B", "C");

        @SuppressWarnings("unchecked")
        ReverseCursorSource<String, Long> rev = (ReverseCursorSource<String, Long>) mapped;
        Page<String, Long> bwd = rev.readBackward(FeedSource.SINGLE, rev.latest(FeedSource.SINGLE), 2);
        assertThat(bwd.entries()).containsExactly("C", "B");

        MemoryQueue<String> rawAck = MemoryQueue.<String>of(Duration.ofSeconds(30))
            .send("1").send("bad").send("3");
        AckSource<Integer, Long> mappedAck = rawAck.map(Integer::parseInt);
        List<Delivery<Integer, Long>> deliveries = mappedAck.receive(FeedSource.SINGLE, 10);
        assertThat(deliveries).hasSize(3);
        assertThat(deliveries.get(0).entry()).isEqualTo(1);
        assertThat(deliveries.get(1).failure()).isInstanceOf(NumberFormatException.class);
        assertThat(deliveries.get(2).entry()).isEqualTo(3);
    }

    @Test
    void filterPageRunsOncePerBatchAndRunScopedDedupResetsWithoutLeavingKeys() throws Exception {
        MemoryFeed<String> source = MemoryFeed.<String>of()
            .append(List.of("p1:1", "p2:2", "p1:3", "skip:4", "p2:5", "p1:6"));
        List<String> processed = new CopyOnWriteArrayList<>();
        AtomicInteger filterPageCalls = new AtomicInteger();

        VardeFeeds feeds = VardeFeeds.of(new RunDedupFeed(source, processed, filterPageCalls));

        try (Varde varde = Varde.builder(ext.dataSource())
                .schema(ext.varde().schema())
                .configure(feeds)
                .build()) {
            varde.start();
            waitUntil(() -> feeds.feed("run-dedup").status().partitions().stream().anyMatch(PartitionStatus::initialScanDone));
            // Backward pass across 3 pages of 2: p1:6 and p2:5 kept, older p1:3, p2:2, p1:1 deduplicated
            assertThat(processed).containsExactly("p1:6", "p2:5");
            assertThat(filterPageCalls.get()).isGreaterThanOrEqualTo(3);

            // The pass ended, and its keys with it
            try (Connection conn = ext.dataSource().getConnection();
                 PreparedStatement ps = conn.prepareStatement(
                     "SELECT count(*) FROM " + ext.varde().schema() + ".feed_seen_key");
                 ResultSet rs = ps.executeQuery()) {
                rs.next();
                assertThat(rs.getInt(1)).isZero();
            }

            // Append a new p1 event; because the backward run ended, p1:7 IS processed
            source.append("p1:7");
            feeds.feed("run-dedup").pollNow();
            waitUntil(() -> processed.size() == 3);
            assertThat(processed).containsExactly("p1:6", "p2:5", "p1:7");
        }
    }

    @Test
    void aPartitionedSourceCanDoWhatItsPartitionsCan() throws Exception {
        MemoryFeed<String> entries = MemoryFeed.<String>of().append(List.of("a", "b", "c"));
        try (PartitionedSource<String, Long> source = PartitionedSource.of(() -> Set.of("eu"), CursorCodec.number(), _ -> entries)) {
            assertThat(source.supports(TimeSeekable.class)).as("before there are partitions").isTrue();
            assertThat(source.partitions()).containsExactly("eu");
            assertThat(List.of(ReverseCursorSource.class, SeeksToLatest.class, Lag.class)).allMatch(source::supports);
            assertThat(List.of(TimeSeekable.class, Bounded.class)).noneMatch(source::supports);
            assertThat(source.read("eu", 0L, 2)).isEqualTo(Page.more(List.of("a", "b"), 2L));
            assertThat(source.readBackward("eu", 3L, 1L, 5)).isEqualTo(Page.last(List.of("c", "b"), 1L));
            assertThat(source.latest("eu")).isEqualTo(3L);
            assertThat(source.behind("eu", 1L)).isEqualTo(2L);
        }
    }

    @Test
    void cursorFeedSupportsDeadLetterOnDeadLetterAndSkipFailingWithSavepoints() throws Exception {
        MemoryFeed<String> dlqSource = MemoryFeed.<String>of().append(List.of("ok1", "poison", "ok2"));
        MemoryFeed<String> skipSource = MemoryFeed.<String>of().append(List.of("s1", "bad", "s2"));
        List<String> handled = new CopyOnWriteArrayList<>();
        List<String> dlqOut = new CopyOnWriteArrayList<>();
        List<String> skippedHandled = new CopyOnWriteArrayList<>();
        List<String> skippedDlq = new CopyOnWriteArrayList<>();

        VardeFeeds feeds = VardeFeeds.builder()
            .handler(new CursorDlqFeed(dlqSource))
            .handler(new CursorSkipFeed(skipSource))
            .build();

        try (Varde varde = Varde.builder(ext.dataSource())
                .schema(ext.varde().schema())
                .configure(feeds)
                .handler(new OutTask(handled))
                .handler(new DlqTask(dlqOut))
                .handler(new SkipOutTask(skippedHandled))
                .handler(new SkipDlqTask(skippedDlq))
                .build()) {
            varde.start();
            waitUntil(() -> handled.size() == 2 && dlqOut.size() == 1);
            assertThat(handled).containsExactlyInAnyOrder("ok1", "ok2");
            assertThat(dlqOut).containsExactly("poison:bad payload");
            PartitionStatus dlqStatus = feeds.feed("cursor-dlq").status().partitions().getFirst();
            assertThat(dlqStatus.itemsIngested()).isEqualTo(2);
            assertThat(dlqStatus.itemsRejected()).isEqualTo(1);

            waitUntil(() -> feeds.feed("cursor-skip").status().partitions().stream().anyMatch(PartitionStatus::failing));
            feeds.feed("cursor-skip").skipFailing(1);
            waitUntil(() -> skippedHandled.size() == 2 && skippedDlq.size() == 1);
            assertThat(skippedHandled).containsExactlyInAnyOrder("s1", "s2");
            assertThat(skippedDlq).containsExactly("bad");
            PartitionStatus skipStatus = feeds.feed("cursor-skip").status().partitions().getFirst();
            assertThat(skipStatus.failing()).isFalse();
            assertThat(skipStatus.itemsRejected()).isEqualTo(1);
        }
    }

    @Test
    void stopOnErrorAndMaxConsecutiveFailuresAutoPausePartitionWithObserver() throws Exception {
        MemoryFeed<String> source = MemoryFeed.<String>of().append("boom");
        AtomicInteger attempts = new AtomicInteger();
        List<FeedObserver.PollOutcome> outcomes = new CopyOnWriteArrayList<>();
        AtomicReference<Throwable> scopeError = new AtomicReference<>();

        FeedObserver observer = new FeedObserver() {
            @Override
            public Scope openPollScope(String feed, String partition, boolean replay) {
                return new Scope() {
                    @Override
                    public void onError(Throwable error) {
                        scopeError.set(error);
                    }

                    @Override
                    public void close() {}
                };
            }

            @Override
            public void onPollCompleted(Poll poll) {
                if (poll.feed().equals("auto-stop")) {
                    outcomes.add(poll.outcome());
                }
            }
        };

        VardeFeeds feeds = VardeFeeds.builder()
            .observer(observer)
            .handler(new AutoStopFeed(source, attempts))
            .build();

        try (Varde varde = Varde.builder(ext.dataSource())
                .schema(ext.varde().schema())
                .configure(feeds)
                .build()) {
            varde.start();
            waitUntil(() -> feeds.feed("auto-stop").status().partitions().stream().anyMatch(PartitionStatus::partitionPaused)
                && outcomes.contains(FeedObserver.PollOutcome.STOPPED));
            PartitionStatus st = feeds.feed("auto-stop").status().partitions().getFirst();
            assertThat(st.partitionPaused()).isTrue();
            assertThat(st.pausedBy()).isEqualTo("varde-auto-stop");
            assertThat(st.failures()).isEqualTo(2);
            assertThat(attempts.get()).isEqualTo(2);
            assertThat(outcomes).contains(FeedObserver.PollOutcome.FAILED, FeedObserver.PollOutcome.STOPPED);
            assertThat(scopeError.get()).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void publishedFeedServesSequencePagesAndSupportsReversePeek() throws Exception {
        AtomicReference<FeedPage<String>> renderedPage = new AtomicReference<>();
        List<String> relayed = new CopyOnWriteArrayList<>();

        FeedFormat<String> captureFormat = new FeedFormat<>() {
            @Override
            public String contentType() {
                return "application/json";
            }

            @Override
            public byte[] render(FeedPage<String> page) {
                renderedPage.set(page);
                return ("{\"count\":" + page.events().size() + "}").getBytes(StandardCharsets.UTF_8);
            }
        };

        VardeFeeds feeds = VardeFeeds.builder()
            .publish(FeedPublication.of(SeqEvents.class)
                .serve("/api/seq", captureFormat)
                .to("rev-sink", events -> {
                    for (FeedEvent<String> e : events) {
                        relayed.add(e.position() + ":" + e.value());
                    }
                })
            )
            .build();

        SeqEvents publisher = feeds.publisher(SeqEvents.class);

        try (Varde varde = Varde.builder(ext.dataSource())
                .schema(ext.varde().schema())
                .configure(feeds)
                .build()) {
            varde.start();
            publisher.append("k1", "e1");
            publisher.append("k2", "e2");
            publisher.append("k3", "e3");
            publisher.append("k4", "e4");

            // Test ?after=1&limit=2
            FeedResponse afterResp = feeds.serve("/api/seq", URI.create("http://example/api/seq?after=1&limit=2"), null)
                .orElseThrow();
            assertThat(afterResp.status()).isEqualTo(200);
            FeedPage<String> afterPage = renderedPage.get();
            assertThat(afterPage.events()).extracting(FeedEvent::position).containsExactly(2L, 3L);
            assertThat(afterPage.trimmed()).isEqualTo(0L);
            assertThat(afterPage.last()).isEqualTo(4L);
            assertThat(afterPage.more()).isTrue();

            // Test ?before=4&limit=2 (strictly before 4, newest first)
            feeds.serve("/api/seq", URI.create("http://example/api/seq?before=4&limit=2"), null).orElseThrow();
            FeedPage<String> beforePage = renderedPage.get();
            assertThat(beforePage.events()).extracting(FeedEvent::position).containsExactly(3L, 2L);
            assertThat(beforePage.more()).isTrue();

            // Test ?limit=0&at=<future> metadata-only lookup
            String atIso = Instant.now().plusSeconds(60).toString();
            feeds.serve("/api/seq", URI.create("http://example/api/seq?limit=0&at=" + atIso), null).orElseThrow();
            FeedPage<String> metaPage = renderedPage.get();
            assertThat(metaPage.events()).isEmpty();
            assertThat(metaPage.last()).isEqualTo(4L);
            assertThat(metaPage.atPosition()).isEqualTo(4L);

            // Verify FeedLogSource ReverseCursorSource works via peekLatest / peekBackward
            PeekPage<FeedEvent<String>> latestTwo = feeds.sink(SeqEvents.class, "rev-sink").partition(FeedSource.SINGLE).peek(Position.LATEST, 2);
            assertThat(latestTwo.entries()).extracting(FeedEvent::position).containsExactly(4L, 3L);
            assertThat(latestTwo.more()).isTrue();
            PeekPage<FeedEvent<String>> olderTwo = feeds.sink(SeqEvents.class, "rev-sink").partition(FeedSource.SINGLE).peekBackward(Position.cursor(latestTwo.nextCursor()), 2);
            assertThat(olderTwo.entries()).extracting(FeedEvent::position).containsExactly(2L, 1L);
            assertThat(olderTwo.more()).isFalse();

            waitUntil(() -> relayed.size() == 4);
            assertThat(relayed).containsExactly("1:e1", "2:e2", "3:e3", "4:e4");
        }
    }

    private static void waitUntil(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for condition");
            }
            Thread.onSpinWait();
            Thread.sleep(10);
        }
    }

    @VardeName("seq-events")
    interface SeqEvents extends PublishedFeed<String> {}

    @VardeName("jdbc-rev")
    private static final class JdbcRevFeed implements FeedHandler<JdbcRow<String>> {
        private final JdbcFeedSource<String> source;
        private final List<String> seen;

        JdbcRevFeed(JdbcFeedSource<String> source, List<String> seen) {
            this.source = source;
            this.seen = seen;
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
            options.pageSize(2).pollInterval(Duration.ofSeconds(1));
        }

        @Override
        public void onEntry(JdbcRow<String> row, FeedContext ctx) {
            seen.add(row.cursor() + ":" + row.value());
        }
    }

    @VardeName("run-dedup")
    private static final class RunDedupFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;
        private final List<String> processed;
        private final AtomicInteger filterPageCalls;

        RunDedupFeed(MemoryFeed<String> source, List<String> processed, AtomicInteger filterPageCalls) {
            this.source = source;
            this.processed = processed;
            this.filterPageCalls = filterPageCalls;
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
        public String dedupKey(String entry) {
            return entry.substring(0, entry.indexOf(':'));
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(1)).dedupScope(DedupScope.RUN);
        }

        @Override
        public List<String> filterPage(List<String> entries) {
            filterPageCalls.incrementAndGet();
            Set<String> blocked = Set.of("skip:4");
            return entries.stream().filter(e -> !blocked.contains(e)).toList();
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            processed.add(entry);
        }
    }

    @VardeName("cursor-dlq")
    private static final class CursorDlqFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;

        CursorDlqFeed(MemoryFeed<String> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.poisonPolicy(PoisonPolicy.DEAD_LETTER).pollInterval(Duration.ofSeconds(1));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            if (entry.equals("poison")) {
                ctx.push(OutTask.class, "rollback", "should-rollback");
                throw new IllegalArgumentException("bad payload");
            }
            ctx.push(OutTask.class, entry, entry);
        }

        @Override
        public void onDeadLetter(String entry, Exception failure, FeedContext ctx) {
            ctx.push(DlqTask.class, entry, entry + ":" + failure.getMessage());
        }
    }

    @VardeName("cursor-skip")
    private static final class CursorSkipFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;

        CursorSkipFeed(MemoryFeed<String> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.poisonPolicy(PoisonPolicy.HALT).pollInterval(Duration.ofSeconds(1));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            if (entry.equals("bad")) {
                throw new IllegalStateException("stuck here");
            }
            ctx.push(SkipOutTask.class, entry, entry);
        }

        @Override
        public void onDeadLetter(String entry, Exception failure, FeedContext ctx) {
            ctx.push(SkipDlqTask.class, entry, entry);
        }
    }

    @VardeName("auto-stop")
    private static final class AutoStopFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;
        private final AtomicInteger attempts;

        AutoStopFeed(MemoryFeed<String> source, AtomicInteger attempts) {
            this.source = source;
            this.attempts = attempts;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.maxConsecutiveFailures(2)
                .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(10), Duration.ofMillis(10)).forever());
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            attempts.incrementAndGet();
            throw new IllegalStateException("fatal");
        }
    }

    @VardeName("skip-out-task")
    private static final class SkipOutTask implements TopicHandler<String> {
        private final List<String> received;

        SkipOutTask(List<String> received) {
            this.received = received;
        }

        @Override
        public Decision handle(Task<String> task) {
            received.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("skip-dlq-task")
    private static final class SkipDlqTask implements TopicHandler<String> {
        private final List<String> received;

        SkipDlqTask(List<String> received) {
            this.received = received;
        }

        @Override
        public Decision handle(Task<String> task) {
            received.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("out-task")
    private static final class OutTask implements TopicHandler<String> {
        private final List<String> received;

        OutTask(List<String> received) {
            this.received = received;
        }

        @Override
        public Decision handle(Task<String> task) {
            received.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("dlq-task")
    private static final class DlqTask implements TopicHandler<String> {
        private final List<String> received;

        DlqTask(List<String> received) {
            this.received = received;
        }

        @Override
        public Decision handle(Task<String> task) {
            received.add(task.payload());
            return Decision.success();
        }
    }
}
