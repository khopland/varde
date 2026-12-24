package io.github.khopland.varde.feed.test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.Varde;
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
import io.github.khopland.varde.feed.source.LiveBridge;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

final class VardeFeedsIntegrationTest {

    private final List<String> receivedEvents = new CopyOnWriteArrayList<>();
    private final List<String> receivedReplayIds = new CopyOnWriteArrayList<>();
    private final List<String> receivedQueueEvents = new CopyOnWriteArrayList<>();
    private final List<String> receivedLiveEvents = new CopyOnWriteArrayList<>();

    private final BoundedListSource boundedSource = new BoundedListSource();
    private final MemoryQueue<String> queueSource = MemoryQueue.of(Duration.ofSeconds(30));
    private final MemoryPubSub<String> pubSubSource = MemoryPubSub.of();
    private final MemoryQueue<String> dlqSource = MemoryQueue.of(Duration.ofSeconds(30));
    private final AtomicBoolean failQueueCommit = new AtomicBoolean();
    private final AtomicBoolean poisonFixed = new AtomicBoolean();

    private final VardeFeeds feeds = VardeFeeds.of(
        new OrdersFeed(boundedSource),
        new BrokerFeed(queueSource, failQueueCommit, poisonFixed),
        new DlqFeed(dlqSource),
        new LiveFeed(pubSubSource)
    );

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
            .configure(feeds)
            .handler(new EventsHandler(receivedEvents, receivedReplayIds))
            .handler(new QueueEventsHandler(receivedQueueEvents))
            .handler(new LiveEventsHandler(receivedLiveEvents))
        );

    private void pollReady(String topicName) {
        try (var _ = ext.tester().claimOnly(topicName)) {
            ext.tester().awaitIdle();
        }
    }

    @Test
    void cursorPagingFilterPauseResumeSeekAndReplayWithAutoStart() {
        // Notice: no feeds.start() needed — auto-started by Varde.start()!
        assertThat(feeds.isRunning()).isTrue();
        boundedSource.append("e1", "skip-noise", "e2", "e3", "e4", "e5");

        pollReady("feed.orders");
        ext.tester().drainOnly(EventsHandler.class);
        // "skip-noise" was filtered in memory before creating any Varde task
        assertThat(receivedEvents).containsExactly("e1", "e2", "e3", "e4", "e5");

        List<PartitionStatus> statuses = feeds.feed("orders").status().partitions();
        assertThat(statuses).hasSize(1);
        assertThat(statuses.getFirst().cursor()).isEqualTo("6");
        assertThat(statuses.getFirst().itemsIngested()).isEqualTo(5);

        // All-filtered page still advances cursor without creating any tasks
        boundedSource.append("skip-1", "skip-2");
        ext.tester().advanceClock(Duration.ofSeconds(15));
        pollReady("feed.orders");
        assertThat(ext.varde().admin().topic(EventsHandler.class).stats().ready()).isZero();
        assertThat(feeds.feed("orders").status().partitions().getFirst().cursor()).isEqualTo("8");

        // Pause prevents new entries from being read
        feeds.feed("orders").pause();
        boundedSource.append("e6");
        ext.tester().advanceClock(Duration.ofSeconds(15));
        pollReady("feed.orders");
        ext.tester().drainOnly(EventsHandler.class);
        assertThat(receivedEvents).containsExactly("e1", "e2", "e3", "e4", "e5");

        // Resume picks up e6
        feeds.feed("orders").resume();
        pollReady("feed.orders");
        ext.tester().drainOnly(EventsHandler.class);
        assertThat(receivedEvents).containsExactly("e1", "e2", "e3", "e4", "e5", "e6");

        // Bounded range replay [2..4] replays e2 and e3 with REPLAY_HEADER without moving live cursor
        String replayId = feeds.feed("orders").partition("0").replay(Position.cursor("2"), Position.cursor("4"));
        pollReady("feed.orders");
        ext.tester().drainOnly(EventsHandler.class);
        assertThat(receivedEvents).containsExactly("e1", "e2", "e3", "e4", "e5", "e6", "e2", "e3");
        assertThat(receivedReplayIds).containsExactly(replayId, replayId);
        assertThat(feeds.feed("orders").status().partitions().getFirst().cursor()).isEqualTo("9");

        List<ReplayStatus> allReplays = feeds.feed("orders").replays();
        assertThat(allReplays).hasSize(1);
        assertThat(allReplays.getFirst().state()).isEqualTo(ReplayStatus.State.COMPLETED);
        assertThat(allReplays.getFirst().itemsReplayed()).isEqualTo(2);

        // Seek back to 8 re-reads e6
        feeds.feed("orders").partition("0").seek(Position.cursor("8"));
        pollReady("feed.orders");
        ext.tester().drainOnly(EventsHandler.class);
        assertThat(receivedEvents).endsWith("e6");
        assertThat(feeds.feed("orders").history(10)).isNotEmpty();
    }

    @Test
    void ackSourceAcksAfterCommitAndNacksOnCommitFailure() {
        queueSource.send("q1").send("q2");
        failQueueCommit.set(true);

        pollReady("feed.broker");
        assertThat(queueSource.size()).isEqualTo(2);
        assertThat(receivedQueueEvents).isEmpty();

        failQueueCommit.set(false);
        ext.tester().advanceClock(Duration.ofSeconds(10));
        pollReady("feed.broker");
        ext.tester().drainOnly(QueueEventsHandler.class);
        assertThat(receivedQueueEvents).containsExactly("q1", "q2");
        assertThat(queueSource.size()).isZero();
    }

    @Test
    void poisonDeliveryHaltsTheLaneUntilAFixIsDeployed() {
        queueSource.send("q1").send("poison-1").send("q2");

        // q1 before the poison is committed; the poison and q2 go back to the queue
        pollReady("feed.broker");
        ext.tester().drainOnly(QueueEventsHandler.class);
        assertThat(receivedQueueEvents).containsExactly("q1");
        assertThat(queueSource.size()).isEqualTo(2);
        assertThat(queueSource.deadLetters()).isEmpty();
        PartitionStatus failing = feeds.feed("broker").status().partitions().getFirst();
        assertThat(failing.failing()).isTrue();
        assertThat(failing.failures()).isEqualTo(1);
        assertThat(failing.lastError()).contains("failed to filter or route").contains("routing boom");

        // Still failing on retry: nothing is lost or skipped
        ext.tester().advanceClock(Duration.ofSeconds(10));
        pollReady("feed.broker");
        assertThat(queueSource.size()).isEqualTo(2);
        assertThat(feeds.feed("broker").status().partitions().getFirst().failures()).isEqualTo(2);

        // "Deploy" a fix: the retry takes everything and the lane is healthy again
        poisonFixed.set(true);
        ext.tester().advanceClock(Duration.ofMinutes(1));
        pollReady("feed.broker");
        ext.tester().drainOnly(QueueEventsHandler.class);
        assertThat(receivedQueueEvents).containsExactly("q1", "poison-1", "q2");
        assertThat(queueSource.size()).isZero();
        PartitionStatus healthy = feeds.feed("broker").status().partitions().getFirst();
        assertThat(healthy.failing()).isFalse();
        assertThat(healthy.failures()).isZero();
        assertThat(healthy.lastError()).isNull();
    }

    @Test
    void skipFailingRejectsOnlyTheFailingDelivery() {
        queueSource.send("poison-1").send("q2");

        pollReady("feed.broker");
        assertThat(feeds.feed("broker").status().partitions().getFirst().failing()).isTrue();
        assertThat(queueSource.size()).isEqualTo(2);

        feeds.feed("broker").skipFailing();
        pollReady("feed.broker");
        ext.tester().drainOnly(QueueEventsHandler.class);
        assertThat(receivedQueueEvents).containsExactly("q2");
        assertThat(queueSource.deadLetters()).containsExactly("poison-1");
        PartitionStatus status = feeds.feed("broker").status().partitions().getFirst();
        assertThat(status.failing()).isFalse();
        assertThat(status.itemsRejected()).isEqualTo(1);
        assertThat(feeds.feed("broker").history(10)).extracting(h -> h.action()).contains("SKIP_FAILING", "SKIPPED_FAILING");

        // The allowance is used up: the next poison halts again
        queueSource.send("poison-2");
        ext.tester().advanceClock(Duration.ofSeconds(10));
        pollReady("feed.broker");
        assertThat(feeds.feed("broker").status().partitions().getFirst().failing()).isTrue();
        assertThat(queueSource.deadLetters()).containsExactly("poison-1");
    }

    @Test
    void deadLetterPolicyRejectsPoisonAndKeepsGoing() {
        dlqSource.send("d1").send("poison-d").send("d2");

        pollReady("feed.dlq");
        ext.tester().drainOnly(QueueEventsHandler.class);
        assertThat(receivedQueueEvents).containsExactly("d1", "d2");
        assertThat(dlqSource.deadLetters()).containsExactly("poison-d");
        assertThat(dlqSource.size()).isZero();
        PartitionStatus status = feeds.feed("dlq").status().partitions().getFirst();
        assertThat(status.failing()).isFalse();
        assertThat(status.itemsRejected()).isEqualTo(1);
    }

    @Test
    void liveBridgeDeliversPushedMessages() {
        pollReady("feed.live");
        pubSubSource.publish("price-1");
        pubSubSource.publish("price-2");

        ext.tester().advanceClock(Duration.ofSeconds(10));
        pollReady("feed.live");
        ext.tester().drainOnly(LiveEventsHandler.class);
        assertThat(receivedLiveEvents).containsExactly("price-1", "price-2");
    }

    @Test
    void directDbWritersAndManualAutoStartFalse() throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS direct_audit (val text NOT NULL)");
        }

        MemoryFeed<String> directSource = MemoryFeed.of();
        directSource.append(List.of("keep-1", "drop-me", "keep-2"));
        List<String> topicSeen = new CopyOnWriteArrayList<>();

        VardeFeeds deferred = VardeFeeds.builder()
            .autoStart(false)
            .handler(new DirectFeed(directSource))
            .build();

        try (Varde varde = Varde.builder(ext.dataSource())
            .schema("feed_direct_it")
            .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
            .configure(deferred)
            .handler(new AlsoTopicHandler(topicSeen))
            .build()) {
            varde.start();
            // autoStart(false) -> nothing has started or been ingested yet
            assertThat(deferred.isRunning()).isFalse();
            assertThat(readDirectAudit()).isEmpty();
            assertThat(topicSeen).isEmpty();

            // Explicit start() begins polling
            deferred.start();
            assertThat(deferred.isRunning()).isTrue();

            long deadline = System.currentTimeMillis() + 5_000;
            while (System.currentTimeMillis() < deadline && topicSeen.size() < 2) {
                Thread.sleep(25);
            }

            assertThat(readDirectAudit()).containsExactly("keep-1", "keep-2");
            assertThat(topicSeen).containsExactly("keep-1", "keep-2");
        }
    }

    private List<String> readDirectAudit() throws Exception {
        List<String> out = new ArrayList<>();
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT val FROM direct_audit")) {
            while (rs.next()) {
                out.add(rs.getString(1));
            }
        }
        return out;
    }

    // -------------------------------------------------------------------------
    // Topic handlers
    // -------------------------------------------------------------------------

    @VardeName("events")
    private static final class EventsHandler implements TopicHandler<String> {
        private final List<String> events;
        private final List<String> replayIds;

        EventsHandler(List<String> events, List<String> replayIds) {
            this.events = events;
            this.replayIds = replayIds;
        }

        @Override
        public Decision handle(Task<String> task) {
            events.add(task.payload());
            String replay = task.headers().get(VardeFeeds.REPLAY_HEADER);
            if (replay != null) {
                replayIds.add(replay);
            }
            return Decision.success();
        }
    }

    @VardeName("queue-events")
    private static final class QueueEventsHandler implements TopicHandler<String> {
        private final List<String> events;

        QueueEventsHandler(List<String> events) {
            this.events = events;
        }

        @Override
        public Decision handle(Task<String> task) {
            events.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("live-events")
    private static final class LiveEventsHandler implements TopicHandler<String> {
        private final List<String> events;

        LiveEventsHandler(List<String> events) {
            this.events = events;
        }

        @Override
        public Decision handle(Task<String> task) {
            events.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("also-topic")
    private static final class AlsoTopicHandler implements TopicHandler<String> {
        private final List<String> seen;

        AlsoTopicHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public Decision handle(Task<String> task) {
            seen.add(task.payload());
            return Decision.success();
        }
    }

    // -------------------------------------------------------------------------
    // Feed handlers
    // -------------------------------------------------------------------------

    @VardeName("orders")
    private static final class OrdersFeed implements FeedHandler<String> {
        private final BoundedListSource source;

        OrdersFeed(BoundedListSource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public boolean accept(String entry) {
            return !entry.startsWith("skip-");
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(10));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(EventsHandler.class, entry, entry);
        }
    }

    @VardeName("broker")
    private static final class BrokerFeed implements FeedHandler<String> {
        private final MemoryQueue<String> source;
        private final AtomicBoolean failCommit;
        private final AtomicBoolean poisonFixed;

        BrokerFeed(MemoryQueue<String> source, AtomicBoolean failCommit, AtomicBoolean poisonFixed) {
            this.source = source;
            this.failCommit = failCommit;
            this.poisonFixed = poisonFixed;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(10).pollInterval(Duration.ofSeconds(5));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) throws Exception {
            if (entry.startsWith("poison") && !poisonFixed.get()) {
                throw new IllegalStateException("routing boom");
            }
            ctx.push(QueueEventsHandler.class, entry, entry);
            if (failCommit.get()) {
                throw new SQLException("commit boom");
            }
        }
    }

    @VardeName("dlq")
    private static final class DlqFeed implements FeedHandler<String> {
        private final MemoryQueue<String> source;

        DlqFeed(MemoryQueue<String> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.poisonPolicy(PoisonPolicy.DEAD_LETTER).pollInterval(Duration.ofSeconds(5));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            if (entry.startsWith("poison")) {
                throw new IllegalStateException("routing boom");
            }
            ctx.push(QueueEventsHandler.class, entry, entry);
        }
    }

    @VardeName("live")
    private static final class LiveFeed implements FeedHandler<String> {
        private final MemoryPubSub<String> pubSubSource;

        LiveFeed(MemoryPubSub<String> pubSubSource) {
            this.pubSubSource = pubSubSource;
        }

        @Override
        public FeedSource source() {
            return LiveBridge.of(pubSubSource, 100, Duration.ofMillis(50), Duration.ofSeconds(10));
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(10).pollInterval(Duration.ofSeconds(5));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(LiveEventsHandler.class, entry, entry);
        }
    }

    @VardeName("direct")
    private static final class DirectFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;

        DirectFeed(MemoryFeed<String> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public boolean accept(String entry) {
            return entry.startsWith("keep-");
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onPage(List<String> entries, FeedContext ctx) throws Exception {
            try (PreparedStatement ps = ctx.connection().prepareStatement("INSERT INTO direct_audit (val) VALUES (?)")) {
                for (String e : entries) {
                    ps.setString(1, e);
                    ps.addBatch();
                    ctx.push(AlsoTopicHandler.class, e, e);
                }
                ps.executeBatch();
            }
        }
    }

    private static final class BoundedListSource implements CursorSource<String, Long>, Bounded<String, Long> {
        private final List<String> items = new CopyOnWriteArrayList<>();

        void append(String... values) {
            items.addAll(List.of(values));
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
            int end = Math.min(items.size(), start + max);
            return Page.of(items.subList(start, end), (long) end, end < items.size());
        }

        @Override
        public Long after(String partition, String entry) {
            int idx = items.indexOf(entry);
            if (idx < 0) {
                throw new IllegalArgumentException("Unknown entry: " + entry);
            }
            return (long) idx + 1;
        }
    }
}
