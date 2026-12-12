package io.github.khopland.varde.feed.test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.PoisonPolicy;
import io.github.khopland.varde.feed.ReplayStatus;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.LiveBridge;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class VardeFeedsIntegrationTest {

    private static final TopicRef<String> EVENTS = TopicRef.of("events", String.class);
    private static final TopicRef<String> QUEUE_EVENTS = TopicRef.of("queue-events", String.class);
    private static final TopicRef<String> LIVE_EVENTS = TopicRef.of("live-events", String.class);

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
        Feed.of("orders", boundedSource)
            .filter(e -> !e.startsWith("skip-"))
            .to(EVENTS, e -> e)
            .pageSize(2)
            .pollInterval(Duration.ofSeconds(10)),
        Feed.of("broker", queueSource)
            .toDraft(QUEUE_EVENTS, e -> {
                if (e.startsWith("poison") && !poisonFixed.get()) {
                    throw new IllegalStateException("routing boom");
                }
                return TaskDraft.of(QUEUE_EVENTS, e, e);
            })
            .onEntry((e, conn) -> {
                if (failQueueCommit.get()) {
                    throw new java.sql.SQLException("commit boom");
                }
            })
            .pageSize(10)
            .pollInterval(Duration.ofSeconds(5)),
        Feed.of("dlq", dlqSource)
            .toDraft(QUEUE_EVENTS, e -> {
                if (e.startsWith("poison")) {
                    throw new IllegalStateException("routing boom");
                }
                return TaskDraft.of(QUEUE_EVENTS, e, e);
            })
            .poisonPolicy(PoisonPolicy.DEAD_LETTER)
            .pollInterval(Duration.ofSeconds(5)),
        Feed.of("live", LiveBridge.builder(pubSubSource).waitTime(Duration.ofMillis(50)).build())
            .to(LIVE_EVENTS, e -> e)
            .pageSize(10)
            .pollInterval(Duration.ofSeconds(5))
    );

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> {
            TopicOptions sequential = TopicOptions.builder().concurrency(1).batchSize(1).build();
            b.configure(feeds)
                .topic(EVENTS, sequential, task -> {
                    receivedEvents.add(task.payload());
                    String replay = task.headers().get(VardeFeeds.REPLAY_HEADER);
                    if (replay != null) {
                        receivedReplayIds.add(replay);
                    }
                    return Decision.success();
                })
                .topic(QUEUE_EVENTS, sequential, task -> {
                    receivedQueueEvents.add(task.payload());
                    return Decision.success();
                })
                .topic(LIVE_EVENTS, sequential, task -> {
                    receivedLiveEvents.add(task.payload());
                    return Decision.success();
                });
        });

    private void pollReady(TopicRef<?> topic) {
        try (var _ = ext.tester().claimOnly(topic)) {
            ext.tester().awaitIdle();
        }
    }

    @Test
    void cursorPagingFilterPauseResumeSeekAndReplayWithAutoStart() {
        // Notice: no feeds.start() needed — auto-started by Varde.start()!
        assertThat(feeds.isRunning()).isTrue();
        boundedSource.append("e1", "skip-noise", "e2", "e3", "e4", "e5");

        pollReady(TopicRef.of("feed.orders", String.class));
        ext.tester().drainOnly(EVENTS);
        // "skip-noise" was filtered in memory before creating any Varde task
        assertThat(receivedEvents).containsExactly("e1", "e2", "e3", "e4", "e5");

        List<PartitionStatus> statuses = feeds.status("orders");
        assertThat(statuses).hasSize(1);
        assertThat(statuses.getFirst().cursor()).isEqualTo("6");
        assertThat(statuses.getFirst().itemsIngested()).isEqualTo(5);

        // All-filtered page still advances cursor without creating any tasks
        boundedSource.append("skip-1", "skip-2");
        ext.tester().advanceClock(Duration.ofSeconds(15));
        pollReady(TopicRef.of("feed.orders", String.class));
        assertThat(ext.varde().admin().stats(EVENTS).ready()).isZero();
        assertThat(feeds.status("orders").getFirst().cursor()).isEqualTo("8");

        // Pause prevents new entries from being read
        feeds.pause("orders");
        boundedSource.append("e6");
        ext.tester().advanceClock(Duration.ofSeconds(15));
        pollReady(TopicRef.of("feed.orders", String.class));
        ext.tester().drainOnly(EVENTS);
        assertThat(receivedEvents).containsExactly("e1", "e2", "e3", "e4", "e5");

        // Resume picks up e6
        feeds.resume("orders");
        pollReady(TopicRef.of("feed.orders", String.class));
        ext.tester().drainOnly(EVENTS);
        assertThat(receivedEvents).containsExactly("e1", "e2", "e3", "e4", "e5", "e6");

        // Bounded range replay [2..4] replays e2 and e3 with REPLAY_HEADER without moving live cursor
        String replayId = feeds.replay("orders", "0", "2", "4");
        pollReady(TopicRef.of("feed.orders", String.class));
        ext.tester().drainOnly(EVENTS);
        assertThat(receivedEvents).containsExactly("e1", "e2", "e3", "e4", "e5", "e6", "e2", "e3");
        assertThat(receivedReplayIds).containsExactly(replayId, replayId);
        assertThat(feeds.status("orders").getFirst().cursor()).isEqualTo("9");

        List<ReplayStatus> allReplays = feeds.replays("orders", true);
        assertThat(allReplays).hasSize(1);
        assertThat(allReplays.getFirst().state()).isEqualTo(ReplayStatus.State.COMPLETED);
        assertThat(allReplays.getFirst().itemsReplayed()).isEqualTo(2);

        // Seek back to 8 re-reads e6
        feeds.seek("orders", "0", "8");
        pollReady(TopicRef.of("feed.orders", String.class));
        ext.tester().drainOnly(EVENTS);
        assertThat(receivedEvents).endsWith("e6");
        assertThat(feeds.history("orders", 10)).isNotEmpty();
    }

    @Test
    void ackSourceAcksAfterCommitAndNacksOnCommitFailure() {
        queueSource.send("q1").send("q2");
        failQueueCommit.set(true);

        pollReady(TopicRef.of("feed.broker", String.class));
        assertThat(queueSource.size()).isEqualTo(2);
        assertThat(receivedQueueEvents).isEmpty();

        failQueueCommit.set(false);
        ext.tester().advanceClock(Duration.ofSeconds(10));
        pollReady(TopicRef.of("feed.broker", String.class));
        ext.tester().drainOnly(QUEUE_EVENTS);
        assertThat(receivedQueueEvents).containsExactly("q1", "q2");
        assertThat(queueSource.size()).isZero();
    }

    @Test
    void poisonDeliveryHaltsTheLaneUntilAFixIsDeployed() {
        queueSource.send("q1").send("poison-1").send("q2");

        // q1 before the poison is committed; the poison and q2 go back to the queue
        pollReady(TopicRef.of("feed.broker", String.class));
        ext.tester().drainOnly(QUEUE_EVENTS);
        assertThat(receivedQueueEvents).containsExactly("q1");
        assertThat(queueSource.size()).isEqualTo(2);
        assertThat(queueSource.deadLetters()).isEmpty();
        PartitionStatus failing = feeds.status("broker").getFirst();
        assertThat(failing.failing()).isTrue();
        assertThat(failing.failures()).isEqualTo(1);
        assertThat(failing.lastError()).contains("failed to filter or route").contains("routing boom");

        // Still failing on retry: nothing is lost or skipped
        ext.tester().advanceClock(Duration.ofSeconds(10));
        pollReady(TopicRef.of("feed.broker", String.class));
        assertThat(queueSource.size()).isEqualTo(2);
        assertThat(feeds.status("broker").getFirst().failures()).isEqualTo(2);

        // "Deploy" a fix: the retry takes everything and the lane is healthy again
        poisonFixed.set(true);
        ext.tester().advanceClock(Duration.ofMinutes(1));
        pollReady(TopicRef.of("feed.broker", String.class));
        ext.tester().drainOnly(QUEUE_EVENTS);
        assertThat(receivedQueueEvents).containsExactly("q1", "poison-1", "q2");
        assertThat(queueSource.size()).isZero();
        PartitionStatus healthy = feeds.status("broker").getFirst();
        assertThat(healthy.failing()).isFalse();
        assertThat(healthy.failures()).isZero();
        assertThat(healthy.lastError()).isNull();
    }

    @Test
    void skipFailingRejectsOnlyTheFailingDelivery() {
        queueSource.send("poison-1").send("q2");

        pollReady(TopicRef.of("feed.broker", String.class));
        assertThat(feeds.status("broker").getFirst().failing()).isTrue();
        assertThat(queueSource.size()).isEqualTo(2);

        feeds.skipFailing("broker");
        pollReady(TopicRef.of("feed.broker", String.class));
        ext.tester().drainOnly(QUEUE_EVENTS);
        assertThat(receivedQueueEvents).containsExactly("q2");
        assertThat(queueSource.deadLetters()).containsExactly("poison-1");
        PartitionStatus status = feeds.status("broker").getFirst();
        assertThat(status.failing()).isFalse();
        assertThat(status.itemsRejected()).isEqualTo(1);
        assertThat(feeds.history("broker", 10)).extracting(h -> h.action()).contains("SKIP_FAILING", "SKIPPED_FAILING");

        // The allowance is used up: the next poison halts again
        queueSource.send("poison-2");
        ext.tester().advanceClock(Duration.ofSeconds(10));
        pollReady(TopicRef.of("feed.broker", String.class));
        assertThat(feeds.status("broker").getFirst().failing()).isTrue();
        assertThat(queueSource.deadLetters()).containsExactly("poison-1");
    }

    @Test
    void deadLetterPolicyRejectsPoisonAndKeepsGoing() {
        dlqSource.send("d1").send("poison-d").send("d2");

        pollReady(TopicRef.of("feed.dlq", String.class));
        ext.tester().drainOnly(QUEUE_EVENTS);
        assertThat(receivedQueueEvents).containsExactly("d1", "d2");
        assertThat(dlqSource.deadLetters()).containsExactly("poison-d");
        assertThat(dlqSource.size()).isZero();
        PartitionStatus status = feeds.status("dlq").getFirst();
        assertThat(status.failing()).isFalse();
        assertThat(status.itemsRejected()).isEqualTo(1);
    }

    @Test
    void liveBridgeDeliversPushedMessages() {
        pollReady(TopicRef.of("feed.live", String.class));
        pubSubSource.publish("price-1");
        pubSubSource.publish("price-2");

        ext.tester().advanceClock(Duration.ofSeconds(10));
        pollReady(TopicRef.of("feed.live", String.class));
        ext.tester().drainOnly(LIVE_EVENTS);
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
        TopicRef<String> alsoTopic = TopicRef.of("also-topic", String.class);
        List<String> topicSeen = new CopyOnWriteArrayList<>();

        VardeFeeds deferred = VardeFeeds.builder()
            .autoStart(false)
            .feed(Feed.of("direct", directSource)
                .filter(s -> s.startsWith("keep-"))
                .onPage((entries, conn) -> {
                    try (PreparedStatement ps = conn.prepareStatement("INSERT INTO direct_audit (val) VALUES (?)")) {
                        for (String e : entries) {
                            ps.setString(1, e);
                            ps.addBatch();
                        }
                        ps.executeBatch();
                    }
                })
                .to(alsoTopic, s -> s)
                .pollInterval(Duration.ofSeconds(30)))
            .build();

        try (Varde varde = Varde.builder(ext.dataSource())
            .schema("feed_direct_it")
            .configure(deferred)
            .topic(alsoTopic, TopicOptions.builder().concurrency(1).batchSize(1).build(), task -> {
                topicSeen.add(task.payload());
                return Decision.success();
            })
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

        @Override
        public int compare(String partition, Long left, Long right) {
            return Long.compare(left, right);
        }
    }
}
