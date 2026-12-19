package io.github.khopland.varde.spring;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.TimeSeekable;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.slf4j.MDC;

import static org.assertj.core.api.Assertions.assertThat;

class VardeFeedAdminAndMdcTest {

    @VardeName("admin-mdc-out")
    private static final class OutHandler implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    @VardeName("orders")
    private static final class OrdersFeed implements FeedHandler<String> {
        private final List<Map<String, String>> observedMdc = new CopyOnWriteArrayList<>();
        private final List<String> entries = new CopyOnWriteArrayList<>(List.of("e0", "e1", "e2"));

        @Override
        public FeedSource source() {
            return new OrdersSource(entries);
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            observedMdc.add(Map.of(
                "feed", String.valueOf(MDC.get("varde.feed")),
                "partition", String.valueOf(MDC.get("varde.partition")),
                "replay", String.valueOf(MDC.get("varde.replay"))
            ));
            ctx.push(OutHandler.class, entry, entry);
        }
    }

    private static final class OrdersSource implements CursorSource<String, Long>, TimeSeekable<Long>, Bounded<String, Long> {
        private final List<String> entries;

        OrdersSource(List<String> entries) {
            this.entries = entries;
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
            int from = cursor.intValue();
            if (from >= entries.size()) {
                return Page.empty(cursor);
            }
            int to = Math.min(entries.size(), from + max);
            return new Page<>(entries.subList(from, to), (long) to, to < entries.size());
        }

        @Override
        public Long at(String partition, Instant timestamp) {
            return 1L;
        }

        @Override
        public Long after(String partition, String entry) {
            int idx = entries.indexOf(entry);
            return idx >= 0 ? (long) (idx + 1) : 0L;
        }

        @Override
        public int compare(String partition, Long left, Long right) {
            return Long.compare(left, right);
        }
    }

    private final OrdersFeed orders = new OrdersFeed();
    private final VardeFeeds feeds = VardeFeeds.of(orders);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(feeds).handler(new OutHandler()));

    @Test
    void setsAndRestoresLogbackMdcDuringLivePollAndReplay() {
        MDC.put("caller", "req-1");
        try {
            try (var _ = ext.tester().claimOnly("feed.orders")) {
                ext.tester().awaitIdle();
            }
            assertThat(orders.observedMdc).hasSize(3);
            assertThat(orders.observedMdc.getFirst()).containsEntry("feed", "orders")
                .containsEntry("partition", FeedSource.SINGLE)
                .containsEntry("replay", "null");
            assertThat(MDC.get("varde.feed")).isNull();
            assertThat(MDC.get("varde.partition")).isNull();
            assertThat(MDC.get("varde.replay")).isNull();
            assertThat(MDC.get("caller")).isEqualTo("req-1");

            orders.observedMdc.clear();
            String replayId = feeds.admin().replay("orders", FeedSource.SINGLE, "0", "2");
            try (var _ = ext.tester().claimOnly("feed.orders")) {
                ext.tester().awaitIdle();
            }
            assertThat(orders.observedMdc).hasSize(2);
            assertThat(orders.observedMdc.getFirst()).containsEntry("feed", "orders")
                .containsEntry("partition", FeedSource.SINGLE)
                .containsEntry("replay", replayId);
            assertThat(MDC.get("varde.replay")).isNull();
        } finally {
            MDC.clear();
        }
    }

    @Test
    void adminControllerExposesReplayStartCancelSkipFailingAndSeekTime() {
        VardeFeedAdminController controller = new VardeFeedAdminController(feeds);

        // Seek all partitions by time
        assertThat(controller.seekFeedTime("orders", new VardeFeedAdminController.SeekTimeRequest(
            Instant.parse("2026-04-20T00:00:00Z"))))
            .containsEntry("sought", true);
        assertThat(feeds.admin().status("orders").getFirst().cursor()).isEqualTo("1");

        // Skip failing
        assertThat(controller.skipFailing("orders", 2)).containsEntry("skipped", 2);

        // Start + cancel replay
        Map<String, String> startResp = controller.startReplay("orders", new VardeFeedAdminController.ReplayRequest(
            FeedSource.SINGLE, "0", "2", null, null));
        String replayId = startResp.get("replayId");
        assertThat(replayId).isNotBlank();

        assertThat(controller.cancelReplay("orders", replayId)).containsEntry("cancelled", true);
    }
}
