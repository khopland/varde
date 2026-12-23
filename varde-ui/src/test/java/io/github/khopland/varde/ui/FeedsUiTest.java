package io.github.khopland.varde.ui;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.test.MemoryFeed;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/** Pausing and resuming feeds from the dashboard does what {@link VardeFeeds} does. */
class FeedsUiTest {

    @VardeName("out")
    private static final class OutHandler implements TopicHandler<String> {
        private final List<String> received = new CopyOnWriteArrayList<>();

        @Override
        public Decision handle(Task<String> task) {
            received.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("numbers")
    private static final class NumbersFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source = MemoryFeed.partitioned("a", "b");

        @Override
        public FeedSource source() {
            return new BoundedMemorySource(source);
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofHours(1));
        }

        @Override
        public void onEntry(String entry, FeedContext context) {
            context.push(OutHandler.class, entry, entry);
        }
    }

    private static final class BoundedMemorySource implements CursorSource<String, Long>, Bounded<String, Long> {
        private final MemoryFeed<String> delegate;

        BoundedMemorySource(MemoryFeed<String> delegate) {
            this.delegate = delegate;
        }

        @Override
        public CursorCodec<Long> cursors() {
            return delegate.cursors();
        }

        @Override
        public Long beginning(String partition) {
            return delegate.beginning(partition);
        }

        @Override
        public Page<String, Long> read(String partition, Long cursor, int max) {
            return delegate.read(partition, cursor, max);
        }

        @Override
        public List<String> partitions() {
            return delegate.partitions();
        }

        @Override
        public Long after(String partition, String entry) {
            List<String> all = delegate.read(partition, 0L, 10_000).entries();
            int idx = all.indexOf(entry);
            return idx >= 0 ? (long) (idx + 1) : 0L;
        }
    }

    private final OutHandler out = new OutHandler();
    private final NumbersFeed numbers = new NumbersFeed();
    private final VardeFeeds feeds = VardeFeeds.builder().handler(numbers).build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(feeds).handler(out));

    /** Runs the polls that are due; the next ones are an hour away. */
    private List<String> received() {
        try (var _ = ext.tester().claimOnly("feed.numbers")) {
            ext.tester().awaitIdle();
        }
        ext.tester().drainOnly(OutHandler.class);
        List<String> received = List.copyOf(out.received);
        out.received.clear();
        return received;
    }

    private PartitionStatus partition(String name) {
        return feeds.feed("numbers").status().partitions().stream().filter(p -> p.partition().equals(name)).findFirst().orElseThrow();
    }

    private long version(String partition) throws Exception {
        try (var conn = ext.dataSource().getConnection();
             var ps = conn.prepareStatement("SELECT version FROM " + ext.varde().schema()
                 + ".feed WHERE feed_name = 'numbers' AND partition_name = ?")) {
            ps.setString(1, partition);
            try (var rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getLong(1);
            }
        }
    }

    private interface Body {
        void run(UiClient client) throws Exception;
    }

    private void withServer(Varde varde, Body body) throws Exception {
        try (VardeUiServer ui = VardeUiServer.builder(varde, ext.dataSource()).port(0).authorizer(_ -> true).build()) {
            ui.start();
            try (UiClient client = new UiClient(ui)) {
                body.run(client);
            }
        }
    }

    @Test
    void aPartitionsPauseIsRecordedAndFencedAndItsResumePollsAtOnce() throws Exception {
        received();
        long version = version("a");
        withServer(ext.varde(), client -> {
            assertThat(client.post("/api/feeds/numbers/partitions/a/pause?reason=bad%20data").body()).isEqualTo("{\"paused\":true}");
            PartitionStatus paused = partition("a");
            assertThat(paused.partitionPaused()).isTrue();
            assertThat(paused.pausedAt()).isNotNull();
            assertThat(paused.pausedReason()).isEqualTo("bad data");
            assertThat(paused.pausedBy()).isEqualTo("dashboard");
            assertThat(version("a")).isEqualTo(version + 1);

            numbers.source.appendTo("a", List.of("a1"));
            numbers.source.appendTo("b", List.of("b1"));
            feeds.feed("numbers").pollNow();
            assertThat(received()).containsExactly("b1");

            assertThat(client.post("/api/feeds/numbers/partitions/a/resume").body()).isEqualTo("{\"resumed\":true}");
            PartitionStatus resumed = partition("a");
            assertThat(resumed.partitionPaused()).isFalse();
            assertThat(resumed.pausedAt()).isNull();
            assertThat(resumed.pausedReason()).isNull();
            assertThat(resumed.pausedBy()).isNull();
            assertThat(received()).containsExactly("a1");
        });
        assertThat(feeds.feed("numbers").history(2)).extracting(h -> h.action(), h -> h.partition(), h -> h.detail())
            .containsExactly(
                tuple("RESUME", "a", "dashboard"),
                tuple("PAUSE", "a", "dashboard: bad data"));
    }

    @Test
    void aFeedsResumePollsThePartitionsThatAreNotPausedThemselves() throws Exception {
        received();
        // A dashboard run on its own, which doesn't have the feed itself
        try (Varde elsewhere = Varde.builder(ext.dataSource()).schema(ext.varde().schema()).build()) {
            withServer(elsewhere, client -> {
                client.post("/api/feeds/numbers/pause");
                client.post("/api/feeds/numbers/partitions/b/pause");
                assertThat(feeds.feed("numbers").status().paused()).isTrue();
                assertThat(feeds.feed("numbers").status().pausedBy()).isEqualTo("dashboard");
                numbers.source.appendTo("a", List.of("a1"));
                numbers.source.appendTo("b", List.of("b1"));
                feeds.feed("numbers").pollNow();
                assertThat(received()).isEmpty();

                // Its feed is still paused, so there is nothing to run yet
                client.post("/api/feeds/numbers/partitions/b/resume");
                client.post("/api/feeds/numbers/partitions/b/pause");
                assertThat(received()).isEmpty();

                assertThat(client.post("/api/feeds/numbers/resume").body()).isEqualTo("{\"resumed\":true}");
                assertThat(feeds.feed("numbers").status().pausedAt()).isNull();
                assertThat(received()).containsExactly("a1");

                client.post("/api/feeds/numbers/partitions/b/resume");
                assertThat(received()).containsExactly("b1");
                assertThat(elsewhere.admin().history().latest(null, 10)).isEmpty();
            });
        }
    }

    @Test
    void unknownFeedsAndPartitionsAreLeftAlone() throws Exception {
        int before = feeds.feed("numbers").history(100).size();
        withServer(ext.varde(), client -> {
            assertThat(client.post("/api/feeds/nope/pause").body()).isEqualTo("{\"paused\":false}");
            assertThat(client.post("/api/feeds/numbers/partitions/nope/pause").body()).isEqualTo("{\"paused\":false}");
            assertThat(client.post("/api/feeds/numbers/partitions/a/b/pause").statusCode()).isEqualTo(404);
        });
        assertThat(feeds.feed("numbers").history(100)).hasSize(before);
    }

    @Test
    void aResumeThatCannotPushItsPollsChangesNothing() throws Exception {
        received();
        feeds.feed("numbers").partition("a").pause("maintenance", "ops");
        long version = version("a");
        String queue = ext.varde().schema() + ".run_queue";
        withServer(ext.varde(), client -> {
            execute("DELETE FROM " + queue);
            execute("ALTER TABLE " + queue + " ADD CONSTRAINT no_polls CHECK (identifier <> 'a')");
            try {
                assertThat(client.post("/api/feeds/numbers/partitions/a/resume").statusCode()).isEqualTo(500);
            } finally {
                execute("ALTER TABLE " + queue + " DROP CONSTRAINT no_polls");
            }
        });
        assertThat(partition("a").partitionPaused()).isTrue();
        assertThat(partition("a").pausedReason()).isEqualTo("maintenance");
        assertThat(version("a")).isEqualTo(version);
        assertThat(feeds.feed("numbers").history(1).getFirst().action()).isEqualTo("PAUSE");
    }

    @Test
    void liveFeedsAdminEndpointsExposePeekSeekReplayResetAndSkipFailing() throws Exception {
        // Standalone server (no VardeFeeds wired) reports feedAdmin: false
        withServer(ext.varde(), client ->
            assertThat(client.get("/api/capabilities").body()).contains("\"feedAdmin\":false"));

        received();
        numbers.source.appendTo("a", List.of("x1", "x2", "x3"));

        try (VardeUiServer ui = VardeUiServer.builder(ext.varde(), ext.dataSource())
            .feeds(feeds)
            .port(0)
            .authorizer(_ -> true)
            .build()) {
            ui.start();
            try (UiClient client = new UiClient(ui)) {
                assertThat(client.get("/api/capabilities").body()).contains("\"feedAdmin\":true");

                // Peek from beginning does not advance cursor or produce tasks
                var peek = client.get("/api/feeds/numbers/partitions/a/peek?from=beginning&limit=2");
                assertThat(peek.statusCode()).isEqualTo(200);
                assertThat(peek.body()).contains("\"x1\"", "\"x2\"").contains("\"more\":true");
                assertThat(partition("a").cursor()).isEqualTo("0");

                // Poll now via UI triggers ingestion
                assertThat(client.post("/api/feeds/numbers/partitions/a/poll-now").body()).isEqualTo("{\"triggered\":true}");
                assertThat(received()).containsExactlyInAnyOrder("x1", "x2", "x3");
                assertThat(partition("a").cursor()).isEqualTo("3");

                // Seek cursor back to 1
                assertThat(client.post("/api/feeds/numbers/partitions/a/seek?cursor=1").body())
                    .isEqualTo("{\"sought\":true}");
                assertThat(partition("a").cursor()).isEqualTo("1");

                // Clear dedup + skip failing
                assertThat(client.post("/api/feeds/numbers/dedup/clear").statusCode()).isEqualTo(200);
                assertThat(client.post("/api/feeds/numbers/skip-failing?count=1").body())
                    .isEqualTo("{\"skipped\":1}");

                // Start and cancel a replay
                var started = client.post("/api/feeds/numbers/replays?partition=a&fromCursor=0&toCursor=2");
                assertThat(started.statusCode()).isEqualTo(200);
                String replayId = started.body().replaceAll(".*\"replayId\":\"([^\"]+)\".*", "$1");
                assertThat(client.post("/api/feeds/numbers/replays/" + replayId + "/cancel").body())
                    .isEqualTo("{\"cancelled\":true}");

                // Reset and complete
                assertThat(client.post("/api/feeds/numbers/partitions/a/reset").body()).isEqualTo("{\"reset\":true}");
                assertThat(partition("a").cursor()).isEqualTo("0");
                assertThat(client.post("/api/feeds/numbers/partitions/a/complete").body())
                    .isEqualTo("{\"completed\":true}");
                assertThat(partition("a").completed()).isTrue();
            }
        }
    }

    @Test
    void aViewerCannotPeek() throws Exception {
        received();
        try (VardeUiServer ui = VardeUiServer.builder(ext.varde(), ext.dataSource())
            .port(0).users(_ -> UiUser.viewer("bob")).feeds(feeds).build()) {
            ui.start();
            try (UiClient client = new UiClient(ui)) {
                assertThat(client.get("/api/feeds/numbers").statusCode()).isEqualTo(200);
                assertThat(client.get("/api/feeds/numbers/partitions/a/peek").statusCode()).isEqualTo(403);
            }
        }
    }

    private void execute(String sql) throws Exception {
        try (var conn = ext.dataSource().getConnection(); var st = conn.createStatement()) {
            st.execute(sql);
        }
    }
}
