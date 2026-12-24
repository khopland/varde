package io.github.khopland.varde.feed.test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedDirection;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.Position;
import io.github.khopland.varde.feed.ReplayStatus;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;
import io.github.khopland.varde.feed.source.TimeSeekable;
import io.github.khopland.varde.feed.sql.JdbcFeedSource;
import io.github.khopland.varde.feed.sql.JdbcRow;
import io.github.khopland.varde.junit.VardeExtension;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Seeking a feed that scans backward first, pausing and losing replays, and old deduplication keys. */
final class FeedSeekReplayAndDedupTest {

    private static final String P = FeedSource.SINGLE;

    private final List<String> out = new CopyOnWriteArrayList<>();
    private final NumberedSource btfSource = new NumberedSource();
    private final NumberedSource logSource = new NumberedSource();
    private final MemoryFeed<String> dedupSource = MemoryFeed.of();

    private final VardeFeeds feeds = VardeFeeds.builder()
        .keeperInterval(Duration.ofMillis(25))
        .handler(new BtfFeed(btfSource))
        .handler(new LogFeed(logSource))
        .handler(new DedupFeed(dedupSource))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
            .configure(feeds)
            .handler(new OutHandler(out)));

    private void poll(String feed) {
        feeds.feed(feed).pollNow();
        pollDue(feed);
    }

    private void pollDue(String feed) {
        try (var _ = ext.tester().claimOnly("feed." + feed)) {
            ext.tester().awaitIdle();
        }
    }

    private List<String> received() {
        ext.tester().drainOnly(OutHandler.class);
        List<String> received = List.copyOf(out);
        out.clear();
        return received;
    }

    /** A feed of 1 to 6 that has scanned 6 and 5 backward. */
    private void startBackwardScan() {
        btfSource.add(6);
        feeds.feed("btf").reset();
        btfSource.failBackwardAfter = 1;
        poll("btf");
        btfSource.failBackwardAfter = Integer.MAX_VALUE;
        assertThat(received()).containsExactly("6", "5");
        assertThat(feeds.feed("btf").status().partitions().getFirst().initialScanDone()).isFalse();
    }

    private void retryLater(String feed) {
        ext.tester().advanceClock(Duration.ofMinutes(10));
        pollDue(feed);
    }

    /**
     * Reads the log feed up to {@code last} and drops what it delivered. It reads two entries a page, and on a busy
     * machine a page's poll can back off and leave the rest for later, so it polls until the cursor is there.
     */
    private void readLogTo(int last) {
        logSource.add(last);
        poll("log");
        String end = Integer.toString(last);
        for (int attempt = 0; attempt < 10 && !end.equals(feeds.feed("log").status().partitions().getFirst().cursor()); attempt++) {
            retryLater("log");
        }
        assertThat(feeds.feed("log").status().partitions().getFirst().cursor()).isEqualTo(end);
        received();
    }

    @Test
    void aSeekDuringTheBackwardScanReadsForwardFromThere() {
        startBackwardScan();
        feeds.feed("btf").partition(P).seek(Position.cursor("2"));
        retryLater("btf");
        assertThat(received()).containsExactly("3", "4", "5", "6");
        PartitionStatus status = feeds.feed("btf").status().partitions().getFirst();
        assertThat(status.initialScanDone()).isTrue();
        assertThat(status.cursor()).isEqualTo("6");

        // What the backward scan remembered to go on from is gone: new entries come after the sought cursor.
        btfSource.add(8);
        poll("btf");
        assertThat(received()).containsExactly("7", "8");
    }

    @Test
    void resetsAndTimeSeeksReadForwardToo() {
        startBackwardScan();
        feeds.feed("btf").partition(P).seek(Position.BEGINNING);
        retryLater("btf");
        assertThat(received()).containsExactly("1", "2", "3", "4", "5", "6");

        feeds.feed("btf").partition(P).seek(Position.at(NumberedSource.time(5)));
        retryLater("btf");
        assertThat(received()).containsExactly("5", "6");

        feeds.feed("btf").seek(Position.at(NumberedSource.time(6)));
        retryLater("btf");
        assertThat(received()).containsExactly("6");

        feeds.feed("btf").partition(P).seek(Position.cursor("1"));
        feeds.feed("btf").partition(P).seek(Position.LATEST);
        retryLater("btf");
        assertThat(received()).isEmpty();
        btfSource.add(7);
        poll("btf");
        assertThat(received()).containsExactly("7");
    }

    @Test
    void aRestartAfterASeekScansBackwardAndThenForwardAgain() {
        startBackwardScan();
        feeds.feed("btf").partition(P).seek(Position.cursor("2"));
        feeds.feed("btf").partition(P).reset();
        PartitionStatus restarted = feeds.feed("btf").status().partitions().getFirst();
        assertThat(restarted.initialScanDone()).isFalse();
        btfSource.add(7);
        retryLater("btf");
        assertThat(received()).containsExactly("6", "5", "4", "3", "2", "1", "7");
        assertThat(feeds.feed("btf").status().partitions().getFirst().initialScanDone()).isTrue();
    }

    private ReplayStatus replay(String id) {
        return feeds.feed("log").replays().stream().filter(r -> r.id().equals(id)).findFirst().orElseThrow();
    }

    @Test
    void aReplayWaitsWhileItsFeedOrPartitionIsPaused() {
        readLogTo(5);

        feeds.feed("log").pause();
        String id = feeds.feed("log").partition(P).replay(Position.cursor("0"), Position.cursor("3"));
        pollDue("log");
        retryLater("log");
        assertThat(received()).isEmpty();
        assertThat(replay(id).currentCursor()).isEqualTo("0");

        feeds.feed("log").resume();
        feeds.feed("log").partition(P).pause();
        retryLater("log");
        assertThat(received()).isEmpty();
        assertThat(replay(id).state()).isEqualTo(ReplayStatus.State.RUNNING);

        feeds.feed("log").partition(P).resume();
        retryLater("log");
        assertThat(received()).containsExactly("1", "2", "3");
        assertThat(replay(id).state()).isEqualTo(ReplayStatus.State.COMPLETED);
    }

    @Test
    void aPauseFencesAReplayPollAlreadyRunning() {
        readLogTo(3);
        logSource.onRead = () -> feeds.feed("log").pause();
        String id = feeds.feed("log").partition(P).replay(Position.cursor("0"), Position.cursor("3"));
        pollDue("log");
        assertThat(received()).isEmpty();
        assertThat(replay(id).itemsReplayed()).isZero();

        logSource.onRead = () -> { };
        feeds.feed("log").resume();
        retryLater("log");
        assertThat(received()).containsExactly("1", "2", "3");
        assertThat(replay(id).itemsReplayed()).isEqualTo(3);
    }

    @Test
    void theKeeperRunsAReplayWhoseTaskIsGone() {
        readLogTo(3);
        String id = feeds.feed("log").partition(P).replay(Position.cursor("0"), Position.cursor("2"));
        assertThat(ext.varde().cancelPending("feed.log", "~replay/" + id)).isEqualTo(1);

        feeds.seedAllPartitions();
        feeds.seedAllPartitions();
        assertThat(ext.varde().admin().topic("feed.log").queuedTasks(null, 0, 100).stream()
            .filter(task -> task.identifier().equals("~replay/" + id))).hasSize(1);
        pollDue("log");
        assertThat(received()).containsExactly("1", "2");
        assertThat(replay(id).state()).isEqualTo(ReplayStatus.State.COMPLETED);
    }

    @Test
    void aReplayWhosePollCannotBePushedIsNotRecorded() throws Exception {
        logSource.add(3);
        execute("ALTER TABLE " + ext.varde().schema() + ".run_queue ADD CONSTRAINT no_replays"
            + " CHECK (identifier NOT LIKE '~replay/%')");
        try {
            assertThatThrownBy(() -> feeds.feed("log").partition(P).replay(Position.cursor("1"), Position.cursor("2"))).isInstanceOf(RuntimeException.class);
        } finally {
            execute("ALTER TABLE " + ext.varde().schema() + ".run_queue DROP CONSTRAINT no_replays");
        }
        assertThat(feeds.feed("log").replays()).isEmpty();
        assertThat(feeds.feed("log").history(10)).extracting(h -> h.action()).doesNotContain("REPLAY_START");
        List<VardeAdmin.QueuedTask> queued = ext.varde().admin().topic("feed.log").queuedTasks(null, 0, 100);
        assertThat(queued).noneMatch(task -> task.identifier().startsWith("~replay/"));
    }

    private void execute(String sql) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private List<String> seenKeys() {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT dedup_key FROM " + ext.varde().schema() + ".feed_seen_key WHERE scope > 0 ORDER BY dedup_key")) {
            List<String> keys = new ArrayList<>();
            while (rs.next()) {
                keys.add(rs.getString(1));
            }
            return keys;
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void theKeeperDeletesDeduplicationKeysNotSeenForTheirRetention() throws Exception {
        dedupSource.append(List.of("gone", "stays"));
        poll("dedup");
        assertThat(received()).containsExactly("gone", "stays");

        // The source goes on giving one of them, which is a duplicate each time and keeps its key.
        for (int day = 2; day <= 12; day += 2) {
            ext.tester().advanceClock(Duration.ofDays(2));
            dedupSource.append("stays");
            poll("dedup");
        }
        assertThat(received()).isEmpty();

        awaitSeenKeys(1);
        assertThat(seenKeys()).containsExactly("stays");

        dedupSource.append(List.of("stays", "gone"));
        poll("dedup");
        assertThat(received()).containsExactly("gone");
    }

    @Test
    void theKeeperGetsThroughTheKeysOfManyPartitions() {
        for (int i = 0; i < 60; i++) {
            String partition = "p" + i;
            dedupSource.addPartition(partition).appendTo(partition, List.of("entry of " + partition));
        }
        poll("dedup");
        assertThat(seenKeys()).hasSize(60);
        ext.tester().advanceClock(Duration.ofDays(11));
        awaitSeenKeys(0);
        assertThat(seenKeys()).isEmpty();
    }

    private void awaitSeenKeys(int count) {
        Instant deadline = Instant.now().plusSeconds(30);
        while (seenKeys().size() > count && Instant.now().isBefore(deadline)) {
            Thread.onSpinWait(); // the keeper runs every 25 ms
        }
    }

    @Test
    void aTableIsReadByAQualifiedColumnFromItsLowestValue() throws Exception {
        execute("CREATE TABLE numbered (id bigint PRIMARY KEY, payload text NOT NULL)");
        JdbcFeedSource<String> source = JdbcFeedSource.table(ext.dataSource(), "public.numbered AS e", "e.id", rs -> rs.getString(1))
            .select("payload").where("e.payload <> 'skip'");
        assertThat(source.latest(P)).isEqualTo(source.beginning(P));

        Long beforeAny = source.latest(P);
        execute("INSERT INTO numbered VALUES (-1, 'a'), (0, 'b'), (1, 'skip'), (2, 'c')");
        for (Long from : List.of(beforeAny, source.beginning(P))) {
            Page<JdbcRow<String>, Long> page = source.read(P, from, 10);
            assertThat(page.entries()).extracting(JdbcRow::cursor).containsExactly(-1L, 0L, 2L);
            assertThat(page.entries()).extracting(JdbcRow::value).containsExactly("a", "b", "c");
            assertThat(page.next()).isEqualTo(2);
        }
        assertThat(source.behind(P, -1L)).isEqualTo(2);
        assertThat(source.latest(P)).isEqualTo(2);

        JdbcFeedSource<Long> all = JdbcFeedSource.table(ext.dataSource(), "numbered", "numbered.id", rs -> rs.getLong("id"));
        assertThat(all.read(P, 0L, 1).entries()).extracting(JdbcRow::value).containsExactly(1L);
    }

    @Test
    void countingTheLagIsCutShort() {
        JdbcFeedSource<String> slow = JdbcFeedSource.table(ext.dataSource(), "pg_class", "relpages", rs -> rs.getString(1))
            .where("pg_sleep(30) IS NOT NULL").lagTimeout(Duration.ofMillis(100));
        assertThatThrownBy(() -> slow.behind(P, -1L)).isInstanceOfSatisfying(SQLException.class,
            e -> assertThat(e.getSQLState()).isEqualTo("57014"));
        for (String bad : List.of("a; DROP TABLE b", "a b c", "a,b", "a.b.c")) {
            assertThatThrownBy(() -> JdbcFeedSource.table(ext.dataSource(), bad, "id", rs -> rs.getString(1)))
                .isInstanceOf(IllegalArgumentException.class);
        }
    }

    // -------------------------------------------------------------------------

    /** The numbers from 1, as text, each a second after the one before. */
    private static final class NumberedSource implements ReverseCursorSource<String, Long>, Bounded<String, Long>, TimeSeekable<Long> {
        private volatile int last;
        private volatile int failBackwardAfter = Integer.MAX_VALUE;
        private volatile Runnable onRead = () -> { };

        static Instant time(int number) {
            return Instant.EPOCH.plusSeconds(number);
        }

        void add(int upTo) {
            last = upTo;
        }

        @Override
        public List<String> partitions() {
            return List.of(P);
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
        public Long latest(String partition) {
            return (long) last;
        }

        @Override
        public Long at(String partition, Instant time) {
            return time.getEpochSecond() - 1;
        }

        @Override
        public Page<String, Long> read(String partition, Long cursor, int max) {
            onRead.run();
            int end = (int) Math.min(last, cursor + max);
            List<String> entries = IntStream.rangeClosed((int) (cursor + 1), end).mapToObj(String::valueOf).toList();
            return Page.of(entries, Math.max(cursor, end), end < last);
        }

        @Override
        public Page<String, Long> readBackward(String partition, Long cursor, @Nullable Long stopAfter, int max) {
            if (failBackwardAfter-- <= 0) {
                throw new IllegalStateException("the scan stops here");
            }
            long floor = stopAfter == null ? 0 : stopAfter;
            long start = Math.max(floor, cursor - max);
            List<String> entries = new ArrayList<>();
            for (long i = cursor; i > start; i--) {
                entries.add(Long.toString(i));
            }
            return Page.of(entries, start, start > floor);
        }

        @Override
        public Long after(String partition, String entry) {
            return Long.parseLong(entry);
        }
    }

    @VardeName("seek-out")
    private static final class OutHandler implements TopicHandler<String> {
        private final List<String> out;

        OutHandler(List<String> out) {
            this.out = out;
        }

        @Override
        public Decision handle(Task<String> task) {
            out.add(task.payload());
            return Decision.success();
        }
    }

    private abstract static class ToOut implements FeedHandler<String> {
        private final FeedSource source;

        ToOut(FeedSource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(OutHandler.class, "one", entry);
        }
    }

    @VardeName("btf")
    private static final class BtfFeed extends ToOut {
        BtfFeed(FeedSource source) {
            super(source);
        }

        @Override
        public FeedDirection direction() {
            return FeedDirection.BACKWARD_THEN_FORWARD;
        }
    }

    @VardeName("log")
    private static final class LogFeed extends ToOut {
        LogFeed(FeedSource source) {
            super(source);
        }
    }

    @VardeName("dedup")
    private static final class DedupFeed extends ToOut {
        DedupFeed(FeedSource source) {
            super(source);
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.dedupRetention(Duration.ofDays(10)).pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public String dedupKey(String entry) {
            return entry;
        }
    }
}
