package io.github.khopland.varde.feed.test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.DedupScope;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedDirection;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.PoisonPolicy;
import io.github.khopland.varde.feed.Position;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.sql.JdbcFeedSource;
import io.github.khopland.varde.feed.sql.JdbcRow;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.junit.VardeTester;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests continuous {@link FeedDirection#BACKWARD} burst reading and crash-safe
 * {@link DedupScope} deduplication across restarts, savepoints, and sources.
 */
final class ContinuousBackwardFeedTest {

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing();

    private static void drainFeedBurst(VardeTester tester, VardeFeeds feeds, String feedName) {
        feeds.feed(feedName).pollNow();
        try (var _ = tester.claimOnly("feed." + feedName)) {
            tester.awaitIdle();
        }
    }

    @Test
    void continuousBackwardScansBurstsNewestFirstAndCollapsesKeysPerBurst() throws Exception {
        MemoryFeed<String> source = MemoryFeed.<String>of()
            .append(List.of("p1:1", "p2:2", "p1:3", "p3:4", "p2:5", "p1:6"));
        List<String> processed = new CopyOnWriteArrayList<>();

        ContBackFeed feed = new ContBackFeed(source, processed);
        VardeFeeds feeds = VardeFeeds.of(feed);
        try (Varde varde = Varde.builder(ext.dataSource())
                .schema(ext.varde().schema())
                .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
                .configure(feeds)
                .build()) {
            VardeTester tester = VardeTester.of(varde);
            tester.setManualProcessing(true);
            varde.start();

            // Burst 1 (3 pages of 2): newest-first 6..1 -> keeps p1:6, p2:5, p3:4
            drainFeedBurst(tester, feeds, "cont-back");
            assertThat(processed).containsExactly("p1:6", "p2:5", "p3:4");
            PartitionStatus st = feeds.feed("cont-back").status().partitions().getFirst();
            assertThat(st.completed()).isFalse();
            assertThat(st.initialScanDone()).isTrue();
            assertThat(st.cursor()).isEqualTo("6");
            assertThat(seenKeyCount(false, "cont-back")).isZero();
            assertThat(seenKeyCount(true, "cont-back")).isZero();

            // Idle poll with no new entries: nothing processed
            drainFeedBurst(tester, feeds, "cont-back");
            assertThat(processed).containsExactly("p1:6", "p2:5", "p3:4");

            // Burst 2 (multi-page: 4 entries across 2 pages): previously seen p1 and p2 are allowed again,
            // collapsed within burst 2 to p2:10, p1:9, p4:8 (p1:7 skipped).
            // Page 1 has committed with its keys when page 2 is handled, and p5:11 arrives.
            source.append(List.of("p1:7", "p4:8", "p1:9", "p2:10"));
            AtomicInteger keysMidBurst = new AtomicInteger();
            feed.hooks.put("p4:8", () -> {
                keysMidBurst.set(seenKeyCount(true, "cont-back"));
                source.append("p5:11");
            });
            feeds.feed("cont-back").pollNow();
            // p4:8 processed, p1:7 collapsed, burst 2 completes at cursor 10
            tester.step("feed.cont-back");
            assertThat(keysMidBurst).hasValue(2);
            assertThat(processed).containsExactly("p1:6", "p2:5", "p3:4", "p2:10", "p1:9", "p4:8");
            assertThat(feeds.feed("cont-back").status().partitions().getFirst().cursor()).isEqualTo("10");
            assertThat(seenKeyCount(true, "cont-back")).isZero();

            // Burst 3 (single-page fast path): picks up p5:11 and p5:12 (collapsed to p5:12)
            source.append("p5:12");
            drainFeedBurst(tester, feeds, "cont-back");
            assertThat(processed).containsExactly("p1:6", "p2:5", "p3:4", "p2:10", "p1:9", "p4:8", "p5:12");
            assertThat(feeds.feed("cont-back").status().partitions().getFirst().cursor()).isEqualTo("12");
            assertThat(seenKeyCount(false, "cont-back")).isZero();
            assertThat(seenKeyCount(true, "cont-back")).isZero();
        }
    }

    @Test
    void lastingKeysAreAlsoKeptForBurstsOfOnePage() throws Exception {
        MemoryFeed<String> source = MemoryFeed.of();
        List<String> processed = new CopyOnWriteArrayList<>();
        VardeFeeds feeds = VardeFeeds.of(new LastingBackFeed(source, processed));
        try (Varde varde = Varde.builder(ext.dataSource()).schema(ext.varde().schema()).configure(feeds).build()) {
            VardeTester tester = VardeTester.of(varde);
            tester.setManualProcessing(true);
            varde.start();
            drainFeedBurst(tester, feeds, "lasting-back"); // the first scan ends where the source was at the start
            for (List<String> burst : List.of(List.of("p1:1", "p2:2"), List.of("p1:3", "p3:4"), List.of("p3:5"))) {
                source.append(burst);
                drainFeedBurst(tester, feeds, "lasting-back");
            }
            assertThat(processed).containsExactly("p2:2", "p1:1", "p3:4");
        }
    }

    @Test
    void runScopedDedupSurvivesRestartMidBackwardBurst() throws Exception {
        MemoryFeed<String> source = MemoryFeed.<String>of()
            .append(List.of("p1:1", "p2:2", "p3:3", "p1:4", "p2:5", "p1:6"));
        List<String> processed = new CopyOnWriteArrayList<>();

        // Pod 1 processes page 1 of a 3-page burst (p1:6, p2:5), fails on page 2 and then shuts down
        CrashBackFeed crashing = new CrashBackFeed(source, processed);
        crashing.hooks.put("p3:3", () -> {
            throw new IllegalStateException("crashed");
        });
        VardeFeeds feeds1 = VardeFeeds.of(crashing);
        try (Varde v1 = Varde.builder(ext.dataSource())
                .schema(ext.varde().schema())
                .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
                .configure(feeds1)
                .build()) {
            VardeTester t1 = VardeTester.of(v1);
            t1.setManualProcessing(true);
            v1.start();
            t1.step("feed.crash-back");
            assertThat(processed).containsExactly("p1:6", "p2:5");
            assertThat(seenKeyCount(true, "crash-back")).isEqualTo(2);
        }

        // Pod 2 starts fresh against the same database (no in-memory state from Pod 1) and finishes the burst
        VardeFeeds feeds2 = VardeFeeds.of(new CrashBackFeed(source, processed));
        try (Varde v2 = Varde.builder(ext.dataSource())
                .schema(ext.varde().schema())
                .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
                .configure(feeds2)
                .build()) {
            VardeTester t2 = VardeTester.of(v2);
            t2.setManualProcessing(true);
            v2.start();
            drainFeedBurst(t2, feeds2, "crash-back");
            // Older p1:4, p2:2, p1:1 are still deduplicated; only unseen p3:3 is emitted!
            assertThat(processed).containsExactly("p1:6", "p2:5", "p3:3");
            assertThat(feeds2.feed("crash-back").status().partitions().getFirst().cursor()).isEqualTo("6");
            assertThat(seenKeyCount(true, "crash-back")).isZero();

            // Next burst after restart allows p1 again
            source.append(List.of("p1:7", "p1:8"));
            drainFeedBurst(t2, feeds2, "crash-back");
            assertThat(processed).containsExactly("p1:6", "p2:5", "p3:3", "p1:8");
        }
    }

    @Test
    void continuousBackwardStartsOnEmptySourceAndWorksWithSeekAndReset() throws Exception {
        MemoryFeed<String> source = MemoryFeed.of();
        List<String> processed = new CopyOnWriteArrayList<>();

        VardeFeeds feeds = VardeFeeds.of(new EmptyBackFeed(source, processed));
        try (Varde varde = Varde.builder(ext.dataSource())
                .schema(ext.varde().schema())
                .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
                .configure(feeds)
                .build()) {
            VardeTester tester = VardeTester.of(varde);
            tester.setManualProcessing(true);
            varde.start();

            // Initial empty scan completes cleanly and transitions to idle
            drainFeedBurst(tester, feeds, "empty-back");
            assertThat(processed).isEmpty();
            assertThat(feeds.feed("empty-back").status().partitions().getFirst().initialScanDone()).isTrue();
            assertThat(feeds.feed("empty-back").status().partitions().getFirst().cursor()).isEqualTo("0");

            // Append entries; next poll runs a burst from 3 down to 0
            source.append(List.of("a:1", "b:2", "a:3"));
            drainFeedBurst(tester, feeds, "empty-back");
            assertThat(processed).containsExactly("a:3", "b:2");
            assertThat(feeds.feed("empty-back").status().partitions().getFirst().cursor()).isEqualTo("3");

            // Seek back to cursor "1" -> next burst scans (1, 3] = [a:3, b:2]
            feeds.feed("empty-back").partition(FeedSource.SINGLE).seek(Position.cursor("1"));
            drainFeedBurst(tester, feeds, "empty-back");
            assertThat(processed).containsExactly("a:3", "b:2", "a:3", "b:2");

            // reset rescans everything from latest down to beginning
            feeds.feed("empty-back").reset();
            drainFeedBurst(tester, feeds, "empty-back");
            assertThat(processed).containsExactly("a:3", "b:2", "a:3", "b:2", "a:3", "b:2");
        }
    }

    @Test
    void continuousBackwardWorksWithJdbcFeedSource() throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE cont_jdbc_events (id bigint PRIMARY KEY, k text NOT NULL, v text NOT NULL)");
            st.execute("INSERT INTO cont_jdbc_events VALUES (1, 'a', '1'), (2, 'b', '2'), (3, 'a', '3')");
        }

        JdbcFeedSource<String> jdbcSource = JdbcFeedSource.table(
            ext.dataSource(), "cont_jdbc_events", "id", rs -> rs.getString("k") + ":" + rs.getString("v"));
        List<String> jdbcSeen = new CopyOnWriteArrayList<>();

        VardeFeeds feeds = VardeFeeds.of(new JdbcBackFeed(jdbcSource, jdbcSeen));

        try (Varde varde = Varde.builder(ext.dataSource())
                .schema(ext.varde().schema())
                .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
                .configure(feeds)
                .build()) {
            VardeTester tester = VardeTester.of(varde);
            tester.setManualProcessing(true);
            varde.start();

            // JDBC initial burst: 3..1 collapsed to a:3, b:2
            drainFeedBurst(tester, feeds, "jdbc-cont-back");
            assertThat(jdbcSeen).containsExactly("a:3", "b:2");

            // Append JDBC rows 4, 5, 6 -> next burst scans ONLY (3, 6]
            try (Connection conn = ext.dataSource().getConnection();
                 Statement st = conn.createStatement()) {
                st.execute("INSERT INTO cont_jdbc_events VALUES (4, 'c', '4'), (5, 'a', '5'), (6, 'c', '6')");
            }
            drainFeedBurst(tester, feeds, "jdbc-cont-back");
            assertThat(jdbcSeen).containsExactly("a:3", "b:2", "c:6", "a:5");
        }
    }

    @Test
    void poisonSavepointRollbackDoesNotLeakRunSeenKey() throws Exception {
        // Page 1 (newest first): p1:poison (fails + dead-lettered -> savepoint rolled back), p2:ok
        // Page 2: p1:older (must NOT be suppressed because p1:poison rolled back its savepoint!)
        MemoryFeed<String> source = MemoryFeed.<String>of()
            .append(List.of("p1:older", "p2:ok", "p1:poison"));
        List<String> ok = new CopyOnWriteArrayList<>();
        List<String> dlq = new CopyOnWriteArrayList<>();

        VardeFeeds feeds = VardeFeeds.of(new PoisonBackFeed(source, ok, dlq));
        try (Varde varde = Varde.builder(ext.dataSource())
                .schema(ext.varde().schema())
                .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
                .configure(feeds)
                .build()) {
            VardeTester tester = VardeTester.of(varde);
            tester.setManualProcessing(true);
            varde.start();
            drainFeedBurst(tester, feeds, "poison-back");
            assertThat(dlq).containsExactly("p1:poison");
            assertThat(ok).containsExactly("p2:ok", "p1:older");
            assertThat(seenKeyCount(true, "poison-back")).isZero();
        }
    }

    private int seenKeyCount(boolean runScoped, String feedName) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM " + ext.varde().schema()
                 + ".feed_seen_key k JOIN " + ext.varde().schema() + ".feed p ON k.scope = CASE WHEN ? THEN -p.id ELSE p.id END"
                 + " WHERE p.feed_name = ?")) {
            ps.setBoolean(1, runScoped);
            ps.setString(2, feedName);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    @FunctionalInterface
    private interface Hook {
        void run() throws Exception;
    }

    private abstract static class BackFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;
        private final List<String> processed;
        /** Run before an entry is processed. */
        final Map<String, Hook> hooks = new HashMap<>();

        BackFeed(MemoryFeed<String> source, List<String> processed) {
            this.source = source;
            this.processed = processed;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public FeedDirection direction() {
            return FeedDirection.BACKWARD;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(10)).dedupScope(DedupScope.RUN);
        }

        @Override
        public String dedupKey(String entry) {
            return entry.substring(0, entry.indexOf(':'));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) throws Exception {
            hooks.getOrDefault(entry, () -> {}).run();
            processed.add(entry);
        }
    }

    @VardeName("cont-back")
    private static final class ContBackFeed extends BackFeed {
        ContBackFeed(MemoryFeed<String> source, List<String> processed) {
            super(source, processed);
        }
    }

    @VardeName("lasting-back")
    private static final class LastingBackFeed extends BackFeed {
        LastingBackFeed(MemoryFeed<String> source, List<String> processed) {
            super(source, processed);
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(10).dedupScope(DedupScope.PERSISTENT);
        }
    }

    @VardeName("crash-back")
    private static final class CrashBackFeed extends BackFeed {
        CrashBackFeed(MemoryFeed<String> source, List<String> processed) {
            super(source, processed);
        }
    }

    @VardeName("empty-back")
    private static final class EmptyBackFeed extends BackFeed {
        EmptyBackFeed(MemoryFeed<String> source, List<String> processed) {
            super(source, processed);
        }
    }

    @VardeName("jdbc-cont-back")
    private static final class JdbcBackFeed implements FeedHandler<JdbcRow<String>> {
        private final JdbcFeedSource<String> source;
        private final List<String> out;

        JdbcBackFeed(JdbcFeedSource<String> source, List<String> out) {
            this.source = source;
            this.out = out;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public FeedDirection direction() {
            return FeedDirection.BACKWARD;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2).pollInterval(Duration.ofSeconds(10)).dedupScope(DedupScope.RUN);
        }

        @Override
        public String dedupKey(JdbcRow<String> entry) {
            String v = entry.value();
            return v.substring(0, v.indexOf(':'));
        }

        @Override
        public void onEntry(JdbcRow<String> entry, FeedContext ctx) {
            out.add(entry.value());
        }
    }

    @VardeName("poison-back")
    private static final class PoisonBackFeed implements FeedHandler<String> {
        private final MemoryFeed<String> source;
        private final List<String> ok;
        private final List<String> dlq;

        PoisonBackFeed(MemoryFeed<String> source, List<String> ok, List<String> dlq) {
            this.source = source;
            this.ok = ok;
            this.dlq = dlq;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public FeedDirection direction() {
            return FeedDirection.BACKWARD;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(2)
                .pollInterval(Duration.ofSeconds(10))
                .dedupScope(DedupScope.RUN)
                .poisonPolicy(PoisonPolicy.DEAD_LETTER);
        }

        @Override
        public String dedupKey(String entry) {
            return entry.substring(0, entry.indexOf(':'));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            if (entry.endsWith(":poison")) {
                throw new IllegalArgumentException("poison");
            }
            ok.add(entry);
        }

        @Override
        public void onDeadLetter(String entry, Exception error, FeedContext ctx) {
            dlq.add(entry);
        }
    }
}
