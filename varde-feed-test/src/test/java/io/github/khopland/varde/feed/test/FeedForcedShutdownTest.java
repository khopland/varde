package io.github.khopland.varde.feed.test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.PoisonPolicy;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;

/** A handler that a shutdown interrupts says nothing about the feed or its entries: the next node reads the page again. */
final class FeedForcedShutdownTest {

    /** How the handler passes on its interrupt. */
    enum Reaction { THROWS, RESTORES_THE_FLAG, LOSES_ITS_CLIENT }

    @ParameterizedTest
    @EnumSource
    void itDoesNotCountAsAFailure(Reaction reaction) throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            interrupt(db, reaction, options -> options.maxConsecutiveFailures(1));
            assertThat(query(db, "SELECT count(*) FROM varde.feed WHERE paused_at IS NOT NULL")).as("stopped partitions").isZero();
            assertThat(query(db, "SELECT sum(failures) FROM varde.feed")).as("failures").isZero();
            assertThat(readBy(db, options -> options.maxConsecutiveFailures(1))).containsExactly("a", "b");
        }
    }

    @ParameterizedTest
    @EnumSource
    void itDoesNotRejectEntries(Reaction reaction) throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            SlowFeed interrupted = interrupt(db, reaction, options -> options.poisonPolicy(PoisonPolicy.DEAD_LETTER));
            assertThat(interrupted.rejected).isEmpty();
            assertThat(readBy(db, options -> options.poisonPolicy(PoisonPolicy.DEAD_LETTER))).containsExactly("a", "b");
        }
    }

    /** Runs a node until its handler hangs, and closes it. */
    private static SlowFeed interrupt(EmbeddedVardePostgres.TestDatabase db, Reaction reaction, Consumer<FeedOptions.Builder> options)
            throws Exception {
        SlowFeed feed = new SlowFeed(reaction, options);
        try (Varde node = node(db, feed)) {
            node.start();
            assertThat(feed.entered.await(20, TimeUnit.SECONDS)).isTrue();
        }
        return feed;
    }

    /** What the next node reads. */
    private static List<String> readBy(EmbeddedVardePostgres.TestDatabase db, Consumer<FeedOptions.Builder> options) throws Exception {
        SlowFeed feed = new SlowFeed(null, options);
        try (Varde node = node(db, feed)) {
            node.start();
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (feed.handled.size() < 2 && System.nanoTime() < end) {
                Thread.sleep(10);
            }
        }
        return feed.handled;
    }

    private static Varde node(EmbeddedVardePostgres.TestDatabase db, SlowFeed feed) {
        return Varde.builder(db.dataSource()).migrateSchema(false).shutdownDrainTimeout(Duration.ofMillis(100))
            .configure(VardeFeeds.builder().handler(feed).build()).build();
    }

    private static long query(EmbeddedVardePostgres.TestDatabase db, String sql) throws Exception {
        try (var conn = db.dataSource().getConnection(); var st = conn.createStatement(); var rs = st.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1);
        }
    }

    @VardeName("slow")
    private static final class SlowFeed implements FeedHandler<String> {
        private final Reaction reaction;
        private final Consumer<FeedOptions.Builder> options;
        private final MemoryFeed<String> source = MemoryFeed.<String>of().append(List.of("a", "b"));
        private final CountDownLatch entered = new CountDownLatch(1);
        private final List<String> handled = new CopyOnWriteArrayList<>();
        private final List<String> rejected = new CopyOnWriteArrayList<>();
        private volatile boolean clientClosed;

        /** @param reaction null for a handler that does its work */
        SlowFeed(Reaction reaction, Consumer<FeedOptions.Builder> options) {
            this.reaction = reaction;
            this.options = options;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder builder) {
            options.accept(builder);
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) throws Exception {
            if (reaction != null) {
                if (clientClosed) {
                    throw new IllegalStateException("The client is closed");
                }
                entered.countDown();
                try {
                    Thread.sleep(60_000);
                } catch (InterruptedException e) {
                    if (reaction == Reaction.THROWS) {
                        throw e;
                    }
                    if (reaction == Reaction.LOSES_ITS_CLIENT) { // as some HTTP and broker clients do when interrupted
                        clientClosed = true;
                        throw new IllegalStateException("The client was closed by an interrupt", e);
                    }
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted", e);
                }
            }
            handled.add(entry);
        }

        @Override
        public void onDeadLetter(String entry, Exception error, FeedContext ctx) {
            rejected.add(entry);
        }
    }
}
