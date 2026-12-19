package io.github.khopland.varde.spring.test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code @VardeTest} with {@code varde-feed}: the reset between methods puts every feed back where its first start
 * left it, with its cursor at the beginning, no pause, no history, and its first poll seeded again.
 */
@SpringBootTest(classes = VardeTestFeedResetTest.App.class)
@VardeTest
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class VardeTestFeedResetTest {

    static final String FEED = "vt-reset-feed";
    static final List<String> SEEN = new CopyOnWriteArrayList<>();

    /** Reads two entries once, then nothing more from where its cursor stopped. */
    @VardeName(FEED)
    static class TwoEntryFeed implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return new CursorSource<String, Long>() {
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
                    return cursor == 0L ? Page.last(List.of("e1", "e2"), 2L) : Page.empty(cursor);
                }
            };
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            SEEN.add(entry);
        }
    }

    @Autowired VardeFeeds feeds;

    /** Runs before the reset after each test: the context's first start, and each reset, may deliver before a test begins. */
    @AfterEach
    void clear() {
        SEEN.clear();
    }

    @Test
    @Order(1)
    void firstMethodReadsTheFeedAndPausesIt() throws InterruptedException {
        awaitSeen();
        feeds.admin().pause(FEED, "maintenance", "first-test");
        assertThat(feeds.admin().feedStatus(FEED).paused()).isTrue();
        assertThat(feeds.admin().history(FEED, 10)).isNotEmpty();
    }

    @Test
    @Order(2)
    void secondMethodReadsTheFeedFromTheBeginningAgain() throws InterruptedException {
        assertThat(feeds.admin().feedStatus(FEED).paused()).isFalse();
        assertThat(feeds.admin().history(FEED, 10)).isEmpty();
        awaitSeen();
    }

    private static void awaitSeen() throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!SEEN.containsAll(List.of("e1", "e2"))) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("The feed did not deliver e1 and e2, saw " + SEEN);
            }
            Thread.sleep(10);
        }
    }

    @SpringBootApplication
    static class App {
        @Bean
        TwoEntryFeed twoEntryFeed() {
            return new TwoEntryFeed();
        }
    }
}
