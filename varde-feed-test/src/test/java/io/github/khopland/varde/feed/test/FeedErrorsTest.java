package io.github.khopland.varde.feed.test;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedObserver;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.PoisonPolicy;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.web.HttpApiSource;
import io.github.khopland.varde.feed.web.HttpOption;
import io.github.khopland.varde.feed.web.HttpTransport;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.assertj.core.api.Assertions.assertThat;

/** What becomes of a feed whose handler, source or observer throws an {@link Error}, or whose source hangs. */
@Timeout(120)
final class FeedErrorsTest {

    private EmbeddedVardePostgres.TestDatabase db;

    @BeforeEach
    void createDatabase() {
        db = EmbeddedVardePostgres.createDatabase();
    }

    @AfterEach
    void dropDatabase() {
        db.close();
    }

    private Varde start(VardeFeeds feeds) {
        Varde varde = Varde.builder(db.dataSource()).migrateSchema(false).configure(feeds).build();
        varde.start();
        return varde;
    }

    /** Handles entries, but not "bad" ones. */
    @VardeName("strict")
    private record Strict(FeedSource source, PoisonPolicy poison, CountDownLatch failed, List<String> handled) implements FeedHandler<String> {
        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(20)).poisonPolicy(poison);
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            if (entry.equals("bad")) {
                failed.countDown();
                throw new NoClassDefFoundError("com/example/Missing");
            }
            handled.add(entry);
        }
    }

    private static Strict strict(FeedSource source, PoisonPolicy poison, int failures) {
        return new Strict(source, poison, new CountDownLatch(failures), new CopyOnWriteArrayList<>());
    }

    private static PartitionStatus status(VardeFeeds feeds) {
        return feeds.feed("strict").status().partitions().getFirst();
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!done.getAsBoolean() && System.nanoTime() < end) {
            Thread.sleep(5);
        }
        assertThat(done.getAsBoolean()).isTrue();
    }

    @Test
    void anErrorInAHandlerShowsAsAFailure() throws Exception {
        Strict handler = strict(MemoryFeed.<String>of().append("bad"), PoisonPolicy.HALT, 2);
        VardeFeeds feeds = VardeFeeds.of(handler);
        try (Varde _ = start(feeds)) {
            assertThat(handler.failed.await(30, TimeUnit.SECONDS)).as("it is tried again").isTrue();
            PartitionStatus status = status(feeds);
            assertThat(status.failing()).isTrue();
            assertThat(status.failures()).isPositive();
            assertThat(status.lastError()).contains("NoClassDefFoundError: com/example/Missing");
        }
    }

    @Test
    void anEntryThatGivesAnErrorIsRejectedAlone() throws Exception {
        Strict handler = strict(MemoryFeed.<String>of().append(List.of("a", "bad", "b")), PoisonPolicy.DEAD_LETTER, 1);
        VardeFeeds feeds = VardeFeeds.of(handler);
        try (Varde _ = start(feeds)) {
            await(() -> status(feeds).itemsRejected() == 1);
            assertThat(handler.handled).contains("a", "b");
            assertThat(status(feeds).failing()).isFalse();
        }
    }

    @Test
    void aMessageThatGivesAnErrorWhenDecodedIsRejectedAlone() throws Exception {
        MemoryQueue<String> queue = MemoryQueue.<String>of(Duration.ofMinutes(5)).sendAll(List.of("a", "broken", "b"));
        Strict handler = strict(queue.map(text -> {
            if (text.equals("broken")) {
                throw new StackOverflowError();
            }
            return text;
        }), PoisonPolicy.DEAD_LETTER, 1);
        VardeFeeds feeds = VardeFeeds.of(handler);
        try (Varde _ = start(feeds)) {
            await(() -> queue.size() == 0);
            assertThat(handler.handled).containsExactly("a", "b");
            assertThat(status(feeds).itemsRejected()).isEqualTo(1);
        }
    }

    /** Lists a second partition only after an error of the JVM's and one of its own. */
    private static final class Growing implements CursorSource<String, Long> {
        private final AtomicInteger listed = new AtomicInteger();

        @Override
        public List<String> partitions() {
            int time = listed.incrementAndGet();
            if (time == 2) {
                throw new InternalError("simulated");
            }
            if (time == 3) {
                throw new NoClassDefFoundError("com/example/Missing");
            }
            return time < 2 ? List.of("0") : List.of("0", "1");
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
            return cursor == 0 ? Page.last(List.of("entry of " + partition), 1L) : Page.empty(cursor);
        }
    }

    @Test
    void newPartitionsAreFoundAfterAnErrorWhileListingThem() throws Exception {
        Strict handler = strict(new Growing(), PoisonPolicy.HALT, 0);
        try (Varde _ = start(VardeFeeds.builder().keeperInterval(Duration.ofMillis(20)).handler(handler).build())) {
            await(() -> handler.handled.contains("entry of 1"));
        }
    }

    @Test
    void aFailingObserverHoldsUpNeitherTheFeedNorTheNextObserver() throws Exception {
        FeedObserver failing = new FeedObserver() {
            @Override
            public Scope openPollScope(String feed, String partition, boolean replay) {
                return () -> {
                    throw new IllegalStateException("tracing is down");
                };
            }

            @Override
            public void onPollCompleted(Poll poll) {
                throw new NoClassDefFoundError("com/example/Metrics");
            }
        };
        List<FeedObserver.PollOutcome> outcomes = new CopyOnWriteArrayList<>();
        FeedObserver recording = new FeedObserver() {
            @Override
            public void onPollCompleted(Poll poll) {
                outcomes.add(poll.outcome());
            }
        };
        MemoryFeed<String> source = MemoryFeed.of();
        Strict handler = strict(source, PoisonPolicy.HALT, 0);
        VardeFeeds feeds = VardeFeeds.builder().handler(handler).observer(failing).observer(recording).build();
        try (Varde varde = start(feeds)) {
            for (int i = 0; i < 20; i++) {
                int read = i;
                source.append("e" + i);
                await(() -> handler.handled.size() == read + 1);
            }
            await(() -> outcomes.contains(FeedObserver.PollOutcome.PROCESSED));
            assertThat(outcomes).doesNotContain(FeedObserver.PollOutcome.FAILED);
            assertThat(varde.admin().topic("feed.strict").queuedTasks(null, 0, 10))
                .allSatisfy(task -> assertThat(task.failures()).isZero());
        }
    }

    /** A client without timeouts of its own, whose reads only an interrupt on a virtual thread ends. */
    private static final HttpTransport PATIENT = request -> {
        HttpURLConnection connection = (HttpURLConnection) request.uri().toURL().openConnection();
        return new HttpTransport.Response(connection.getResponseCode(), Map.of(), connection.getInputStream());
    };

    @Test
    void aSourceThatStopsHalfwayThroughAnAnswerDoesNotHoldUpTheStart() throws Exception {
        CountDownLatch over = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(200, 1_000);
            exchange.getResponseBody().write("[".getBytes(StandardCharsets.UTF_8));
            exchange.getResponseBody().flush();
            try {
                over.await();
            } catch (InterruptedException e) {
                throw new IOException(e);
            }
        });
        server.start();
        String address = "http://127.0.0.1:" + server.getAddress().getPort() + "/";
        CursorSource<String, Long> api = HttpApiSource.of((_, _) -> URI.create(address), CursorCodec.number(), 0L,
            (body, _) -> Page.last(List.of(body), 1L), HttpOption.transport(PATIENT), HttpOption.timeout(Duration.ofMillis(200)));
        // Asks for the beginning while Varde starts
        FeedSource source = new CursorSource<String, Long>() {
            @Override
            public CursorCodec<Long> cursors() {
                return api.cursors();
            }

            @Override
            public Long beginning(String partition) throws Exception {
                return api.read(partition, 0L, 1).next();
            }

            @Override
            public Page<String, Long> read(String partition, Long cursor, int max) {
                return Page.empty(cursor);
            }
        };
        CountDownLatch started = new CountDownLatch(1);
        Thread main = Thread.ofPlatform().daemon().start(() -> {
            try (Varde _ = start(VardeFeeds.of(strict(source, PoisonPolicy.HALT, 0)))) {
                started.countDown();
            }
        });
        try {
            assertThat(started.await(30, TimeUnit.SECONDS)).isTrue();
        } finally {
            over.countDown();
            server.stop(0);
            main.join(30_000);
        }
    }
}
