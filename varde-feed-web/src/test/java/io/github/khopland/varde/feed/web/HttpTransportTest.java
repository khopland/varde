package io.github.khopland.varde.feed.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** A source reads with any HTTP client, here {@link HttpURLConnection}, and keeps what it promises whatever the client does. */
@Timeout(60)
class HttpTransportTest {

    private static final String P = FeedSource.SINGLE;

    private StubServer own;
    private StubServer other;
    /** The addresses the client was sent to. */
    private final Queue<String> sent = new ConcurrentLinkedQueue<>();
    private final AtomicInteger open = new AtomicInteger();

    /** Signs each request, which takes its address, and reads what is left of a body when it is closed, as many clients do. */
    private final HttpTransport signing = request -> {
        sent.add(request.uri().getPath());
        HttpURLConnection connection = (HttpURLConnection) request.uri().toURL().openConnection();
        connection.setInstanceFollowRedirects(false);
        request.headers().forEach(connection::setRequestProperty);
        connection.setRequestProperty("Authorization", "signed " + request.uri().getPath());
        int status = connection.getResponseCode();
        Map<String, List<String>> headers = new HashMap<>(connection.getHeaderFields());
        headers.remove(null); // the status line
        open.incrementAndGet();
        return new HttpTransport.Response(status, headers,
            new FilterInputStream(status < 400 ? connection.getInputStream() : connection.getErrorStream()) {
                private final AtomicBoolean closed = new AtomicBoolean();

                @Override
                public void close() throws IOException {
                    if (closed.compareAndSet(false, true)) {
                        open.decrementAndGet();
                    }
                    try {
                        in.transferTo(OutputStream.nullOutputStream());
                    } finally {
                        in.close();
                    }
                }
            });
    };

    @BeforeEach
    void start() throws IOException {
        own = new StubServer();
        other = new StubServer();
    }

    @AfterEach
    void stop() {
        own.close();
        other.close();
    }

    private static String jsonFeed(String id, String older) {
        return """
            {"version": "https://jsonfeed.org/version/1.1", "title": "t", %s
             "items": [{"id": "%s", "content_text": "x", "date_published": "2026-01-0%sT00:00:00Z"}]}
            """.formatted(older == null ? "" : "\"next_url\": \"" + older + "\",", id, id);
    }

    /** Feeds are read on virtual threads. */
    private static <T> T onVirtualThread(Callable<T> call) throws Exception {
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            return threads.submit(call).get();
        }
    }

    @Test
    void everySourceSendsItsRequestsWithTheClientItIsGiven() throws Exception {
        own.text("/feed", "application/feed+json", jsonFeed("2", "/older")).text("/older", "application/feed+json", jsonFeed("1", null))
            .text("/archive", "application/atom+xml", "<feed xmlns=\"http://www.w3.org/2005/Atom\"><id>f</id></feed>")
            .text("/api", "application/json", "[]").text("/events", "text/event-stream", "id: 8\ndata: x\n\n")
            .text("/published", "application/json", "{\"events\":[],\"trimmed\":0,\"last\":3,\"more\":false}")
            .on("/log", exchange -> {
                assertThat(exchange.getRequestHeaders().getFirst("Range")).startsWith("bytes=");
                exchange.getResponseHeaders().set("Content-Range", "bytes 0-3/4");
                StubServer.send(exchange, 206, "text/plain", "a\nb\n");
            });
        HttpOption option = HttpOption.transport(signing);
        try (WebFeedSource feed = WebFeedSource.of(own.uri("/feed").toString(), option);
             AtomArchiveSource archive = AtomArchiveSource.of(own.uri("/archive").toString(), option);
             HttpApiSource<String, Long> api = HttpApiSource.of((_, _) -> own.uri("/api"), CursorCodec.number(), 0L,
                 (body, _) -> Page.last(List.of(body), 1L), option);
             PublishedFeedSource<String> published = PublishedFeedSource.of(own.uri("/published").toString(), String.class, option);
             LogSource<String> log = LogSource.of(ByteLog.http(own.uri("/log").toString(), option), Framing.LINES, EntryDecoder.text());
             SseSource events = SseSource.of(own.uri("/events").toString(), option)) {
            assertThat(feed.read(P, ItemCursor.BEGINNING, 10).entries()).extracting(FeedItem::id).containsExactly("1", "2");
            assertThat(archive.read(P, archive.beginning(P), 10).entries()).isEmpty();
            assertThat(api.read(P, 0L, 10).entries()).containsExactly("[]");
            assertThat(published.latest(P)).isEqualTo(3);
            assertThat(log.read(P, 0L, 10).entries()).hasSize(2);
            assertThat(log.latest(P)).isEqualTo(4);
            assertThat(events.read(P, "7", 10).entries()).hasSize(1);
        }
        assertThat(own.requests()).isNotEmpty().allSatisfy(request -> assertThat(request.authorization()).isEqualTo("signed " + request.path()));
        assertThat(own.requests().getLast().lastEventId()).isEqualTo("7");
        assertThat(sent).containsExactlyElementsOf(own.paths());
        assertThat(open).as("bodies left open").hasValue(0);
    }

    @Test
    void theClientOnlyTalksToTheSourcesOwnOrigin() throws Exception {
        own.redirect("/feed", own.uri("/moved")).text("/moved", "application/feed+json", jsonFeed("2", other.uri("/older").toString()))
            .text("/back", "application/feed+json", jsonFeed("1", null));
        other.redirect("/older", own.uri("/back"));
        try (WebFeedSource source = WebFeedSource.of(own.uri("/feed").toString(), HttpOption.transport(signing),
                HttpOption.header("X-Key", "secret"), HttpOption.followOtherOrigins())) {
            assertThat(source.read(P, ItemCursor.BEGINNING, 10).entries()).extracting(FeedItem::id).containsExactly("1", "2");
        }
        assertThat(sent).containsExactly("/feed", "/moved");
        assertThat(own.authorizations()).containsExactly("signed /feed", "signed /moved", "null");
        assertThat(other.authorizations()).containsExactly("null");
    }

    @Test
    void headersOfTheSourceReachTheClientAndReplaceTheUsualOnes() throws Exception {
        own.text("/api", "application/json", "[]");
        Queue<HttpTransport.Request> requests = new ConcurrentLinkedQueue<>();
        HttpTransport remembering = request -> {
            requests.add(request);
            return signing.send(request);
        };
        try (HttpApiSource<String, Long> api = HttpApiSource.of((_, _) -> own.uri("/api"), CursorCodec.number(), 0L,
                (body, _) -> Page.last(List.of(body), 1L), HttpOption.transport(remembering), HttpOption.timeout(Duration.ofSeconds(20)),
                HttpOption.header("accept", "application/vnd.partner+json"), HttpOption.header("X-Key", "secret"))) {
            api.read(P, 0L, 10);
        }
        HttpTransport.Request request = requests.element();
        assertThat(request.headers()).hasSize(2).containsEntry("Accept", "application/vnd.partner+json").containsEntry("X-Key", "secret");
        assertThat(request.timeout()).isEqualTo(Duration.ofSeconds(20));
        assertThat(request.toString()).doesNotContain("secret");
    }

    @Test
    void anAnswerThatDoesNotComeTimesOutThoughTheClientHasNoTimeout() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        own.on("/api", _ -> {
            try {
                never.await();
            } catch (InterruptedException e) {
                // The server stops
            }
        });
        try (HttpApiSource<String, Long> api = HttpApiSource.of((_, _) -> own.uri("/api"), CursorCodec.number(), 0L,
                (body, _) -> Page.last(List.of(body), 1L), HttpOption.transport(signing), HttpOption.timeout(Duration.ofMillis(200)))) {
            boolean interrupted = onVirtualThread(() -> {
                assertThatThrownBy(() -> api.read(P, 0L, 10)).isInstanceOf(HttpTimeoutException.class).hasMessageContaining("PT0.2S");
                return Thread.currentThread().isInterrupted();
            });
            assertThat(interrupted).as("the task goes on after the failure").isFalse();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anAnswerThatStopsHalfwayTimesOut(boolean givenClient) throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        own.on("/api", exchange -> {
            exchange.sendResponseHeaders(200, 1_000);
            exchange.getResponseBody().write('[');
            exchange.getResponseBody().flush();
            try {
                never.await();
            } catch (InterruptedException e) {
                // The server stops
            }
        });
        HttpOption client = givenClient ? HttpOption.transport(signing) : HttpOption.maxSize(10_000);
        try (HttpApiSource<String, Long> api = HttpApiSource.of((_, _) -> own.uri("/api"), CursorCodec.number(), 0L,
                (body, _) -> Page.last(List.of(body), 1L), client, HttpOption.timeout(Duration.ofMillis(200)))) {
            boolean interrupted = onVirtualThread(() -> {
                assertThatThrownBy(() -> api.read(P, 0L, 10)).isInstanceOf(HttpTimeoutException.class).hasMessageContaining("PT0.2S");
                return Thread.currentThread().isInterrupted();
            });
            assertThat(interrupted).as("the task goes on after the failure").isFalse();
        }
        assertThat(open).as("bodies left open").hasValue(0);
    }

    @Test
    void theTimeoutInterruptsOnlyWhatWaitsForTheClient() {
        HttpTransport guarded = new GuardedTransport(
            _ -> new HttpTransport.Response(200, Map.of(), new ByteArrayInputStream(new byte[] {'x'})));
        HttpTransport.Request request = new HttpTransport.Request(own.uri("/api"), Map.of(), Duration.ofMillis(20));
        assertThatThrownBy(() -> {
            try (InputStream body = guarded.send(request).body()) {
                while (true) { // the client never waits
                    body.read();
                }
            }
        }).isInstanceOf(HttpTimeoutException.class);
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
    }

    @Test
    void anInterruptOfTheTaskIsNotTakenForATimeout() throws Exception {
        CountDownLatch waiting = new CountDownLatch(1);
        HttpTransport blocking = _ -> {
            waiting.countDown();
            new CountDownLatch(1).await();
            throw new AssertionError();
        };
        try (HttpApiSource<String, Long> api = HttpApiSource.of((_, _) -> own.uri("/api"), CursorCodec.number(), 0L,
                (body, _) -> Page.last(List.of(body), 1L), HttpOption.transport(blocking));
             var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            Queue<Exception> failures = new ConcurrentLinkedQueue<>();
            CountDownLatch done = new CountDownLatch(1);
            var read = threads.submit(() -> {
                try {
                    api.read(P, 0L, 10);
                } catch (Exception e) {
                    failures.add(e);
                }
                done.countDown();
            });
            waiting.await();
            read.cancel(true);
            assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
            assertThat(failures).singleElement().isInstanceOf(InterruptedException.class);
        }
    }

    @Test
    void aBodyWithoutAnEndIsLeftThoughTheClientWouldReadTheRest() throws Exception {
        CountDownLatch gone = new CountDownLatch(2);
        own.on("/events", exchange -> endless(exchange.getResponseBody(), "id: 1\ndata: x\n\n", gone, () -> {
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            return null;
        })).on("/api", exchange -> endless(exchange.getResponseBody(), "x".repeat(1_000), gone, () -> {
            exchange.sendResponseHeaders(200, 0);
            return null;
        }));
        try (SseSource events = SseSource.of(own.uri("/events").toString(), HttpOption.transport(signing));
             HttpApiSource<String, Long> api = HttpApiSource.of((_, _) -> own.uri("/api"), CursorCodec.number(), 0L,
                 (body, _) -> Page.last(List.of(body), 1L), HttpOption.transport(signing), HttpOption.maxSize(10_000))) {
            assertThat(onVirtualThread(() -> events.read(P, "", 3)).entries()).hasSize(3);
            onVirtualThread(() -> assertThatThrownBy(() -> api.read(P, 0L, 10)).hasMessageContaining("more than 10000 bytes"));
            assertThat(gone.await(30, TimeUnit.SECONDS)).as("the server saw both connections end").isTrue();
        }
        assertThat(open).hasValue(0);
    }

    /** Writes until the client is gone. */
    private static void endless(OutputStream body, String chunk, CountDownLatch gone, Callable<?> start) throws IOException {
        try {
            start.call();
            while (true) {
                body.write(chunk.getBytes(StandardCharsets.UTF_8));
                body.flush();
            }
        } catch (IOException e) {
            gone.countDown();
        } catch (Exception e) {
            throw new IOException(e);
        }
    }

    @Test
    void aHeaderIsFoundWhateverItsCase() {
        HttpTransport.Response response = new HttpTransport.Response(200, Map.of("etag", List.of("a", "b")), InputStream.nullInputStream());
        assertThat(response.header("ETag")).isEqualTo("a");
        assertThat(response.header("Location")).isNull();
    }
}
