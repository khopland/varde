package io.github.khopland.varde.spring;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.web.FeedItem;
import io.github.khopland.varde.feed.web.HttpOption;
import io.github.khopland.varde.feed.web.HttpTransport;
import io.github.khopland.varde.feed.web.ItemCursor;
import io.github.khopland.varde.feed.web.SseSource;
import io.github.khopland.varde.feed.web.WebFeedSource;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.http.client.ClientHttpRequestFactory;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(60)
class RestClientTransportTest {

    private static final String P = FeedSource.SINGLE;
    private static final String FEED = """
        {"version": "https://jsonfeed.org/version/1.1", "title": "t",
         "items": [{"id": "1", "content_text": "x", "date_published": "2026-01-01T00:00:00Z"}]}
        """;

    private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
    /** The address, token and ETag of each request. */
    private final Queue<String> requests = new ConcurrentLinkedQueue<>();
    private final CountDownLatch gone = new CountDownLatch(1);
    private HttpServer server;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(threads);
        server.createContext("/feed", exchange -> {
            String etag = exchange.getRequestHeaders().getFirst("If-None-Match");
            requests.add(exchange.getRequestURI().getPath() + " " + exchange.getRequestHeaders().getFirst("Authorization") + " " + etag);
            byte[] body = FEED.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("ETag", "\"v1\"");
            exchange.getResponseHeaders().set("Content-Type", "application/feed+json");
            exchange.sendResponseHeaders(etag == null ? 200 : 304, etag == null ? body.length : -1);
            if (etag == null) {
                exchange.getResponseBody().write(body);
            }
            exchange.close();
        });
        server.createContext("/events", exchange -> {
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            try {
                while (true) {
                    exchange.getResponseBody().write("id: 1\ndata: x\n\n".getBytes(StandardCharsets.UTF_8));
                    exchange.getResponseBody().flush();
                }
            } catch (IOException e) {
                gone.countDown();
            }
        });
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop(0);
        threads.shutdownNow();
    }

    static List<ClientHttpRequestFactory> clients() {
        return List.of(new JdkClientHttpRequestFactory(), new SimpleClientHttpRequestFactory());
    }

    private String address(String path) {
        return "http://127.0.0.1:" + server.getAddress().getPort() + path;
    }

    private static HttpOption transport(ClientHttpRequestFactory factory) {
        return HttpOption.transport(new RestClientTransport(RestClient.builder().requestFactory(factory)
            .requestInterceptor((request, body, execution) -> {
                request.getHeaders().setBearerAuth("token-for-" + request.getURI().getPath());
                return execution.execute(request, body);
            }).build()));
    }

    @ParameterizedTest
    @MethodSource("clients")
    void readsAFeedThroughTheInterceptorsOfTheClient(ClientHttpRequestFactory factory) throws Exception {
        try (WebFeedSource source = WebFeedSource.of(address("/feed"), transport(factory))) {
            for (int i = 0; i < 2; i++) {
                assertThat(source.read(P, ItemCursor.BEGINNING, 10).entries()).extracting(FeedItem::id).containsExactly("1");
            }
        }
        assertThat(requests).containsExactly("/feed Bearer token-for-/feed null", "/feed Bearer token-for-/feed \"v1\"");
    }

    @ParameterizedTest
    @MethodSource("clients")
    void leavesAStreamThatDoesNotEnd(ClientHttpRequestFactory factory) throws Exception {
        try (SseSource source = SseSource.of(address("/events"), transport(factory))) {
            assertThat(threads.submit(() -> source.read(P, "", 3)).get().entries()).hasSize(3);
        }
        assertThat(gone.await(30, TimeUnit.SECONDS)).as("the server saw the connection end").isTrue();
    }

    @ParameterizedTest
    @MethodSource("clients")
    void otherStatusesAndFailuresAreForTheSource(ClientHttpRequestFactory factory) throws Exception {
        try (WebFeedSource missing = WebFeedSource.of(address("/missing"), transport(factory))) {
            assertThatThrownBy(() -> missing.read(P, ItemCursor.BEGINNING, 10)).isInstanceOf(IOException.class).hasMessageContaining("answered 404");
        }
        String closed = address("/feed?key=secret");
        server.stop(0);
        try (WebFeedSource down = WebFeedSource.of(closed, transport(factory))) {
            assertThatThrownBy(() -> down.read(P, ItemCursor.BEGINNING, 10)).isInstanceOf(IOException.class)
                .satisfies(e -> assertThat(String.valueOf(e.getMessage())).doesNotContain("secret"));
        }
    }

    @Test
    void aSilentServerTimesOutThoughTheRestClientHasNoTimeout() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        server.createContext("/silent", _ -> {
            try {
                never.await();
            } catch (InterruptedException e) {
                // The server stops
            }
        });
        HttpTransport transport = new RestClientTransport(RestClient.create());
        try (WebFeedSource source = WebFeedSource.of(address("/silent"), HttpOption.transport(transport), HttpOption.timeout(Duration.ofMillis(200)))) {
            threads.submit(() -> assertThatThrownBy(() -> source.read(P, ItemCursor.BEGINNING, 10))
                .isInstanceOf(java.net.http.HttpTimeoutException.class).hasMessageContaining("PT0.2S")).get();
        }
    }
}
