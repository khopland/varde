package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.khopland.varde.feed.FeedEvent;
import io.github.khopland.varde.feed.FeedPage;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.Page;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WebFeedImprovementsTest {

    record OrderPayload(String orderId, int amount) {}

    @Test
    void dynamicHeadersRotatePerRequestAndAreStrippedOnCrossOriginRedirect() throws Exception {
        List<String> originAuths = new CopyOnWriteArrayList<>();
        List<String> otherAuths = new CopyOnWriteArrayList<>();
        HttpServer other = startServer(exchange -> {
            otherAuths.add(String.valueOf(exchange.getRequestHeaders().getFirst("Authorization")));
            respond(exchange, 200, "application/json", "{\"items\":[\"ok\"]}");
        });
        AtomicInteger tokenCounter = new AtomicInteger();
        HttpServer origin = startServer(exchange -> {
            originAuths.add(String.valueOf(exchange.getRequestHeaders().getFirst("Authorization")));
            if (exchange.getRequestURI().getPath().equals("/redirect")) {
                exchange.getResponseHeaders().set("Location", uri(other, "/target").toString());
                exchange.sendResponseHeaders(302, -1);
                exchange.close();
                return;
            }
            respond(exchange, 200, "application/json", "{\"items\":[\"e" + tokenCounter.get() + "\"]}");
        });
        try {
            HttpApiSource<String, Long> api = HttpApiSource.<String, Long>builder(
                    (after, max) -> uri(origin, after == 0 ? "/items" : "/redirect"),
                    CursorCodec.number(),
                    0L,
                    (body, cur) -> Page.of(List.of(body), cur + 1, false))
                .header("Authorization", () -> "Bearer tok-" + tokenCounter.incrementAndGet())
                .build();
            try (api) {
                Page<String, Long> p1 = api.read("0", 0L, 10);
                Page<String, Long> p2 = api.read("0", p1.next(), 10);
                assertThat(p1.entries()).hasSize(1);
                assertThat(p2.entries()).hasSize(1);
            }
            assertThat(originAuths).containsExactly("Bearer tok-1", "Bearer tok-2");
            assertThat(otherAuths).containsExactly("null");

            // Dynamic headers must also reject a client configured to follow redirects automatically.
            HttpClient redirecting = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL).build();
            try {
                assertThatThrownBy(() -> WebFeedSource.builder(uri(origin, "/feed"))
                    .client(redirecting)
                    .header("Authorization", () -> "Bearer x")
                    .build())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Redirect.NEVER");
            } finally {
                redirecting.shutdownNow();
            }
        } finally {
            origin.stop(0);
            other.stop(0);
        }
    }

    @Test
    void atomArchiveSourceReadsForwardAndBackwardPreservingUndatedAndBackDatedEntries() throws Exception {
        AtomicInteger headRequests = new AtomicInteger();
        HttpServer server = startServer(exchange -> {
            String path = exchange.getRequestURI().getPath();
            String base = "http://127.0.0.1:" + exchange.getLocalAddress().getPort();
            String etag = "\"etag-" + path + "\"";
            if (etag.equals(exchange.getRequestHeaders().getFirst("If-None-Match"))) {
                exchange.sendResponseHeaders(304, -1);
                exchange.close();
                return;
            }
            exchange.getResponseHeaders().set("ETag", etag);
            String xml = switch (path) {
                case "/feed/1" -> """
                    <feed xmlns="http://www.w3.org/2005/Atom">
                      <title>Archive</title>
                      <updated>2026-01-01T00:00:00Z</updated>
                      <link rel="self" href="%s/feed/1"/>
                      <link rel="next-archive" href="%s/feed/2"/>
                      <entry><id>e2</id><title>Undated two</title></entry>
                      <entry><id>e1</id><title>First</title><updated>2026-01-01T10:00:00Z</updated></entry>
                    </feed>
                    """.formatted(base, base);
                case "/feed/2" -> """
                    <feed xmlns="http://www.w3.org/2005/Atom">
                      <title>Archive</title>
                      <updated>2026-01-02T00:00:00Z</updated>
                      <link rel="self" href="%s/feed/2"/>
                      <link rel="prev-archive" href="%s/feed/1"/>
                      <link rel="next-archive" href="%s/feed/3"/>
                      <entry><id>e4</id><title>Backdated four</title><updated>2025-12-01T00:00:00Z</updated></entry>
                      <entry><id>e3</id><title>Three</title><updated>2026-01-02T00:00:00Z</updated></entry>
                    </feed>
                    """.formatted(base, base, base);
                case "/feed/current", "/feed/3" -> {
                    headRequests.incrementAndGet();
                    yield """
                        <feed xmlns="http://www.w3.org/2005/Atom">
                          <title>Archive</title>
                          <updated>2026-01-03T00:00:00Z</updated>
                          <link rel="self" href="%s/feed/3"/>
                          <link rel="prev-archive" href="%s/feed/2"/>
                          <entry><id>e5</id><title>Five</title><updated>2026-01-03T00:00:00Z</updated></entry>
                        </feed>
                        """.formatted(base, base);
                }
                default -> null;
            };
            if (xml == null) {
                respond(exchange, 404, "text/plain", "not found");
            } else {
                respond(exchange, 200, "application/atom+xml;charset=UTF-8", xml);
            }
        });
        try (AtomArchiveSource source = WebFeeds.atomArchive(uri(server, "/feed/current"))) {
            // Round-trip cursor codec
            ArchiveCursor sample = ArchiveCursor.at(uri(server, "/feed/2"), "e3");
            assertThat(source.cursors().decode(source.cursors().encode(sample))).isEqualTo(sample);

            // Forward from beginning across all 3 pages (including undated e2 and back-dated e4!)
            ArchiveCursor cur = source.beginning("0");
            assertThat(cur).isEqualTo(ArchiveCursor.startOf(uri(server, "/feed/1")));
            List<String> forwardIds = new ArrayList<>();
            while (true) {
                Page<FeedItem, ArchiveCursor> page = source.read("0", cur, 2);
                page.entries().forEach(item -> forwardIds.add(item.id()));
                cur = page.next();
                if (!page.more()) {
                    break;
                }
            }
            assertThat(forwardIds).containsExactly("e1", "e2", "e3", "e4", "e5");
            // Caught up poll returns empty and uses ETag 304
            assertThat(source.read("0", cur, 10).entries()).isEmpty();

            // Backward from latest across all 3 pages
            ArchiveCursor back = source.latest("0");
            assertThat(back).isEqualTo(ArchiveCursor.at(uri(server, "/feed/3"), "e5"));
            List<String> backwardIds = new ArrayList<>();
            while (true) {
                Page<FeedItem, ArchiveCursor> page = source.readBackward("0", back, 2);
                page.entries().forEach(item -> backwardIds.add(item.id()));
                back = page.next();
                if (!page.more()) {
                    break;
                }
            }
            assertThat(backwardIds).containsExactly("e5", "e4", "e3", "e2", "e1");
            assertThat(back.exhausted()).isTrue();
            assertThat(source.readBackward("0", back, 2).entries()).isEmpty();

            // Lower-bounded backward read from e5 stopping strictly above e2 (crosses pages 3 -> 2 -> 1)
            ArchiveCursor stopAtE2 = ArchiveCursor.at(uri(server, "/feed/1"), "e2");
            ArchiveCursor boundedCur = source.latest("0");
            List<String> boundedIds = new ArrayList<>();
            while (true) {
                Page<FeedItem, ArchiveCursor> page = source.readBackward("0", boundedCur, stopAtE2, 2);
                page.entries().forEach(item -> boundedIds.add(item.id()));
                boundedCur = page.next();
                if (!page.more()) {
                    break;
                }
            }
            assertThat(boundedIds).containsExactly("e5", "e4", "e3");
            assertThat(boundedCur).isEqualTo(stopAtE2);
            // Stopping at the same cursor returns empty immediately
            assertThat(source.readBackward("0", stopAtE2, stopAtE2, 2).entries()).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sequenceJsonFormatAndPublishedFeedSourceRoundTripForwardBackwardTimeSeekAndLag() throws Exception {
        SequenceJsonFormat<OrderPayload> format = SequenceJsonFormat.of();
        Instant t1 = Instant.parse("2026-01-01T10:00:00Z");
        Instant t2 = Instant.parse("2026-01-01T11:00:00Z");
        Instant t3 = Instant.parse("2026-01-01T12:00:00Z");
        Instant t4 = Instant.parse("2026-01-01T13:00:00Z");
        List<FeedEvent<OrderPayload>> all = List.of(
            event(1, "o1", new OrderPayload("o1", 10), t1),
            event(2, "o2", new OrderPayload("o2", 20), t2),
            event(3, "o3", new OrderPayload("o3", 30), t3),
            event(4, "o4", new OrderPayload("o4", 40), t4)
        );
        AtomicLong trimmed = new AtomicLong(0L);
        HttpServer server = startServer(exchange -> {
            String query = exchange.getRequestURI().getRawQuery();
            Long after = null;
            Long before = null;
            int limit = 100;
            Instant at = null;
            if (query != null) {
                for (String p : query.split("&")) {
                    if (p.startsWith("after=")) after = Long.parseLong(p.substring(6));
                    else if (p.startsWith("before=")) before = Long.parseLong(p.substring(7));
                    else if (p.startsWith("limit=")) limit = Integer.parseInt(p.substring(6));
                    else if (p.startsWith("at=")) at = Instant.parse(java.net.URLDecoder.decode(p.substring(3), StandardCharsets.UTF_8));
                }
            }
            long trim = trimmed.get();
            List<FeedEvent<OrderPayload>> kept = all.stream().filter(e -> e.position() > trim).toList();
            Long atPos = null;
            if (at != null) {
                Instant target = at;
                atPos = kept.stream().filter(e -> !e.publishedAt().isBefore(target))
                    .map(e -> e.position() - 1).findFirst().orElse(4L);
            }
            List<FeedEvent<OrderPayload>> matching;
            if (limit == 0) {
                matching = List.of();
            } else if (after != null) {
                long a = after;
                matching = kept.stream().filter(e -> e.position() > a).toList();
            } else {
                long b = before != null ? before : Long.MAX_VALUE;
                matching = new ArrayList<>(kept.stream().filter(e -> e.position() < b).toList());
                Collections.reverse(matching);
            }
            boolean more = limit > 0 && matching.size() > limit;
            List<FeedEvent<OrderPayload>> slice = more ? matching.subList(0, limit) : matching;
            byte[] body = format.render(new FeedPage<>(
                "orders", slice, exchange.getRequestURI(), null, t4, trim, 4L, more, atPos));
            exchange.getResponseHeaders().set("Content-Type", format.contentType());
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        try (PublishedFeedSource<OrderPayload> source = WebFeeds.publishedFeed(uri(server, "/feeds/orders"), OrderPayload.class)) {
            assertThat(source.beginning("0")).isEqualTo(0L);
            assertThat(source.latest("0")).isEqualTo(4L);
            assertThat(source.behind("0", 1L)).isEqualTo(3L);
            assertThat(source.at("0", t3)).isEqualTo(2L);

            // Forward read in pages of 2
            Page<PublishedEntry<OrderPayload>, Long> f1 = source.read("0", 0L, 2);
            assertThat(f1.entries()).extracting(e -> e.payload().orderId()).containsExactly("o1", "o2");
            assertThat(f1.next()).isEqualTo(2L);
            assertThat(f1.more()).isTrue();
            Page<PublishedEntry<OrderPayload>, Long> f2 = source.read("0", f1.next(), 2);
            assertThat(f2.entries()).extracting(e -> e.payload().orderId()).containsExactly("o3", "o4");
            assertThat(f2.next()).isEqualTo(4L);
            assertThat(f2.more()).isFalse();

            // Backward read from latest (4) in pages of 2
            Page<PublishedEntry<OrderPayload>, Long> b1 = source.readBackward("0", 4L, 2);
            assertThat(b1.entries()).extracting(e -> e.payload().orderId()).containsExactly("o4", "o3");
            assertThat(b1.next()).isEqualTo(2L);
            assertThat(b1.more()).isTrue();
            Page<PublishedEntry<OrderPayload>, Long> b2 = source.readBackward("0", b1.next(), 2);
            assertThat(b2.entries()).extracting(e -> e.payload().orderId()).containsExactly("o2", "o1");
            assertThat(b2.next()).isEqualTo(0L);
            assertThat(b2.more()).isFalse();

            // Lower-bounded backward read from 4 stopping strictly above 2 -> [o4, o3] then done
            Page<PublishedEntry<OrderPayload>, Long> bb1 = source.readBackward("0", 4L, 2L, 1);
            assertThat(bb1.entries()).extracting(e -> e.payload().orderId()).containsExactly("o4");
            assertThat(bb1.next()).isEqualTo(3L);
            assertThat(bb1.more()).isTrue();
            Page<PublishedEntry<OrderPayload>, Long> bb2 = source.readBackward("0", bb1.next(), 2L, 5);
            assertThat(bb2.entries()).extracting(e -> e.payload().orderId()).containsExactly("o3");
            assertThat(bb2.next()).isEqualTo(2L);
            assertThat(bb2.more()).isFalse();
            assertThat(source.readBackward("0", 2L, 2L, 5).entries()).isEmpty();

            // Retention trim fails forward read when cursor < trimmed
            trimmed.set(2L);
            assertThatThrownBy(() -> source.read("0", 1L, 10))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("retention");
        } finally {
            server.stop(0);
        }
    }

    private static FeedEvent<OrderPayload> event(long pos, String key, OrderPayload payload, Instant time) {
        return new FeedEvent<>("orders", pos, UUID.randomUUID(), key, payload, "application/json", new byte[0], time, time);
    }

    private static HttpServer startServer(com.sun.net.httpserver.HttpHandler handler) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", handler);
        server.start();
        return server;
    }

    private static URI uri(HttpServer server, String path) {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + path);
    }

    private static void respond(HttpExchange exchange, int status, String contentType, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}
