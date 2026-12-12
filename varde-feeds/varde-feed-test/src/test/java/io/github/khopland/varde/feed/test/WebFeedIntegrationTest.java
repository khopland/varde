package io.github.khopland.varde.feed.test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import com.sun.net.httpserver.HttpServer;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.web.FeedItem;
import io.github.khopland.varde.feed.web.Framed;
import io.github.khopland.varde.feed.web.WebFeeds;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

class WebFeedIntegrationTest {

    private static final TopicRef<String> ATOM_TOPIC = TopicRef.of("atom-items", String.class);
    private static final TopicRef<String> RSS_TOPIC = TopicRef.of("rss-items", String.class);
    private static final TopicRef<String> JSON_TOPIC = TopicRef.of("json-items", String.class);
    private static final TopicRef<String> SEQ_TOPIC = TopicRef.of("jsonseq-items", String.class);
    private static final TopicRef<String> NDJSON_TOPIC = TopicRef.of("ndjson-items", String.class);

    private HttpServer server;
    private URI baseUri;

    @TempDir
    Path tempDir;

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/releases.atom", exchange -> {
            byte[] body = """
                <?xml version="1.0" encoding="utf-8"?>
                <feed xmlns="http://www.w3.org/2005/Atom">
                  <title>Releases</title>
                  <entry>
                    <id>rel-2</id>
                    <title>v2.0</title>
                    <updated>2026-12-02T10:00:00Z</updated>
                  </entry>
                  <entry>
                    <id>rel-1</id>
                    <title>v1.0</title>
                    <updated>2026-12-01T10:00:00Z</updated>
                  </entry>
                </feed>
                """.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/atom+xml; charset=utf-8");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.createContext("/news.rss", exchange -> {
            byte[] body = """
                <?xml version="1.0" encoding="utf-8"?>
                <rss version="2.0">
                  <channel>
                    <title>News</title>
                    <item>
                      <guid>news-1</guid>
                      <title>First</title>
                      <pubDate>Tue, 01 Dec 2026 10:00:00 GMT</pubDate>
                    </item>
                    <item>
                      <guid>news-2</guid>
                      <title>Second</title>
                      <pubDate>Wed, 02 Dec 2026 10:00:00 GMT</pubDate>
                    </item>
                  </channel>
                </rss>
                """.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/rss+xml; charset=utf-8");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.createContext("/feed.json", exchange -> {
            byte[] body = """
                {
                  "version": "https://jsonfeed.org/version/1.1",
                  "title": "Events",
                  "items": [
                    {"id": "j-2", "title": "Two", "date_published": "2026-12-02T12:00:00Z"},
                    {"id": "j-1", "title": "One", "date_published": "2026-12-01T12:00:00Z"}
                  ]
                }
                """.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/feed+json; charset=utf-8");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        baseUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing();

    @Test
    void readsAtomRssJsonFeedJsonSeqAndNdjsonEndToEnd() throws Exception {
        Path jsonSeqFile = tempDir.resolve("audit.json-seq");
        Files.writeString(jsonSeqFile, "\u001e{\"n\":1}\n\u001e{\"n\":2}\n", StandardCharsets.UTF_8);

        Path ndjsonFile = tempDir.resolve("events.ndjson");
        Files.writeString(ndjsonFile, "{\"k\":\"a\"}\n{\"k\":\"b\"}\n", StandardCharsets.UTF_8);

        List<String> atomSeen = new CopyOnWriteArrayList<>();
        List<String> rssSeen = new CopyOnWriteArrayList<>();
        List<String> jsonSeen = new CopyOnWriteArrayList<>();
        List<String> seqSeen = new CopyOnWriteArrayList<>();
        List<String> ndjsonSeen = new CopyOnWriteArrayList<>();

        VardeFeeds feeds = VardeFeeds.of(
            Feed.of("atom", WebFeeds.atom(baseUri.resolve("/releases.atom")))
                .to(ATOM_TOPIC, FeedItem::id, FeedItem::title)
                .pollInterval(Duration.ofSeconds(30)),
            Feed.of("rss", WebFeeds.rss(baseUri.resolve("/news.rss")))
                .to(RSS_TOPIC, FeedItem::id, FeedItem::title)
                .pollInterval(Duration.ofSeconds(30)),
            Feed.of("jsonfeed", WebFeeds.jsonFeed(baseUri.resolve("/feed.json")))
                .to(JSON_TOPIC, FeedItem::id, FeedItem::title)
                .pollInterval(Duration.ofSeconds(30)),
            Feed.of("jsonseq", WebFeeds.jsonSeq(jsonSeqFile))
                .to(SEQ_TOPIC, f -> Long.toString(f.offset()), Framed::value)
                .pollInterval(Duration.ofSeconds(30)),
            Feed.of("ndjson", WebFeeds.ndjson(ndjsonFile))
                .to(NDJSON_TOPIC, f -> Long.toString(f.offset()), Framed::value)
                .pollInterval(Duration.ofSeconds(30))
        );

        TopicOptions sequential = TopicOptions.builder().concurrency(1).batchSize(1).build();
        try (Varde varde = Varde.builder(ext.dataSource())
            .schema("feed_web_it")
            .configure(feeds)
            .topic(ATOM_TOPIC, sequential, t -> { atomSeen.add(t.payload()); return Decision.success(); })
            .topic(RSS_TOPIC, sequential, t -> { rssSeen.add(t.payload()); return Decision.success(); })
            .topic(JSON_TOPIC, sequential, t -> { jsonSeen.add(t.payload()); return Decision.success(); })
            .topic(SEQ_TOPIC, sequential, t -> { seqSeen.add(t.payload()); return Decision.success(); })
            .topic(NDJSON_TOPIC, sequential, t -> { ndjsonSeen.add(t.payload()); return Decision.success(); })
            .build()) {
            varde.start(); // feeds auto-starts!

            long deadline = System.currentTimeMillis() + 10_000;
            while (System.currentTimeMillis() < deadline
                && (atomSeen.size() < 2 || rssSeen.size() < 2 || jsonSeen.size() < 2
                    || seqSeen.size() < 2 || ndjsonSeen.size() < 2)) {
                Thread.sleep(25);
            }

            assertThat(atomSeen).containsExactly("v1.0", "v2.0");
            assertThat(rssSeen).containsExactly("First", "Second");
            assertThat(jsonSeen).containsExactly("One", "Two");
            assertThat(seqSeen).containsExactly("{\"n\":1}", "{\"n\":2}");
            assertThat(ndjsonSeen).containsExactly("{\"k\":\"a\"}", "{\"k\":\"b\"}");
        }
    }
}
