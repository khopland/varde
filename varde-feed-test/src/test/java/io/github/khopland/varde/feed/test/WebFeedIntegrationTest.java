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
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.web.ByteLog;
import io.github.khopland.varde.feed.web.EntryDecoder;
import io.github.khopland.varde.feed.web.FeedItem;
import io.github.khopland.varde.feed.web.Framing;
import io.github.khopland.varde.feed.web.LogSource;
import io.github.khopland.varde.feed.web.WebFeedSource;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

final class WebFeedIntegrationTest {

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
            new AtomFeed(baseUri.resolve("/releases.atom")),
            new RssFeed(baseUri.resolve("/news.rss")),
            new JsonFeed(baseUri.resolve("/feed.json")),
            new JsonSeqFeed(jsonSeqFile),
            new NdjsonFeed(ndjsonFile)
        );

        try (Varde varde = Varde.builder(ext.dataSource())
            .schema("feed_web_it")
            .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
            .configure(feeds)
            .handler(new AtomTopicHandler(atomSeen))
            .handler(new RssTopicHandler(rssSeen))
            .handler(new JsonTopicHandler(jsonSeen))
            .handler(new SeqTopicHandler(seqSeen))
            .handler(new NdjsonTopicHandler(ndjsonSeen))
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

    // -------------------------------------------------------------------------
    // Topic handlers
    // -------------------------------------------------------------------------

    @VardeName("atom-items")
    private static final class AtomTopicHandler implements TopicHandler<String> {
        private final List<String> seen;

        AtomTopicHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public Decision handle(Task<String> task) {
            seen.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("rss-items")
    private static final class RssTopicHandler implements TopicHandler<String> {
        private final List<String> seen;

        RssTopicHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public Decision handle(Task<String> task) {
            seen.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("json-items")
    private static final class JsonTopicHandler implements TopicHandler<String> {
        private final List<String> seen;

        JsonTopicHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public Decision handle(Task<String> task) {
            seen.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("jsonseq-items")
    private static final class SeqTopicHandler implements TopicHandler<String> {
        private final List<String> seen;

        SeqTopicHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public Decision handle(Task<String> task) {
            seen.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("ndjson-items")
    private static final class NdjsonTopicHandler implements TopicHandler<String> {
        private final List<String> seen;

        NdjsonTopicHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public Decision handle(Task<String> task) {
            seen.add(task.payload());
            return Decision.success();
        }
    }

    // -------------------------------------------------------------------------
    // Feed handlers
    // -------------------------------------------------------------------------

    @VardeName("atom")
    private static final class AtomFeed implements FeedHandler<FeedItem> {
        private final URI uri;

        AtomFeed(URI uri) {
            this.uri = uri;
        }

        @Override
        public FeedSource source() {
            return WebFeedSource.of(uri.toString());
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(FeedItem item, FeedContext ctx) {
            ctx.push(AtomTopicHandler.class, item.id(), item.title());
        }
    }

    @VardeName("rss")
    private static final class RssFeed implements FeedHandler<FeedItem> {
        private final URI uri;

        RssFeed(URI uri) {
            this.uri = uri;
        }

        @Override
        public FeedSource source() {
            return WebFeedSource.of(uri.toString());
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(FeedItem item, FeedContext ctx) {
            ctx.push(RssTopicHandler.class, item.id(), item.title());
        }
    }

    @VardeName("jsonfeed")
    private static final class JsonFeed implements FeedHandler<FeedItem> {
        private final URI uri;

        JsonFeed(URI uri) {
            this.uri = uri;
        }

        @Override
        public FeedSource source() {
            return WebFeedSource.of(uri.toString());
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(FeedItem item, FeedContext ctx) {
            ctx.push(JsonTopicHandler.class, item.id(), item.title());
        }
    }

    @VardeName("jsonseq")
    private static final class JsonSeqFeed implements FeedHandler<LogSource.Entry<String>> {
        private final Path file;

        JsonSeqFeed(Path file) {
            this.file = file;
        }

        @Override
        public FeedSource source() {
            return LogSource.of(ByteLog.file(file), Framing.JSON_SEQ, EntryDecoder.text());
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(LogSource.Entry<String> framed, FeedContext ctx) {
            ctx.push(SeqTopicHandler.class, Long.toString(framed.offset()), framed.value());
        }
    }

    @VardeName("ndjson")
    private static final class NdjsonFeed implements FeedHandler<LogSource.Entry<String>> {
        private final Path file;

        NdjsonFeed(Path file) {
            this.file = file;
        }

        @Override
        public FeedSource source() {
            return LogSource.of(ByteLog.file(file), Framing.LINES, EntryDecoder.text());
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(LogSource.Entry<String> framed, FeedContext ctx) {
            ctx.push(NdjsonTopicHandler.class, Long.toString(framed.offset()), framed.value());
        }
    }
}
