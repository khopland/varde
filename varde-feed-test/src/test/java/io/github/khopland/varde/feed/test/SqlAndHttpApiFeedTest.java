package io.github.khopland.varde.feed.test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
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
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.sql.JdbcFeedSource;
import io.github.khopland.varde.feed.sql.JdbcRow;
import io.github.khopland.varde.feed.sql.SqlFeeds;
import io.github.khopland.varde.feed.web.HttpApiSource;
import io.github.khopland.varde.feed.web.WebFeeds;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

final class SqlAndHttpApiFeedTest {

    private HttpServer server;
    private URI baseUri;

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing();

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/events", exchange -> {
            String query = exchange.getRequestURI().getQuery();
            String body = (query != null && query.contains("after=0"))
                ? "1:alpha\n2:beta"
                : "";
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(bytes.length == 0 ? 204 : 200, bytes.length == 0 ? -1 : bytes.length);
            if (bytes.length > 0) {
                exchange.getResponseBody().write(bytes);
            }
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

    @Test
    void jdbcTableAndHttpApiFeedsWorkEndToEnd() throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE legacy_outbox (id bigint PRIMARY KEY, payload text NOT NULL)");
            st.execute("INSERT INTO legacy_outbox (id, payload) VALUES (1, 'row-1'), (2, 'row-2'), (3, 'row-3')");
        }

        JdbcFeedSource<String> sqlSource = SqlFeeds.table(
            ext.dataSource(), "legacy_outbox", "id", rs -> rs.getString("payload")
        );
        assertThat(sqlSource.latest("0")).isEqualTo(3L);
        assertThat(sqlSource.behind("0", 0L)).isEqualTo(3L);
        assertThat(sqlSource.behind("0", 2L)).isEqualTo(1L);

        HttpApiSource<String, Long> apiSource = WebFeeds.api(
            (after, max) -> baseUri.resolve("/events?after=" + after + "&limit=" + max),
            CursorCodec.number(),
            0L,
            (body, cursor) -> {
                if (body.isBlank()) {
                    return Page.empty(cursor);
                }
                List<String> lines = body.lines().toList();
                long lastId = Long.parseLong(lines.getLast().split(":", 2)[0]);
                return Page.last(lines, lastId);
            }
        );

        List<String> sqlSeen = new CopyOnWriteArrayList<>();
        List<String> apiSeen = new CopyOnWriteArrayList<>();

        VardeFeeds feeds = VardeFeeds.of(
            new LegacySqlFeed(sqlSource),
            new PartnerApiFeed(apiSource)
        );

        try (Varde varde = Varde.builder(ext.dataSource())
            .schema("feed_sql_api_it")
            .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
            .configure(feeds)
            .handler(new SqlEventsHandler(sqlSeen))
            .handler(new ApiEventsHandler(apiSeen))
            .build()) {
            varde.start();

            long deadline = System.currentTimeMillis() + 5_000;
            while (System.currentTimeMillis() < deadline && (sqlSeen.size() < 3 || apiSeen.size() < 2)) {
                Thread.sleep(25);
            }

            assertThat(sqlSeen).containsExactly("row-1", "row-2", "row-3");
            assertThat(apiSeen).containsExactly("1:alpha", "2:beta");
            assertThat(feeds.admin().status("legacy-sql").getFirst().lag()).isZero();
        }
    }

    @VardeName("sql-events")
    private static final class SqlEventsHandler implements TopicHandler<String> {
        private final List<String> seen;

        SqlEventsHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public Decision handle(Task<String> task) {
            seen.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("api-events")
    private static final class ApiEventsHandler implements TopicHandler<String> {
        private final List<String> seen;

        ApiEventsHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public Decision handle(Task<String> task) {
            seen.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("legacy-sql")
    private static final class LegacySqlFeed implements FeedHandler<JdbcRow<String>> {
        private final JdbcFeedSource<String> source;

        LegacySqlFeed(JdbcFeedSource<String> source) {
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
        public void onEntry(JdbcRow<String> row, FeedContext ctx) {
            ctx.push(SqlEventsHandler.class, Long.toString(row.cursor()), row.value());
        }
    }

    @VardeName("partner-api")
    private static final class PartnerApiFeed implements FeedHandler<String> {
        private final HttpApiSource<String, Long> source;

        PartnerApiFeed(HttpApiSource<String, Long> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(ApiEventsHandler.class, entry, entry);
        }
    }
}
