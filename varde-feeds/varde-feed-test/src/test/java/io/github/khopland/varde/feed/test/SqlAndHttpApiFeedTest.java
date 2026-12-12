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
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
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

class SqlAndHttpApiFeedTest {

    private static final TopicRef<String> SQL_EVENTS = TopicRef.of("sql-events", String.class);
    private static final TopicRef<String> API_EVENTS = TopicRef.of("api-events", String.class);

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
            Feed.of("legacy-sql", sqlSource)
                .to(SQL_EVENTS, row -> Long.toString(row.cursor()), JdbcRow::value)
                .pageSize(2)
                .pollInterval(Duration.ofSeconds(30)),
            Feed.of("partner-api", apiSource)
                .to(API_EVENTS, s -> s)
                .pollInterval(Duration.ofSeconds(30))
        );

        TopicOptions seq = TopicOptions.builder().concurrency(1).batchSize(1).build();
        try (Varde varde = Varde.builder(ext.dataSource())
            .schema("feed_sql_api_it")
            .configure(feeds)
            .topic(SQL_EVENTS, seq, t -> { sqlSeen.add(t.payload()); return Decision.success(); })
            .topic(API_EVENTS, seq, t -> { apiSeen.add(t.payload()); return Decision.success(); })
            .build()) {
            varde.start();

            long deadline = System.currentTimeMillis() + 5_000;
            while (System.currentTimeMillis() < deadline && (sqlSeen.size() < 3 || apiSeen.size() < 2)) {
                Thread.sleep(25);
            }

            assertThat(sqlSeen).containsExactly("row-1", "row-2", "row-3");
            assertThat(apiSeen).containsExactly("1:alpha", "2:beta");
            assertThat(feeds.status("legacy-sql").getFirst().lag()).isZero();
        }
    }
}
