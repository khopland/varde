package io.github.khopland.varde.feed.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** A source's headers stay on its own origin, and a feed can't send it anywhere it pleases. */
class WebSourceOriginsTest {

    private StubServer own;
    private StubServer other;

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

    private static List<String> ids(Page<FeedItem, ItemCursor> page) {
        return page.entries().stream().map(FeedItem::id).toList();
    }

    @Test
    void followsOlderDocumentsOnTheSameOriginWithItsHeaders() throws Exception {
        own.text("/feed", "application/feed+json", jsonFeed("2", "/older")).text("/older", "application/feed+json", jsonFeed("1", null));
        try (WebFeedSource source = WebFeedSource.of(own.uri("/feed").toString(), HttpOption.header("Authorization", "secret"))) {
            assertThat(ids(source.read(FeedSource.SINGLE, ItemCursor.BEGINNING, 10))).containsExactly("1", "2");
        }
        assertThat(own.authorizations()).containsExactly("secret", "secret");
    }

    @Test
    void doesNotFollowALinkToAnotherOriginOrScheme() throws Exception {
        other.text("/older", "application/feed+json", jsonFeed("1", null));
        for (String link : List.of(other.uri("/older").toString(), "file:///etc/passwd", "ftp://127.0.0.1/x")) {
            try (StubServer feed = new StubServer().text("/feed", "application/feed+json", jsonFeed("2", link));
                 WebFeedSource source = WebFeedSource.of(feed.uri("/feed").toString(), HttpOption.header("Authorization", "secret"))) {
                assertThat(ids(source.read(FeedSource.SINGLE, ItemCursor.BEGINNING, 10))).containsExactly("2");
            }
        }
        assertThat(other.requests()).isEmpty();
    }

    @Test
    void followsOtherOriginsWhenToldToButWithoutTheHeaders() throws Exception {
        own.text("/feed", "application/feed+json", jsonFeed("2", other.uri("/older").toString()));
        other.text("/older", "application/feed+json", jsonFeed("1", null));
        try (WebFeedSource source = WebFeedSource.of(own.uri("/feed").toString(), HttpOption.header("Authorization", "secret"), HttpOption.followOtherOrigins())) {
            assertThat(ids(source.read(FeedSource.SINGLE, ItemCursor.BEGINNING, 10))).containsExactly("1", "2");
        }
        assertThat(own.authorizations()).containsExactly("secret");
        assertThat(other.authorizations()).containsExactly("null");
    }

    @Test
    void aRedirectToAnotherOriginIsFollowedWithoutTheHeadersAlsoWhenItComesBack() throws Exception {
        own.redirect("/feed", other.uri("/hop")).text("/back", "application/feed+json", jsonFeed("1", null));
        other.redirect("/hop", own.uri("/back"));
        try (WebFeedSource source = WebFeedSource.of(own.uri("/feed").toString(), HttpOption.header("Authorization", "secret"))) {
            assertThat(ids(source.read(FeedSource.SINGLE, ItemCursor.BEGINNING, 10))).containsExactly("1");
        }
        assertThat(own.authorizations()).containsExactly("secret", "null");
        assertThat(other.authorizations()).containsExactly("null");
    }

    @Test
    void aRedirectOnTheSameOriginKeepsTheHeaders() throws Exception {
        own.redirect("/feed", own.uri("/moved")).text("/moved", "application/feed+json", jsonFeed("1", null));
        try (WebFeedSource source = WebFeedSource.of(own.uri("/feed").toString(), HttpOption.header("Authorization", "secret"))) {
            source.read(FeedSource.SINGLE, ItemCursor.BEGINNING, 10);
        }
        assertThat(own.authorizations()).containsExactly("secret", "secret");
    }

    @Test
    void theOtherSourcesDropTheirHeadersTooWhenRedirected() throws Exception {
        own.redirect("/api", other.uri("/api")).redirect("/log", other.uri("/log")).redirect("/events", other.uri("/events"));
        other.text("/api", "application/json", "[]").text("/log", "text/plain", "a\n")
            .text("/events", "text/event-stream", "id: 1\ndata: x\n\n");
        try (HttpApiSource<String, Long> api = HttpApiSource.of((_, _) -> own.uri("/api"), CursorCodec.number(), 0L,
                 (body, _) -> Page.last(List.of(body), 1L), HttpOption.header("Authorization", "secret"));
             LogSource<String> log = LogSource.of(
                 ByteLog.http(own.uri("/log").toString(), HttpOption.header("Authorization", "secret")), Framing.LINES, EntryDecoder.text());
             SseSource events = SseSource.of(own.uri("/events").toString(), HttpOption.header("Authorization", "secret"))) {
            assertThat(api.read(FeedSource.SINGLE, 0L, 10).entries()).containsExactly("[]");
            assertThat(log.read(FeedSource.SINGLE, 0L, 10).entries()).hasSize(1);
            assertThat(events.read(FeedSource.SINGLE, "7", 10).entries()).hasSize(1);
        }
        assertThat(own.authorizations()).containsOnly("secret");
        assertThat(other.authorizations()).isNotEmpty().containsOnly("null");
        assertThat(other.requests().getLast().lastEventId()).isEqualTo("7");
    }

    @Test
    void refusesRedirectsOffHttpDowngradesAndLoops() throws Exception {
        own.redirect("/file", URI.create("file:///etc/passwd")).redirect("/loop", own.uri("/loop"));
        try (WebFeedSource file = WebFeedSource.of(own.uri("/file").toString());
             WebFeedSource loop = WebFeedSource.of(own.uri("/loop").toString())) {
            assertThatThrownBy(() -> file.read(FeedSource.SINGLE, ItemCursor.BEGINNING, 10)).isInstanceOf(IOException.class).hasMessageContaining("302");
            assertThatThrownBy(() -> loop.read(FeedSource.SINGLE, ItemCursor.BEGINNING, 10)).isInstanceOf(IOException.class).hasMessageContaining("redirects");
        }
        assertThat(own.paths().stream().filter("/loop"::equals)).hasSize(Http.MAX_REDIRECTS + 1);
        HttpHeaders down = HttpHeaders.of(Map.of("Location", List.of("http://example.com/x?token=1")), (_, _) -> true);
        assertThatThrownBy(() -> Http.redirect(URI.create("https://example.com/"), 301, down, 0))
            .isInstanceOf(IOException.class).hasMessageContaining("HTTPS").hasMessageNotContaining("token");
    }

    @Test
    void refusesAClientThatWouldSendTheHeadersAlong() {
        HttpClient following = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL).build();
        assertThatThrownBy(() -> WebFeedSource.of(own.uri("/").toString(), HttpOption.client(following), HttpOption.header("Authorization", "secret")))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Redirect.NEVER").hasMessageNotContaining("secret");
        WebFeedSource.of(own.uri("/").toString(), HttpOption.client(following)).close();
        WebFeedSource.of(own.uri("/").toString(), HttpOption.client(HttpClient.newHttpClient()), HttpOption.header("Authorization", "secret")).close();
    }

    @Test
    void originsCompareSchemeHostAndEffectivePort() {
        assertThat(Http.sameOrigin(URI.create("https://Example.com/a"), URI.create("https://example.com:443/b"))).isTrue();
        assertThat(Http.sameOrigin(URI.create("https://example.com"), URI.create("http://example.com"))).isFalse();
        assertThat(Http.sameOrigin(URI.create("https://example.com"), URI.create("https://example.com:8443"))).isFalse();
        assertThat(Http.sameOrigin(URI.create("https://example.com"), URI.create("https://example.com.evil.test"))).isFalse();
        assertThat(Http.sameOrigin(URI.create("https://example.com"), URI.create("https://example.com@evil.test"))).isFalse();
    }
}
