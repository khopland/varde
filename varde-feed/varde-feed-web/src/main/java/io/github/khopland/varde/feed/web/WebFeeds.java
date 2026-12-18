package io.github.khopland.varde.feed.web;

import java.net.URI;
import java.nio.file.Path;
import java.util.Objects;
import java.util.function.Consumer;

import tools.jackson.databind.json.JsonMapper;

/**
 * Discoverable one-line factories for web and byte-log feed sources: Atom, RSS, JSON Feed,
 * NDJSON, RFC 7464 JSON-Seq, and Server-Sent Events.
 *
 * <pre>{@code
 * public class ReleasesFeed implements FeedHandler<FeedItem> {
 *     @Override public FeedSource source() {
 *         return WebFeeds.atom("https://example.com/releases.atom");
 *     }
 *
 *     @Override public void onEntry(FeedItem item, FeedContext ctx) {
 *         ctx.push(ReleasesHandler.class, item.id(), item.title());
 *     }
 * }
 *
 * public class AuditFeed implements FeedHandler<Framed<String>> {
 *     @Override public FeedSource source() {
 *         return WebFeeds.ndjson(Path.of("/var/log/audit.ndjson"));
 *     }
 *
 *     @Override public void onPage(List<Framed<String>> lines, FeedContext ctx) {
 *         auditRepo.batchInsert(ctx.connection(), lines);
 *     }
 * }
 * }</pre>
 */
public final class WebFeeds {

    private WebFeeds() {}

    /** Atom, RSS 1.0/2.0, or JSON Feed at {@code uri} (format auto-detected). */
    public static WebFeedSource web(String uri) {
        return WebFeedSource.builder(URI.create(Objects.requireNonNull(uri, "uri"))).build();
    }

    /** Atom, RSS 1.0/2.0, or JSON Feed at {@code uri} with custom builder settings. */
    public static WebFeedSource web(URI uri, Consumer<WebFeedSource.Builder> configure) {
        WebFeedSource.Builder b = WebFeedSource.builder(Objects.requireNonNull(uri, "uri"));
        Objects.requireNonNull(configure, "configure").accept(b);
        return b.build();
    }

    /** Atom feed at {@code uri}. */
    public static WebFeedSource atom(String uri) {
        return web(uri);
    }

    /** Atom feed at {@code uri}. */
    public static WebFeedSource atom(URI uri) {
        return WebFeedSource.builder(uri).build();
    }

    /** Atom feed at {@code uri} with custom builder settings. */
    public static WebFeedSource atom(URI uri, Consumer<WebFeedSource.Builder> configure) {
        return web(uri, configure);
    }

    /** RSS 1.0 or 2.0 feed at {@code uri}. */
    public static WebFeedSource rss(String uri) {
        return web(uri);
    }

    /** RSS 1.0 or 2.0 feed at {@code uri}. */
    public static WebFeedSource rss(URI uri) {
        return WebFeedSource.builder(uri).build();
    }

    /** RSS 1.0 or 2.0 feed at {@code uri} with custom builder settings. */
    public static WebFeedSource rss(URI uri, Consumer<WebFeedSource.Builder> configure) {
        return web(uri, configure);
    }

    /** JSON Feed 1.0 or 1.1 at {@code uri}. */
    public static WebFeedSource jsonFeed(String uri) {
        return web(uri);
    }

    /** JSON Feed 1.0 or 1.1 at {@code uri}. */
    public static WebFeedSource jsonFeed(URI uri) {
        return WebFeedSource.builder(uri).build();
    }

    /** JSON Feed 1.0 or 1.1 at {@code uri} with custom builder settings. */
    public static WebFeedSource jsonFeed(URI uri, Consumer<WebFeedSource.Builder> configure) {
        return web(uri, configure);
    }

    /** Newline-delimited JSON (NDJSON) file read as raw UTF-8 text lines. */
    public static LogSource<String> ndjson(Path file) {
        return LogSource.builder(ByteLog.file(file), Framing.lines(), EntryDecoder.text()).build();
    }

    /** Newline-delimited JSON (NDJSON) file decoded with Jackson into {@code type}. */
    public static <T> LogSource<T> ndjson(Path file, Class<T> type) {
        return ndjson(file, type, JsonMapper.shared());
    }

    /** Newline-delimited JSON (NDJSON) file decoded with a custom {@link JsonMapper}. */
    public static <T> LogSource<T> ndjson(Path file, Class<T> type, JsonMapper mapper) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(mapper, "mapper");
        return LogSource.builder(ByteLog.file(file), Framing.lines(), bytes -> mapper.readValue(bytes, type)).build();
    }

    /** Newline-delimited JSON (NDJSON) over HTTP Range requests. */
    public static LogSource<String> ndjson(URI uri) {
        return LogSource.builder(HttpByteLog.builder(uri).build(), Framing.lines(), EntryDecoder.text()).build();
    }

    /** RFC 7464 JSON Text Sequence ({@code 0x1E}-framed) file read as raw UTF-8 text records. */
    public static LogSource<String> jsonSeq(Path file) {
        return LogSource.builder(ByteLog.file(file), Framing.jsonSeq(), EntryDecoder.text()).build();
    }

    /** RFC 7464 JSON Text Sequence file decoded with Jackson into {@code type}. */
    public static <T> LogSource<T> jsonSeq(Path file, Class<T> type) {
        return jsonSeq(file, type, JsonMapper.shared());
    }

    /** RFC 7464 JSON Text Sequence file decoded with a custom {@link JsonMapper}. */
    public static <T> LogSource<T> jsonSeq(Path file, Class<T> type, JsonMapper mapper) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(mapper, "mapper");
        return LogSource.builder(ByteLog.file(file), Framing.jsonSeq(), bytes -> mapper.readValue(bytes, type)).build();
    }

    /** RFC 7464 JSON Text Sequence over HTTP Range requests. */
    public static LogSource<String> jsonSeq(URI uri) {
        return LogSource.builder(HttpByteLog.builder(uri).build(), Framing.jsonSeq(), EntryDecoder.text()).build();
    }

    /** Server-Sent Events stream at {@code uri}. */
    public static SseSource sse(String uri) {
        return SseSource.builder(URI.create(Objects.requireNonNull(uri, "uri"))).build();
    }

    /** Server-Sent Events stream at {@code uri}. */
    public static SseSource sse(URI uri) {
        return SseSource.builder(uri).build();
    }

    /** Server-Sent Events stream at {@code uri} with custom builder settings. */
    public static SseSource sse(URI uri, Consumer<SseSource.Builder> configure) {
        SseSource.Builder b = SseSource.builder(Objects.requireNonNull(uri, "uri"));
        Objects.requireNonNull(configure, "configure").accept(b);
        return b.build();
    }

    /** Generic cursor-paged HTTP/JSON REST API feed. */
    public static <E, C> HttpApiSource<E, C> api(
        HttpApiSource.UriFactory<C> uriFactory,
        io.github.khopland.varde.feed.source.CursorCodec<C> codec,
        C beginning,
        HttpApiSource.PageParser<E, C> parser
    ) {
        return HttpApiSource.builder(uriFactory, codec, beginning, parser).build();
    }

    /** RFC 5005 sequential archive Atom feed at {@code headUri}. */
    public static AtomArchiveSource atomArchive(String headUri) {
        return AtomArchiveSource.builder(URI.create(Objects.requireNonNull(headUri, "headUri"))).build();
    }

    /** RFC 5005 sequential archive Atom feed at {@code headUri}. */
    public static AtomArchiveSource atomArchive(URI headUri) {
        return AtomArchiveSource.builder(headUri).build();
    }

    /** RFC 5005 sequential archive Atom feed at {@code headUri} with custom builder settings. */
    public static AtomArchiveSource atomArchive(URI headUri, Consumer<AtomArchiveSource.Builder> configure) {
        AtomArchiveSource.Builder b = AtomArchiveSource.builder(Objects.requireNonNull(headUri, "headUri"));
        Objects.requireNonNull(configure, "configure").accept(b);
        return b.build();
    }

    /** Sequence-paged Varde published feed served with {@link SequenceJsonFormat}. */
    public static <E> PublishedFeedSource<E> publishedFeed(URI endpoint, Class<E> payloadType) {
        return PublishedFeedSource.builder(endpoint, payloadType).build();
    }

    /** Sequence-paged Varde published feed served with {@link SequenceJsonFormat} and custom settings. */
    public static <E> PublishedFeedSource<E> publishedFeed(
        URI endpoint,
        Class<E> payloadType,
        Consumer<PublishedFeedSource.Builder<E>> configure
    ) {
        PublishedFeedSource.Builder<E> b = PublishedFeedSource.builder(endpoint, payloadType);
        Objects.requireNonNull(configure, "configure").accept(b);
        return b.build();
    }
}
