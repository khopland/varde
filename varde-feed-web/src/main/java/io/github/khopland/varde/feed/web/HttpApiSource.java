package io.github.khopland.varde.feed.web;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Page;

/**
 * An HTTP API that gives entries after a cursor, such as {@code GET /events?after=<cursor>&limit=<max>}.
 *
 * <pre>{@code
 * HttpApiSource.of(
 *         (after, max) -> URI.create("https://api.example.com/events?after=" + after + "&limit=" + max),
 *         CursorCodec.number(),
 *         0L,
 *         (body, cursor) -> parseEventPage(body, cursor),
 *         HttpOption.header("Authorization", () -> "Bearer " + tokens.get()));
 * }</pre>
 */
public final class HttpApiSource<E, C> implements CursorSource<E, C> {

    @FunctionalInterface
    public interface UriFactory<C> {
        URI uri(C cursor, int max);
    }

    @FunctionalInterface
    public interface PageParser<E, C> {
        Page<E, C> parse(String body, C cursor) throws Exception;
    }

    private final UriFactory<C> addresses;
    private final CursorCodec<C> cursors;
    private final C beginning;
    private final PageParser<E, C> parser;
    private final Http http;

    private HttpApiSource(UriFactory<C> addresses, CursorCodec<C> cursors, C beginning, PageParser<E, C> parser, Http http) {
        this.addresses = Objects.requireNonNull(addresses, "addresses");
        this.cursors = Objects.requireNonNull(cursors, "cursors");
        this.beginning = Objects.requireNonNull(beginning, "beginning");
        this.parser = Objects.requireNonNull(parser, "parser");
        this.http = http;
    }

    public static <E, C> HttpApiSource<E, C> of(
        UriFactory<C> addresses, CursorCodec<C> cursors, C beginning, PageParser<E, C> parser, HttpOption... http
    ) {
        return new HttpApiSource<>(addresses, cursors, beginning, parser, new Http(http));
    }

    @Override
    public String description() {
        return "HTTP API " + Http.safe(addresses.uri(beginning, 1));
    }

    @Override
    public void close() {
        http.close();
    }

    @Override
    public CursorCodec<C> cursors() {
        return cursors;
    }

    @Override
    public C beginning(String partition) {
        return beginning;
    }

    @Override
    public Page<E, C> read(String partition, C cursor, int max) throws Exception {
        HttpResponse<InputStream> response = http.get(addresses.uri(cursor, max), Map.of("Accept", "application/json"));
        byte[] body = http.body(response, http.maxSize, 200, 204, 304);
        return response.statusCode() != 200 ? Page.empty(cursor)
            : parser.parse(new String(body, StandardCharsets.UTF_8), cursor);
    }
}
