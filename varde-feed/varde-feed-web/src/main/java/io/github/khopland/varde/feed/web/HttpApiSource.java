package io.github.khopland.varde.feed.web;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Page;

import org.jspecify.annotations.Nullable;

/**
 * Generic cursor-paged HTTP API {@link CursorSource} for REST/JSON event endpoints such as
 * {@code GET /events?after=<cursor>&limit=<max>}.
 *
 * <pre>{@code
 * HttpApiSource<Event, Long> source = HttpApiSource.builder(
 *         (after, max) -> URI.create("https://api.example.com/events?after=" + after + "&limit=" + max),
 *         CursorCodec.number(),
 *         0L,
 *         (body, cursor) -> parseEventPage(body, cursor))
 *     .header("Authorization", "Bearer " + token)
 *     .build();
 * }</pre>
 */
public final class HttpApiSource<E, C> implements CursorSource<E, C> {

    @FunctionalInterface
    public interface UriFactory<C> {
        URI uri(C cursor, int max);
    }

    @FunctionalInterface
    public interface PageParser<E, C> {
        Page<E, C> parse(String body, C currentCursor) throws Exception;
    }

    private final UriFactory<C> uriFactory;
    private final CursorCodec<C> codec;
    private final C beginning;
    private final PageParser<E, C> parser;
    private final Http.Client client;
    private final Http.Headers headers;
    private final Duration timeout;
    private final int maxResponseSize;
    private final @Nullable String description;

    private HttpApiSource(Builder<E, C> b) {
        this.uriFactory = b.uriFactory;
        this.codec = b.codec;
        this.beginning = b.beginning;
        this.parser = b.parser;
        Http.Headers builtHeaders = b.headers.build();
        this.client = new Http.Client(b.client, b.timeout, builtHeaders);
        this.headers = builtHeaders;
        this.timeout = b.timeout;
        this.maxResponseSize = b.maxResponseSize;
        this.description = b.description;
    }

    public static <E, C> Builder<E, C> builder(
        UriFactory<C> uriFactory,
        CursorCodec<C> codec,
        C beginning,
        PageParser<E, C> parser
    ) {
        return new Builder<>(uriFactory, codec, beginning, parser);
    }

    @Override
    public String description() {
        return description != null ? description : "HTTP API feed";
    }

    @Override
    public void close() {
        client.close();
    }

    @Override
    public CursorCodec<C> cursors() {
        return codec;
    }

    @Override
    public C beginning(String partition) {
        return beginning;
    }

    @Override
    public Page<E, C> read(String partition, C cursor, int max) throws Exception {
        URI uri = Objects.requireNonNull(uriFactory.uri(cursor, max), "uri");
        HttpResponse<InputStream> response = Http.get(
            client.get(), uri, timeout, headers, request -> request.header("Accept", "application/json"));
        int status = response.statusCode();
        if (status == 204 || status == 304) {
            Http.discard(response);
            return Page.empty(cursor);
        }
        if (status < 200 || status >= 300) {
            throw Http.failed(response);
        }
        String body = new String(Http.body(response, maxResponseSize), StandardCharsets.UTF_8);
        return Objects.requireNonNull(parser.parse(body, cursor), "parsed page");
    }

    public static final class Builder<E, C> {
        private final UriFactory<C> uriFactory;
        private final CursorCodec<C> codec;
        private final C beginning;
        private final PageParser<E, C> parser;
        private @Nullable HttpClient client;
        private final Http.Headers.Builder headers = new Http.Headers.Builder();
        private Duration timeout = Duration.ofSeconds(15);
        private int maxResponseSize = Http.DEFAULT_MAX_BODY_SIZE;
        private @Nullable String description;

        private Builder(UriFactory<C> uriFactory, CursorCodec<C> codec, C beginning, PageParser<E, C> parser) {
            this.uriFactory = Objects.requireNonNull(uriFactory, "uriFactory");
            this.codec = Objects.requireNonNull(codec, "codec");
            this.beginning = Objects.requireNonNull(beginning, "beginning");
            this.parser = Objects.requireNonNull(parser, "parser");
        }

        /**
         * The HTTP client to read with, one of the source's own unless set. The source follows redirects
         * itself, so with a {@link #header} the client may not: it would send the header along to other
         * origins.
         */
        public Builder<E, C> client(HttpClient client) {
            this.client = Objects.requireNonNull(client, "client");
            return this;
        }

        /** A header every request carries, such as {@code Authorization}, except after a redirect to another origin. */
        public Builder<E, C> header(String name, String value) {
            headers.put(name, value);
            return this;
        }

        /**
         * A header evaluated fresh on each request (for example, a rotating bearer token).
         * Returning {@code null} omits the header for that request.
         */
        public Builder<E, C> header(String name, Supplier<String> value) {
            headers.put(name, value);
            return this;
        }

        /** Dynamic headers evaluated fresh on each request. */
        public Builder<E, C> headers(Supplier<Map<String, String>> supplier) {
            headers.addAll(supplier);
            return this;
        }

        public Builder<E, C> timeout(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isNegative() || timeout.isZero()) {
                throw new IllegalArgumentException("timeout must be > 0");
            }
            this.timeout = timeout;
            return this;
        }

        /** How large a response may be, in bytes; a larger one fails the read. 8 MiB unless set. */
        public Builder<E, C> maxResponseSize(int bytes) {
            if (bytes < 1) {
                throw new IllegalArgumentException("A response may be at least a byte, not " + bytes);
            }
            this.maxResponseSize = bytes;
            return this;
        }

        public Builder<E, C> description(String description) {
            this.description = Objects.requireNonNull(description, "description");
            return this;
        }

        public HttpApiSource<E, C> build() {
            return new HttpApiSource<>(this);
        }
    }
}
