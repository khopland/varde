package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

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
    private final Map<String, String> headers;
    private final Duration timeout;
    private final @Nullable String description;

    private HttpApiSource(Builder<E, C> b) {
        this.uriFactory = b.uriFactory;
        this.codec = b.codec;
        this.beginning = b.beginning;
        this.parser = b.parser;
        this.client = new Http.Client(b.client, b.timeout);
        this.headers = Map.copyOf(b.headers);
        this.timeout = b.timeout;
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
        HttpRequest.Builder req = HttpRequest.newBuilder(uri)
            .timeout(timeout)
            .header("Accept", "application/json")
            .GET();
        headers.forEach(req::header);
        HttpResponse<String> response = client.get().send(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        int status = response.statusCode();
        if (status == 204 || status == 304) {
            return Page.empty(cursor);
        }
        if (status < 200 || status >= 300) {
            throw new IOException("GET " + uri.getPath() + " returned HTTP " + status);
        }
        return Objects.requireNonNull(parser.parse(response.body(), cursor), "parsed page");
    }

    public static final class Builder<E, C> {
        private final UriFactory<C> uriFactory;
        private final CursorCodec<C> codec;
        private final C beginning;
        private final PageParser<E, C> parser;
        private @Nullable HttpClient client;
        private final Map<String, String> headers = new LinkedHashMap<>();
        private Duration timeout = Duration.ofSeconds(15);
        private @Nullable String description;

        private Builder(UriFactory<C> uriFactory, CursorCodec<C> codec, C beginning, PageParser<E, C> parser) {
            this.uriFactory = Objects.requireNonNull(uriFactory, "uriFactory");
            this.codec = Objects.requireNonNull(codec, "codec");
            this.beginning = Objects.requireNonNull(beginning, "beginning");
            this.parser = Objects.requireNonNull(parser, "parser");
        }

        public Builder<E, C> client(HttpClient client) {
            this.client = Objects.requireNonNull(client, "client");
            return this;
        }

        public Builder<E, C> header(String name, String value) {
            headers.put(Objects.requireNonNull(name, "name"), Objects.requireNonNull(value, "value"));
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

        public Builder<E, C> description(String description) {
            this.description = Objects.requireNonNull(description, "description");
            return this;
        }

        public HttpApiSource<E, C> build() {
            return new HttpApiSource<>(this);
        }
    }
}
