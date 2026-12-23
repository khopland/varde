package io.github.khopland.varde.feed.web;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** How a source reads over HTTP, given to it when it is made: {@code WebFeedSource.of(address, header("Authorization", token))}. */
@Experimental
public final class HttpOption {

    final Consumer<Http> change;

    private HttpOption(Consumer<Http> change) {
        this.change = change;
    }

    /**
     * The JDK's HTTP client to use; see {@link #transport} for any other. One of the source's own unless set, which is shut down when the source closes. The source
     * follows redirects itself, so with a {@link #header} the client may not: it would send it along to other origins.
     */
    public static HttpOption client(HttpClient client) {
        Objects.requireNonNull(client, "client");
        return new HttpOption(http -> http.given = client);
    }

    /**
     * Sends the requests to the source's own origin with a client of your choice. Those to other origins, after a redirect or
     * with {@link #followOtherOrigins}, still go with {@link #client}, since yours may add credentials to all it sends.
     */
    public static HttpOption transport(HttpTransport transport) {
        Objects.requireNonNull(transport, "transport");
        HttpTransport guarded = new GuardedTransport(transport);
        return new HttpOption(http -> http.transport = guarded);
    }

    /** A header every request to the source's own origin carries, such as {@code Authorization}. Others never get it. */
    public static HttpOption header(String name, String value) {
        Http.checkHeader(name, value);
        return headers(() -> Map.of(name, value));
    }

    /** A header made for each request, such as a token that is replaced now and then. Null leaves it out. */
    public static HttpOption header(String name, Supplier<? extends @Nullable String> value) {
        Http.checkHeader(name, "");
        return headers(() -> {
            String made = value.get();
            return made == null ? Map.of() : Map.of(name, made);
        });
    }

    /** Headers made for each request. */
    public static HttpOption headers(Supplier<Map<String, String>> headers) {
        Objects.requireNonNull(headers, "headers");
        return new HttpOption(http -> http.headers.add(headers));
    }

    /**
     * How long a request may take, from connecting until its answer has been read. For an event stream, how long until the
     * answer begins. 30 seconds unless set.
     */
    public static HttpOption timeout(Duration timeout) {
        if (!timeout.isPositive()) {
            throw new IllegalArgumentException("timeout must be > 0, not " + timeout);
        }
        return new HttpOption(http -> http.timeout = timeout);
    }

    /** How many bytes a document, a response, or an event of a stream may have; a larger one fails the read. 8 MiB unless set. */
    public static HttpOption maxSize(int bytes) {
        if (bytes < 1) {
            throw new IllegalArgumentException("maxSize must be >= 1, not " + bytes);
        }
        return new HttpOption(http -> http.maxSize = bytes);
    }

    /**
     * Also follows links between a feed's documents to other origins, for a feed that keeps its archive on another host.
     * They are chosen by whoever writes the feed and fetched from this node's network, so set it only for feeds you
     * trust. The {@linkplain #header headers} aren't sent there.
     */
    public static HttpOption followOtherOrigins() {
        return new HttpOption(http -> http.followOtherOrigins = true);
    }
}
