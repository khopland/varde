package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.IntFunction;
import java.util.function.Supplier;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The requests of one source. It follows redirects itself rather than leave it to the client, which would send the
 * source's headers, such as {@code Authorization}, to wherever it is redirected: here they only go to the source's own origin.
 */
final class Http {

    /** How many redirects a request follows. */
    static final int MAX_REDIRECTS = 5;
    private static final int DOCUMENTS_KEPT = 64;
    private static final Logger log = LoggerFactory.getLogger(Http.class);

    private record Cached(@Nullable String etag, @Nullable String lastModified, Object document) {}

    /** What the last request answered, and its address, after redirects. */
    record Answer(URI uri, HttpTransport.Response response) {

        int status() {
            return response.status();
        }

        @Nullable String header(String name) {
            return response.header(name);
        }

        InputStream body() {
            return response.body();
        }
    }

    @FunctionalInterface
    interface Parser<T> {
        T parse(byte[] body, URI address) throws Exception;
    }

    @FunctionalInterface
    interface Reader<T> {
        T read(Answer answer) throws Exception;
    }

    /** An answer larger than its limit. */
    private static final class TooLargeException extends IOException {
        TooLargeException(String message) {
            super(message);
        }
    }

    final List<Supplier<Map<String, String>>> headers = new ArrayList<>();
    Duration timeout = Duration.ofSeconds(30);
    int maxSize = 8 * 1024 * 1024;
    boolean followOtherOrigins;
    @Nullable HttpClient given;
    @Nullable HttpTransport transport;
    private @Nullable HttpClient own;
    private final HttpTransport usual = new GuardedTransport(this::send);
    private final Map<URI, Cached> documents = new ConcurrentHashMap<>();
    private final Set<String> warned = ConcurrentHashMap.newKeySet();

    Http(HttpOption... options) {
        for (HttpOption option : options) {
            option.change.accept(this);
        }
        if (given != null && !headers.isEmpty() && given.followRedirects() != HttpClient.Redirect.NEVER) {
            throw new IllegalArgumentException("A client that follows redirects would send the source's headers to wherever it is"
                + " redirected; give the source one with Redirect.NEVER, the default: the source follows redirects itself, without them");
        }
    }

    private synchronized HttpClient client() {
        if (given != null) {
            return given;
        }
        if (own == null) {
            own = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).connectTimeout(timeout).build();
        }
        return own;
    }

    synchronized void close() {
        documents.clear();
        if (own != null) {
            own.shutdownNow();
            own = null;
        }
    }

    /**
     * Sends a GET, following redirects. The source's headers go with it, and its {@link HttpTransport} sends it, only while
     * it stays on the origin of {@code source}; once it has been elsewhere, they are left out for good.
     *
     * @param sent  headers that may go anywhere
     * @param timed whether the request times out, unless its whole answer has been read by then
     */
    Answer get(URI source, URI address, Map<String, String> sent, boolean timed) throws IOException, InterruptedException {
        Map<String, String> all = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        all.putAll(sent);
        headers.forEach(supplier -> all.putAll(supplier.get()));
        all.forEach(Http::checkHeader);
        URI at = address;
        boolean trusted = sameOrigin(source, address);
        for (int hops = 0; ; hops++) {
            HttpTransport by = trusted && transport != null ? transport : usual;
            HttpTransport.Response response = by.send(new HttpTransport.Request(at, trusted ? all : sent, timed ? timeout : null));
            int status = response.status();
            if (status != 301 && status != 302 && status != 303 && status != 307 && status != 308) {
                return new Answer(at, response);
            }
            response.body().close();
            at = redirect(at, status, response.header("Location"), hops);
            trusted = trusted && sameOrigin(source, at);
        }
    }

    Answer get(URI address, Map<String, String> sent) throws IOException, InterruptedException {
        return get(address, address, sent, true);
    }

    private HttpTransport.Response send(HttpTransport.Request request) throws IOException, InterruptedException {
        HttpRequest.Builder builder = HttpRequest.newBuilder(request.uri()).GET();
        request.headers().forEach(builder::header);
        if (request.timeout() != null) {
            builder.timeout(request.timeout());
        }
        HttpResponse<InputStream> response = client().send(builder.build(), HttpResponse.BodyHandlers.ofInputStream());
        return new HttpTransport.Response(response.statusCode(), response.headers().map(), response.body());
    }

    /**
     * Where a response redirects to.
     *
     * @param hops how many redirects were followed already
     * @throws IOException if that isn't followed
     */
    static URI redirect(URI from, int status, @Nullable String location, int hops) throws IOException {
        URI target = resolve(from, location);
        String request = "GET " + safe(from);
        if (target == null || !isHttp(target)) {
            throw new IOException(request + " answered " + status + " without an HTTP address to go to");
        }
        if ("https".equalsIgnoreCase(from.getScheme()) && "http".equalsIgnoreCase(target.getScheme())) {
            throw new IOException(request + " redirects from HTTPS to " + safe(target) + ", which isn't followed");
        }
        if (hops >= MAX_REDIRECTS) {
            throw new IOException(request + " redirects once more after " + hops + " redirects");
        }
        return target;
    }

    /** The body of a response that must have one of these statuses. */
    byte[] body(Answer answer, int limit, int... statuses) throws IOException {
        try (InputStream in = answer.body()) {
            for (int status : statuses) {
                if (answer.status() == status) {
                    byte[] bytes = in.readNBytes(limit);
                    if (bytes.length == limit && in.read() >= 0) {
                        throw new TooLargeException("GET " + safe(answer.uri()) + " answered with more than " + limit + " bytes");
                    }
                    return bytes;
                }
            }
            throw new IOException("GET " + safe(answer.uri()) + " answered " + answer.status());
        }
    }

    /** Gets a page of up to {@code max} entries as JSON, or of half as many, and so on, while the answer is too large. */
    <T> T page(IntFunction<URI> addresses, int max, Reader<T> reader) throws Exception {
        for (int size = max; ; size /= 2) {
            URI address = addresses.apply(size);
            try {
                return reader.read(get(address, Map.of("Accept", "application/json")));
            } catch (TooLargeException e) {
                if (size <= 1 || addresses.apply(size / 2).equals(address)) {
                    throw e;
                }
            }
        }
    }

    /** A document of the feed at {@code source}, asked for again only if it has changed. */
    @SuppressWarnings("unchecked")
    <T> T document(URI source, URI address, String accept, Parser<T> parser) throws Exception {
        Cached cached = documents.get(address);
        Map<String, String> sent = new LinkedHashMap<>(Map.of("Accept", accept));
        if (cached != null && cached.etag() != null) {
            sent.put("If-None-Match", cached.etag());
        }
        if (cached != null && cached.lastModified() != null) {
            sent.put("If-Modified-Since", cached.lastModified());
        }
        Answer answer = get(source, address, sent, true);
        if (cached != null && answer.status() == 304) {
            answer.body().close();
            return (T) cached.document();
        }
        T document = parser.parse(body(answer, maxSize, 200, 203), answer.uri());
        Cached latest = new Cached(answer.header("ETag"), answer.header("Last-Modified"), document);
        if (latest.etag() != null || latest.lastModified() != null) {
            if (documents.size() >= DOCUMENTS_KEPT) {
                documents.clear();
            }
            documents.put(address, latest);
        } else {
            documents.remove(address);
        }
        return document;
    }

    /** A link of a document of the feed at {@code source}, or null if it isn't one to follow. */
    @Nullable URI link(URI source, URI document, @Nullable URI link) {
        if (link == null || (isHttp(link) && (followOtherOrigins || sameOrigin(link, source) || sameOrigin(link, document)))) {
            return link;
        }
        warnOnce("Feed " + safe(source) + " links to " + (isHttp(link) ? origin(link) + ", another origin; see followOtherOrigins()"
            : link.getScheme() + ", which isn't HTTP") + ", so older items there aren't read");
        return null;
    }

    void warnOnce(String warning) {
        if (warned.size() < 1_000 && warned.add(warning)) {
            log.warn(warning);
        }
    }

    // -------------------------------------------------------------------------
    // Addresses and headers
    // -------------------------------------------------------------------------

    /** A link resolved against the address it was found at, or null if there is none or it isn't an address. */
    static @Nullable URI resolve(URI address, @Nullable String link) {
        try {
            return link == null || link.isBlank() ? null : address.resolve(link.strip());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /** Whether it is an {@code http} or {@code https} address with a host. */
    static boolean isHttp(URI uri) {
        return uri.getHost() != null && ("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()));
    }

    /** Whether both have the same scheme, host and port. */
    static boolean sameOrigin(URI left, URI right) {
        return isHttp(left) && isHttp(right) && origin(left).equals(origin(right));
    }

    private static String origin(URI uri) {
        String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
        int port = uri.getPort() >= 0 ? uri.getPort() : scheme.equals("https") ? 443 : 80;
        return scheme + "://" + uri.getHost().toLowerCase(Locale.ROOT) + ":" + port;
    }

    /** The address without user info, query or fragment, which may hold credentials. */
    static String safe(URI uri) {
        String port = uri.getPort() >= 0 ? ":" + uri.getPort() : "";
        return uri.getScheme() + "://" + uri.getHost() + port + uri.getRawPath();
    }

    static void checkHeader(String name, String value) {
        if (name.isBlank() || (name + value).chars().anyMatch(c -> c == '\n' || c == '\r')) {
            throw new IllegalArgumentException("Not a header: '" + name + "'");
        }
    }
}
