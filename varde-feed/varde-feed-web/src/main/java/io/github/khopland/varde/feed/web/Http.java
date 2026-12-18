package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.jspecify.annotations.Nullable;

/**
 * What the web sources share about HTTP. The sources follow redirects themselves rather than leave it
 * to the client, which would send a source's headers, such as {@code Authorization}, to wherever it is
 * redirected: here they only go to the origin they were configured for.
 */
final class Http {

    /** How large a body may be unless set: 8 MiB. */
    static final int DEFAULT_MAX_BODY_SIZE = 8 * 1024 * 1024;
    /** How many redirects a request follows. */
    static final int MAX_REDIRECTS = 5;

    private Http() {
    }

    /** The client a source uses when it isn't given one. It leaves redirects to {@link #get}. */
    static HttpClient client(Duration connectTimeout) {
        return HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).connectTimeout(connectTimeout).build();
    }

    /**
     * Sends a GET, following redirects. {@code headers} go with it only while it stays on the origin of
     * {@code address}; once redirected to another, they are left out for good.
     *
     * @param prepare adds the headers that may go anywhere, such as {@code Accept}
     */
    static HttpResponse<InputStream> get(
        HttpClient client, URI address, Duration timeout, Map<String, String> headers, Consumer<HttpRequest.Builder> prepare
    ) throws IOException, InterruptedException {
        return get(client, address, timeout, Headers.ofStatic(headers), prepare);
    }

    /**
     * Sends a GET, following redirects, resolving any dynamic headers once for the request and sending
     * them only while staying on the origin of {@code address}.
     */
    static HttpResponse<InputStream> get(
        HttpClient client, URI address, Duration timeout, Headers headers, Consumer<HttpRequest.Builder> prepare
    ) throws IOException, InterruptedException {
        Map<String, String> resolved = headers.resolve();
        URI at = address;
        boolean trusted = true;
        for (int hops = 0; ; hops++) {
            HttpRequest.Builder request = HttpRequest.newBuilder(at).timeout(timeout).GET();
            prepare.accept(request);
            if (trusted) {
                resolved.forEach(request::header);
            }
            HttpResponse<InputStream> response = client.send(request.build(), HttpResponse.BodyHandlers.ofInputStream());
            URI target;
            try {
                target = redirect(at, response.statusCode(), response.headers(), hops);
            } catch (IOException e) {
                discard(response);
                throw e;
            }
            if (target == null) {
                return response;
            }
            discard(response);
            trusted = trusted && sameOrigin(address, target);
            at = target;
        }
    }

    /**
     * Where a response redirects to, or null if it doesn't.
     *
     * @param hops how many redirects were followed already
     * @throws IOException if it redirects to somewhere that isn't followed
     */
    static @Nullable URI redirect(URI from, int status, HttpHeaders headers, int hops) throws IOException {
        if (status != 301 && status != 302 && status != 303 && status != 307 && status != 308) {
            return null;
        }
        String location = headers.firstValue("Location").orElse("").strip();
        URI target;
        try {
            target = location.isEmpty() ? null : from.resolve(location);
        } catch (IllegalArgumentException e) {
            target = null;
        }
        if (target == null || !isHttp(target)) {
            throw new IOException("GET " + Describe.safe(from) + " answered " + status + " without an HTTP address to go to");
        }
        if ("https".equalsIgnoreCase(from.getScheme()) && "http".equalsIgnoreCase(target.getScheme())) {
            throw new IOException("GET " + Describe.safe(from) + " redirects from HTTPS to " + Describe.safe(target) + ", which isn't followed");
        }
        if (hops >= MAX_REDIRECTS) {
            throw new IOException("GET " + Describe.safe(from) + " redirects once more after " + hops + " redirects");
        }
        return target;
    }

    /** Whether it is an {@code http} or {@code https} address with a host. */
    static boolean isHttp(URI uri) {
        return uri.getHost() != null && ("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()));
    }

    /** Whether both have the same scheme, host and port. */
    static boolean sameOrigin(URI left, URI right) {
        return isHttp(left) && isHttp(right) && origin(left).equals(origin(right));
    }

    /** {@code https://example.com:443}. */
    static String origin(URI uri) {
        String scheme = String.valueOf(uri.getScheme()).toLowerCase(Locale.ROOT);
        int port = uri.getPort() >= 0 ? uri.getPort() : scheme.equals("https") ? 443 : 80;
        return scheme + "://" + String.valueOf(uri.getHost()).toLowerCase(Locale.ROOT) + ":" + port;
    }

    /** The body, at most {@code limit} bytes. */
    static byte[] body(HttpResponse<InputStream> response, int limit) throws IOException {
        try (InputStream in = response.body()) {
            byte[] bytes = in.readNBytes(limit);
            if (bytes.length == limit && in.read() >= 0) {
                throw new IOException("GET " + Describe.safe(response.uri()) + " answered with more than " + limit + " bytes");
            }
            return bytes;
        }
    }

    /** Closes a body that isn't read. */
    static void discard(HttpResponse<InputStream> response) {
        try {
            response.body().close();
        } catch (IOException e) {
            // Nothing more to do with it.
        }
    }

    /** What a response that isn't one we can read is thrown as; its body is closed. */
    static IOException failed(HttpResponse<InputStream> response) {
        discard(response);
        return new IOException("GET " + Describe.safe(response.uri()) + " answered " + response.statusCode());
    }

    /** The client given to a source, or one of its own, made when first needed and shut down when it closes. */
    static final class Client {

        private final @Nullable HttpClient given;
        private final Duration connectTimeout;
        private @Nullable HttpClient own;

        /**
         * @param headers the headers the source sends
         * @throws IllegalArgumentException if the given client would send them along when it is redirected
         */
        Client(@Nullable HttpClient given, Duration connectTimeout, Map<String, String> headers) {
            this(given, connectTimeout, Headers.ofStatic(headers));
        }

        /**
         * @param headers the static and dynamic headers the source sends
         * @throws IllegalArgumentException if the given client would send them along when it is redirected
         */
        Client(@Nullable HttpClient given, Duration connectTimeout, Headers headers) {
            if (given != null && !headers.isEmpty() && given.followRedirects() != HttpClient.Redirect.NEVER) {
                throw new IllegalArgumentException("A client that follows redirects would send the headers " + headers.describe()
                    + " to wherever it is redirected; give the source one with Redirect.NEVER, the default:"
                    + " the source follows redirects itself, without them");
            }
            this.given = given;
            this.connectTimeout = connectTimeout;
        }

        synchronized HttpClient get() {
            if (given != null) {
                return given;
            }
            HttpClient client = own;
            if (client == null) {
                client = client(connectTimeout);
                own = client;
            }
            return client;
        }

        synchronized void close() {
            if (own != null) {
                own.shutdownNow();
                own = null;
            }
        }
    }

    static void checkHeaders(Map<String, String> headers) {
        headers.forEach((name, value) -> checkHeader(name, value));
    }

    static void checkHeader(String name, String value) {
        Objects.requireNonNull(name, "header name");
        Objects.requireNonNull(value, "header value");
        if (name.isBlank() || name.indexOf('\n') >= 0 || name.indexOf('\r') >= 0
            || value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0) {
            throw new IllegalArgumentException("Not a header: '" + name + "'");
        }
    }

    /**
     * Static and dynamic per-request HTTP headers. Dynamic suppliers are invoked fresh on each
     * request so short-lived bearer tokens (OAuth2, STS, PSAT) rotate cleanly without rebuilding sources.
     */
    static final class Headers {

        static final Headers EMPTY = new Headers(Map.of(), List.of());

        private final Map<String, String> staticHeaders;
        private final List<Supplier<Map<String, String>>> dynamicSuppliers;

        private Headers(Map<String, String> staticHeaders, List<Supplier<Map<String, String>>> dynamicSuppliers) {
            this.staticHeaders = staticHeaders;
            this.dynamicSuppliers = dynamicSuppliers;
        }

        static Headers ofStatic(Map<String, String> headers) {
            return headers.isEmpty() ? EMPTY : new Headers(Map.copyOf(headers), List.of());
        }

        boolean isEmpty() {
            return staticHeaders.isEmpty() && dynamicSuppliers.isEmpty();
        }

        String describe() {
            if (dynamicSuppliers.isEmpty()) {
                return staticHeaders.keySet().toString();
            }
            if (staticHeaders.isEmpty()) {
                return "<dynamic>";
            }
            return staticHeaders.keySet() + " + <dynamic>";
        }

        Map<String, String> resolve() {
            if (dynamicSuppliers.isEmpty()) {
                return staticHeaders;
            }
            Map<String, String> merged = new LinkedHashMap<>(staticHeaders);
            for (Supplier<Map<String, String>> supplier : dynamicSuppliers) {
                Map<String, String> supplied = supplier.get();
                if (supplied != null) {
                    supplied.forEach((name, value) -> {
                        checkHeader(name, value);
                        merged.put(name, value);
                    });
                }
            }
            return merged;
        }

        static final class Builder {
            private final Map<String, String> staticHeaders = new LinkedHashMap<>();
            private final List<Supplier<Map<String, String>>> dynamicSuppliers = new ArrayList<>();

            void put(String name, String value) {
                checkHeader(name, value);
                staticHeaders.put(name, value);
            }

            void put(String name, Supplier<String> valueSupplier) {
                Objects.requireNonNull(name, "name");
                Objects.requireNonNull(valueSupplier, "value");
                if (name.isBlank() || name.indexOf('\n') >= 0 || name.indexOf('\r') >= 0) {
                    throw new IllegalArgumentException("Not a header: '" + name + "'");
                }
                dynamicSuppliers.add(() -> {
                    String value = valueSupplier.get();
                    if (value == null) {
                        return Map.of();
                    }
                    checkHeader(name, value);
                    return Map.of(name, value);
                });
            }

            void addAll(Supplier<Map<String, String>> supplier) {
                dynamicSuppliers.add(Objects.requireNonNull(supplier, "supplier"));
            }

            Headers build() {
                if (staticHeaders.isEmpty() && dynamicSuppliers.isEmpty()) {
                    return EMPTY;
                }
                return new Headers(Map.copyOf(staticHeaders), List.copyOf(dynamicSuppliers));
            }
        }
    }
}
