package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;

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
        URI at = address;
        boolean trusted = true;
        for (int hops = 0; ; hops++) {
            HttpRequest.Builder request = HttpRequest.newBuilder(at).timeout(timeout).GET();
            prepare.accept(request);
            if (trusted) {
                headers.forEach(request::header);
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
            if (given != null && !headers.isEmpty() && given.followRedirects() != HttpClient.Redirect.NEVER) {
                throw new IllegalArgumentException("A client that follows redirects would send the headers " + headers.keySet()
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
        headers.forEach((name, value) -> {
            if (name.isBlank() || value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0) {
                throw new IllegalArgumentException("Not a header: '" + name + "'");
            }
        });
    }
}
