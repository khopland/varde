package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

import org.jspecify.annotations.Nullable;

/** What the web sources share about HTTP. */
final class Http {

    private Http() {
    }

    /** The client a source uses when it isn't given one: redirects followed, as a browser would. */
    static HttpClient client(Duration connectTimeout) {
        return HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL).connectTimeout(connectTimeout).build();
    }

    /** The body, at most {@code limit} bytes. */
    static byte[] body(HttpResponse<InputStream> response, int limit) throws IOException {
        try (InputStream in = response.body()) {
            byte[] bytes = in.readNBytes(limit + 1);
            if (bytes.length > limit) {
                throw new IOException(response.request().method() + " " + response.uri() + " answered with more than " + limit + " bytes");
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
        return new IOException(response.request().method() + " " + response.uri() + " answered " + response.statusCode());
    }

    /** The client given to a source, or one of its own, made when first needed and shut down when it closes. */
    static final class Client {

        private final @Nullable HttpClient given;
        private final Duration connectTimeout;
        private @Nullable HttpClient own;

        Client(@Nullable HttpClient given, Duration connectTimeout) {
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
