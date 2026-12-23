package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Sends the requests of a web source with an HTTP client of your choice, such as one that signs them, gets tokens or is
 * traced. Give it to a source with {@link HttpOption#transport}. With OkHttp:
 *
 * <pre>{@code
 * HttpTransport transport = request -> {
 *     Response response = client.newCall(new Request.Builder()
 *         .url(request.uri().toString())
 *         .headers(Headers.of(request.headers()))
 *         .build()).execute();
 *     return new HttpTransport.Response(response.code(), response.headers().toMultimap(), response.body().byteStream());
 * };
 * }</pre>
 *
 * <p><b>The client must not follow redirects.</b> The source does that itself, so that what your client adds to a request
 * goes nowhere but to the source's own origin. Return the redirect, and any other status, as it is.
 *
 * <p>Return the body as it arrives instead of reading it first: an event stream may never end, and a source reads no more
 * than {@link HttpOption#maxSize}. The source closes it. The calls come from several threads at once.
 */
@Experimental
@FunctionalInterface
public interface HttpTransport {

    Response send(Request request) throws IOException, InterruptedException;

    /**
     * A {@code GET} to send.
     *
     * @param headers those of the source and of {@link HttpOption#header}
     * @param timeout how long the answer may take, with its body, or null for a stream. The source interrupts the thread
     *                after that. This ends any blocking call on the virtual threads that feeds are read on, so a client may
     *                ignore it
     */
    record Request(URI uri, Map<String, String> headers, @Nullable Duration timeout) {

        public Request {
            headers = Collections.unmodifiableMap(headers);
        }

        /** Leaves out the headers and the query, which may hold credentials. */
        @Override
        public String toString() {
            return "GET " + Http.safe(uri);
        }
    }

    /**
     * What the server answered.
     *
     * @param headers by name, in any case
     * @param body    empty if there is none
     */
    record Response(int status, Map<String, List<String>> headers, InputStream body) {

        public Response {
            Objects.requireNonNull(headers, "headers");
            Objects.requireNonNull(body, "body");
        }

        /** The first value of a header, whatever the case of its name, or null. */
        public @Nullable String header(String name) {
            return headers.entrySet().stream().filter(header -> name.equalsIgnoreCase(header.getKey()))
                .flatMap(header -> header.getValue().stream()).findFirst().orElse(null);
        }
    }
}
