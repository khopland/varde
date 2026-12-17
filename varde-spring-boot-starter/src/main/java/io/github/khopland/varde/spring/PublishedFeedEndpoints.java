package io.github.khopland.varde.spring;

import java.util.Objects;
import java.util.Optional;

import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.FeedResponse;
import io.github.khopland.varde.feed.VardeFeeds;

import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.RequestEntity;
import org.springframework.http.ResponseEntity;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;

/**
 * Exposes the documents of {@link FeedPublication}s over HTTP. Nothing is exposed until the application
 * does so, since only it knows who may read them.
 *
 * <p>All of them, at the paths given to {@link FeedPublication.Builder#serve}:
 * <pre>{@code
 * @Bean
 * RouterFunction<ServerResponse> feedRoutes(VardeFeeds feeds) {
 *     return PublishedFeedEndpoints.routes(feeds).filter((request, next) ->
 *         mayRead(request) ? next.handle(request) : ServerResponse.status(HttpStatus.FORBIDDEN).build());
 * }
 * }</pre>
 *
 * <p>One of them, from a controller, with whatever guards your controllers:
 * <pre>{@code
 * @GetMapping("/feeds/orders.atom")
 * @PreAuthorize("hasAuthority('orders:read')")
 * ResponseEntity<byte[]> orders(RequestEntity<?> request) {
 *     return PublishedFeedEndpoints.respond(feeds, "/feeds/orders.atom", request);
 * }
 * }</pre>
 */
public final class PublishedFeedEndpoints {

    private PublishedFeedEndpoints() {}

    /**
     * Routes {@code GET} and {@code HEAD} requests for every served document, for Spring MVC. Spring tries
     * them before controllers. They check nothing themselves: add a
     * {@linkplain RouterFunction#filter filter}, or cover their paths in the application's security.
     */
    public static RouterFunction<ServerResponse> routes(VardeFeeds feeds) {
        Objects.requireNonNull(feeds, "feeds");
        // Looks paths up per request, since publications are registered after Spring MVC collects its routes
        return request -> isRead(request.method()) && feeds.serves(request.path())
            ? Optional.of(found -> answer(feeds, found))
            : Optional.empty();
    }

    /**
     * Answers a controller's request with the document served at {@code path}. The controller may be mapped
     * to another path: the document's links are made from the request's address.
     *
     * @param path as given to {@link FeedPublication.Builder#serve}
     * @throws IllegalArgumentException if no publication serves {@code path}
     */
    public static ResponseEntity<byte[]> respond(VardeFeeds feeds, String path, RequestEntity<?> request) {
        FeedResponse response = feeds
            .serve(path, request.getUrl(), request.getHeaders().getFirst(HttpHeaders.IF_NONE_MATCH))
            .orElseThrow(() -> new IllegalArgumentException("No published feed is served at " + path));
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(response.status())
            .cacheControl(CacheControl.noCache()); // may be kept, but is checked with its ETag each time
        if (!response.etag().isEmpty()) {
            builder.eTag(response.etag());
        }
        return response.status() == 304
            ? builder.build()
            : builder.header(HttpHeaders.CONTENT_TYPE, response.contentType()).body(response.body());
    }

    private static boolean isRead(HttpMethod method) {
        return method.equals(HttpMethod.GET) || method.equals(HttpMethod.HEAD);
    }

    private static ServerResponse answer(VardeFeeds feeds, ServerRequest request) {
        ResponseEntity<byte[]> response = respond(feeds, request.path(),
            RequestEntity.method(request.method(), request.uri()).headers(request.headers().asHttpHeaders()).build());
        ServerResponse.BodyBuilder builder = ServerResponse.status(response.getStatusCode())
            .headers(headers -> headers.putAll(response.getHeaders()));
        byte[] body = response.getBody();
        return body == null ? builder.build() : builder.body(body);
    }
}
