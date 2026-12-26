package io.github.khopland.varde.quarkus;

import java.net.URI;
import java.util.Objects;

import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.FeedResponse;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.quarkus.runtime.Paths;

import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpHeaders;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Serves the documents of {@link FeedPublication}s over HTTP. Nothing is served until the application does so, since only it
 * knows who may read them:
 *
 * {@snippet :
 * void routes(@Observes Router router, VardeFeeds feeds) {
 *     PublishedFeedRoutes.mount(router, feeds);
 * }
 * }
 *
 * <p>That checks nothing itself. Cover the paths in {@code quarkus.http.auth.permission.*}, or serve a document from a
 * resource of your own with {@link PublishedFeedResponses}.
 */
@Experimental
public final class PublishedFeedRoutes {
    private PublishedFeedRoutes() {}

    /** Answers {@code GET} and {@code HEAD} requests for every document, at the paths given to {@link FeedPublication#serve}. */
    public static void mount(Router router, VardeFeeds feeds) {
        Objects.requireNonNull(feeds, "feeds");
        // Looks paths up per request, since publications are registered after the routes are made
        router.route().method(HttpMethod.GET).method(HttpMethod.HEAD).handler(request -> {
            String path = Paths.below(request);
            if (!feeds.serves(path)) {
                request.next();
                return;
            }
            URI address = URI.create(request.request().absoluteURI());
            String known = request.request().getHeader(HttpHeaders.IF_NONE_MATCH);
            request.vertx().executeBlocking(() -> feeds.serve(path, address, known), false)
                .onSuccess(found -> found.ifPresentOrElse(response -> answer(request, response), request::next))
                .onFailure(request::fail);
        });
    }

    private static void answer(RoutingContext request, FeedResponse found) {
        // may be kept, but is checked with its ETag each time
        HttpServerResponse response = request.response().setStatusCode(found.status()).putHeader(HttpHeaders.CACHE_CONTROL, "no-cache");
        if (!found.etag().isEmpty()) {
            response.putHeader(HttpHeaders.ETAG, found.etag());
        }
        if (found.status() == 304) {
            response.end();
            return;
        }
        response.putHeader(HttpHeaders.CONTENT_TYPE, found.contentType());
        if (request.request().method().equals(HttpMethod.HEAD)) {
            response.putHeader(HttpHeaders.CONTENT_LENGTH, String.valueOf(found.body().length)).end();
        } else {
            response.end(Buffer.buffer(found.body()));
        }
    }
}
