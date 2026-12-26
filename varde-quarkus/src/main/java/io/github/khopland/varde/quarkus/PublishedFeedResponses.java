package io.github.khopland.varde.quarkus;

import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.FeedResponse;
import io.github.khopland.varde.feed.VardeFeeds;

import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Serves one document of a {@link FeedPublication} from a Jakarta REST resource, with whatever guards your resources:
 *
 * {@snippet :
 * @GET
 * @Path("/feeds/orders.atom")
 * @RolesAllowed("orders-reader")
 * public Response orders(@Context UriInfo uri, @Context HttpHeaders headers) {
 *     return PublishedFeedResponses.respond(feeds, "/feeds/orders.atom", uri, headers);
 * }
 * }
 */
@Experimental
public final class PublishedFeedResponses {
    private PublishedFeedResponses() {}

    /**
     * Answers a request with the document served at {@code path}. The resource may have another path: the document's links are
     * made from the request's address.
     *
     * @param path as given to {@link FeedPublication#serve}
     * @throws IllegalArgumentException if no publication serves {@code path}
     */
    public static Response respond(VardeFeeds feeds, String path, UriInfo uri, HttpHeaders headers) {
        FeedResponse found = feeds.serve(path, uri.getRequestUri(), headers.getHeaderString(HttpHeaders.IF_NONE_MATCH))
            .orElseThrow(() -> new IllegalArgumentException("No published feed is served at " + path));
        Response.ResponseBuilder response = Response.status(found.status()).header(HttpHeaders.CACHE_CONTROL, "no-cache");
        if (!found.etag().isEmpty()) {
            response.header(HttpHeaders.ETAG, found.etag());
        }
        return found.status() == 304 ? response.build() : response.type(found.contentType()).entity(found.body()).build();
    }
}
