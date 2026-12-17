package io.github.khopland.varde.spring;

import java.util.Optional;

import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.FeedResponse;
import io.github.khopland.varde.feed.VardeFeeds;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;

/**
 * Serves the documents of {@link FeedPublication}s at their paths when the application uses Spring MVC.
 * The application's own security applies to them.
 */
@AutoConfiguration(after = VardeFeedAutoConfiguration.class)
@ConditionalOnClass({VardeFeeds.class, RouterFunction.class})
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnBean(VardeFeeds.class)
public class VardeFeedServingAutoConfiguration {

    /** Looks paths up per request, since publications are registered after Spring MVC collects its routes. */
    @Bean
    @ConditionalOnMissingBean(name = "vardePublishedFeedRoutes")
    public RouterFunction<ServerResponse> vardePublishedFeedRoutes(VardeFeeds feeds) {
        return request -> isRead(request.method()) && feeds.serves(request.path())
            ? Optional.of(found -> serve(feeds, found))
            : Optional.empty();
    }

    private static boolean isRead(HttpMethod method) {
        return method.equals(HttpMethod.GET) || method.equals(HttpMethod.HEAD);
    }

    private static ServerResponse serve(VardeFeeds feeds, ServerRequest request) {
        FeedResponse response = feeds
            .serve(request.path(), request.uri(), request.headers().firstHeader(HttpHeaders.IF_NONE_MATCH))
            .orElseThrow();
        ServerResponse.BodyBuilder builder = ServerResponse.status(response.status())
            .header(HttpHeaders.CACHE_CONTROL, "no-cache"); // may be kept, but is checked with its ETag each time
        if (!response.etag().isEmpty()) {
            builder.eTag(response.etag());
        }
        if (response.status() == 304) {
            return builder.build();
        }
        return builder.header(HttpHeaders.CONTENT_TYPE, response.contentType()).body(response.body());
    }
}
