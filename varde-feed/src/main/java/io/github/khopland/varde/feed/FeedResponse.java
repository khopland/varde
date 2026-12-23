package io.github.khopland.varde.feed;

import java.util.Objects;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * The answer to a request for a served feed document, for an HTTP server to send.
 *
 * @param status      {@code 200}, {@code 304} if the client has this version already, or {@code 400}
 * @param contentType {@code Content-Type} of {@code body}
 * @param etag        {@code ETag}, with its quotes; empty for a {@code 400}
 * @param body        empty for a {@code 304}
 */
@Experimental
@SuppressWarnings("ArrayRecordComponent")
public record FeedResponse(int status, String contentType, String etag, byte[] body) {

    public FeedResponse {
        Objects.requireNonNull(contentType, "contentType");
        Objects.requireNonNull(etag, "etag");
        Objects.requireNonNull(body, "body");
    }
}
