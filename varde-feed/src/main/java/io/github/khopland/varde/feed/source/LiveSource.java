package io.github.khopland.varde.feed.source;

import java.util.function.Consumer;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * A push-only feed source with no durable position (e.g. Redis Pub/Sub, core NATS, WebSockets).
 * Wrap in a {@link LiveBridge} to read it through {@code varde-feed}.
 */
@Experimental
@FunctionalInterface
public interface LiveSource<E> extends FeedSource {

    AutoCloseable subscribe(String partition, Consumer<? super E> sink) throws Exception;
}
