package io.github.khopland.varde.feed;

import java.util.List;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Sends the events of a {@link PublishedFeed} to another system, such as a broker or a webhook.
 *
 * <p>Each sink of a feed has its own saved position, so one that is down holds back neither the
 * others nor the code that appends events.
 *
 * @param <E> event type
 */
@Experimental
@FunctionalInterface
public interface FeedSink<E> extends AutoCloseable {

    /**
     * Sends {@code events}, oldest first, and returns once the other system has them all. If this
     * throws, the same events are sent again after a backoff, until it succeeds or an operator moves
     * the position. They are also sent again if the node stops before the position is saved, so
     * delivery is at least once; {@link FeedEvent#id()} identifies repeats.
     *
     * <p>Called by one node at a time, with no database connection held.
     */
    void send(List<FeedEvent<E>> events) throws Exception;

    /** Called when the feeds start. Connect on the first {@link #send}: nodes that never send open sinks too. */
    default void open() throws Exception {}

    /** Called when the feeds stop. */
    @Override
    default void close() throws Exception {}
}
