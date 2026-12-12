package io.github.khopland.varde.feed.source;

import java.util.List;

/**
 * A feed source whose broker tracks delivery position (e.g. RabbitMQ, SQS, Pub/Sub, Service Bus).
 *
 * <p>Varde calls {@link #ack} only after the tasks created from the deliveries have committed, and
 * {@link #nack} if routing throws, the commit rolls back, or the node stops.
 *
 * @param <E> entry type
 * @param <R> broker acknowledgement receipt type
 */
public interface AckSource<E, R> extends FeedSource {

    /** Receives up to {@code max} deliveries from {@code lane}. */
    List<Delivery<E, R>> receive(String lane, int max) throws Exception;

    /** Acknowledges deliveries whose downstream Varde tasks have committed. */
    void ack(String lane, List<R> receipts) throws Exception;

    /** Releases deliveries back to the broker when routing or commit fails. */
    default void nack(String lane, List<R> receipts) throws Exception {}
}
