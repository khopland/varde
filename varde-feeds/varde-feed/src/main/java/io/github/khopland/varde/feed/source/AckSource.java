package io.github.khopland.varde.feed.source;

import java.util.List;

/**
 * A feed source whose broker tracks delivery position (e.g. RabbitMQ, SQS, Pub/Sub, Service Bus).
 *
 * <p>Varde calls {@link #ack} only after the tasks created from the deliveries have committed,
 * {@link #nack} if the commit rolls back or the node stops, and {@link #reject} for a delivery
 * whose filter or route throws (in-memory code that would throw again on every redelivery).
 *
 * @param <E> entry type
 * @param <R> broker acknowledgement receipt type
 */
public interface AckSource<E, R> extends FeedSource {

    /** Receives up to {@code max} deliveries from {@code lane}. */
    List<Delivery<E, R>> receive(String lane, int max) throws Exception;

    /** Acknowledges deliveries whose downstream Varde tasks have committed. */
    void ack(String lane, List<R> receipts) throws Exception;

    /** Releases deliveries back to the broker when the commit fails. */
    default void nack(String lane, List<R> receipts) throws Exception {}

    /**
     * Gives up on deliveries Varde can't route, so they don't block the lane: a broker with
     * dead-lettering should send them there rather than redeliver them at once. Defaults to
     * {@link #nack}.
     */
    default void reject(String lane, List<R> receipts) throws Exception {
        nack(lane, receipts);
    }
}
