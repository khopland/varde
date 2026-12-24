package io.github.khopland.varde.feed.source;

import java.util.List;
import java.util.function.Function;
import java.util.stream.IntStream;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * A feed source whose broker tracks delivery position (e.g. RabbitMQ, SQS, Pub/Sub, Service Bus).
 *
 * <p>Varde calls {@link #ack} only after the tasks created from the deliveries have committed, and
 * {@link #nack} to give deliveries back: the commit rolled back, the node stops, or the lane halted
 * on a delivery it can't take. {@link #reject} gives up on such a delivery, under
 * {@link io.github.khopland.varde.feed.PoisonPolicy#DEAD_LETTER} or an operator's
 * {@code skipFailing}. A message the source can't decode is returned as
 * {@link Delivery#undecodable}, never thrown or dropped.
 *
 * @param <E> entry type
 * @param <R> broker acknowledgement receipt type
 */
@Experimental
public interface AckSource<E, R> extends FeedSource {

    /** The names of this many lanes, for {@link #partitions}. */
    static List<String> lanes(int lanes) {
        if (lanes < 1) {
            throw new IllegalArgumentException("A queue is read on at least one lane, not " + lanes);
        }
        return IntStream.range(0, lanes).mapToObj(String::valueOf).toList();
    }

    /** Receives up to {@code max} deliveries from {@code lane}. */
    List<Delivery<E, R>> receive(String lane, int max) throws Exception;

    /** Acknowledges deliveries whose downstream Varde tasks have committed. */
    void ack(String lane, List<R> receipts) throws Exception;

    /** Gives deliveries back to the broker, to be delivered again. */
    default void nack(String lane, List<R> receipts) throws Exception {}

    /**
     * Gives up on deliveries Varde can't route, so they don't block the lane: a broker with
     * dead-lettering should send them there rather than redeliver them at once. Defaults to
     * {@link #nack}.
     */
    default void reject(String lane, List<R> receipts) throws Exception {
        nack(lane, receipts);
    }

    /**
     * Returns a view of this source whose received entries are transformed by {@code mapper}.
     * Mapping failures become {@link Delivery#undecodable} so the feed's poison policy handles them.
     */
    default <T> AckSource<T, R> map(Function<? super E, ? extends T> mapper) {
        return new MappedSources.Acks<>(this, mapper);
    }
}
