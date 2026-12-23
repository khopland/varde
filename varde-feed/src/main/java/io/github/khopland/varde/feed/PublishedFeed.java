package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.util.Collection;
import java.util.function.Function;

import io.github.khopland.varde.Task;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * A feed this application publishes. Declare an interface for it, and take that interface where you
 * append events:
 *
 * <pre>{@code
 * public interface OrderEvents extends PublishedFeed<OrderEvent> {}
 *
 * class PayOrderHandler implements TopicHandler<PayOrder> {
 *     private final OrderEvents orderEvents; // injected, or from feeds.publisher(OrderEvents.class)
 *
 *     public Decision handle(Task<PayOrder> task) {
 *         orderEvents.append("order-42", new OrderEvent(...));
 *         return Decision.success();
 *     }
 * }
 * }</pre>
 *
 * <p>Varde implements the interface: the Spring Boot starter makes a bean of it, and
 * {@link VardeFeeds#publisher} returns it elsewhere. Where the events go is configured once, in a
 * {@link FeedPublication}: pushed to {@linkplain FeedSink sinks} such as a Kafka topic, served as
 * {@linkplain FeedFormat documents} such as Atom, or both.
 *
 * <p>The interface may have default methods of its own, such as {@code paid(Order order)}, that call
 * {@link #append}. In a test, a lambda that collects the events can stand in for it.
 *
 * <p>The name comes from {@link io.github.khopland.varde.VardeName @VardeName} or, without one, from
 * the interface's name in kebab case ({@code order-events}).
 *
 * @param <E> event type, encoded with the engine's payload codecs
 */
@Experimental
public interface PublishedFeed<E> {

    /**
     * Appends {@code event}.
     *
     * <ul>
     *   <li>In a task's handler, the event is appended when the task succeeds, in the transaction that
     *       completes it. A task that retries or fails appends nothing. A task of another {@code Varde}
     *       instance than this feed's doesn't count.</li>
     *   <li>In a transaction the engine joins, such as Spring's {@code @Transactional}, it commits with it.</li>
     *   <li>Anywhere else, it is appended at once. That includes threads the handler starts itself,
     *       where the task isn't known; use {@link #from(Task)} there.</li>
     * </ul>
     *
     * <p>In a workflow, a {@link FeedHandler} and a {@code task.onCommit} hook this throws, since the event
     * would be repeated or lost; use {@link #on(Connection)} there. A {@code BatchTopicHandler} has no
     * current task; use {@link #from(Task)}.
     *
     * @param key what the event is about, such as an order id, or null. Kafka keeps events with the same
     *            key in order.
     */
    void append(@Nullable String key, E event);

    /** Appends events in this order, as {@link #append} does one, but with one statement for all of them. */
    default void appendAll(Collection<? extends E> events, Function<? super E, ? extends @Nullable String> key) {
        events.forEach(event -> append(key.apply(event), event));
    }

    /** This feed, appending on {@code connection}, in its transaction, which the caller commits. */
    default PublishedFeed<E> on(Connection connection) {
        return this;
    }

    /** This feed, appending when {@code task} succeeds, in the transaction that completes it. */
    default PublishedFeed<E> from(Task<?> task) {
        return this;
    }
}
