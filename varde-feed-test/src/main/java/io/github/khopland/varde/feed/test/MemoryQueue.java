package io.github.khopland.varde.feed.test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Delivery;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * A queue in memory, for tests: what is received is hidden until it is acknowledged (deleted),
 * given back, or its visibility timeout passes, in real time, as SQS does. What is
 * {@linkplain #reject rejected} leaves the queue for {@link #deadLetters()}.
 *
 * <pre>{@code
 * MemoryQueue<Order> orders = MemoryQueue.of(Duration.ofSeconds(30));
 * VardeFeeds feeds = VardeFeeds.of(new OrdersFeed(orders)); // a FeedHandler whose source() returns orders
 * orders.send(new Order("o-1"));
 * }</pre>
 *
 * @param <E> a message
 */
@Experimental
public final class MemoryQueue<E> implements AckSource<E, Long> {

    private record Message<E>(E entry, long visibleAt) {}

    private final List<String> lanes;
    private final Duration visibility;
    private final Map<Long, Message<E>> messages = new LinkedHashMap<>();
    private final List<E> deadLetters = new ArrayList<>();
    private long sequence;

    private MemoryQueue(int lanes, Duration visibility) {
        if (!visibility.isPositive()) {
            throw new IllegalArgumentException("The visibility timeout must be positive, not " + visibility);
        }
        this.lanes = AckSource.lanes(lanes);
        this.visibility = visibility;
    }

    /** A queue read on one lane, hiding what is received for {@code visibility}. */
    public static <E> MemoryQueue<E> of(Duration visibility) {
        return withLanes(1, visibility);
    }

    /** A queue read on this many lanes at once across the cluster. */
    public static <E> MemoryQueue<E> withLanes(int lanes, Duration visibility) {
        return new MemoryQueue<>(lanes, visibility);
    }

    /** Sends a message. */
    public synchronized MemoryQueue<E> send(E entry) {
        messages.put(sequence++, new Message<>(Objects.requireNonNull(entry, "entry"), 0));
        return this;
    }

    /** Sends messages, in order. */
    public MemoryQueue<E> sendAll(List<? extends E> entries) {
        entries.forEach(this::send);
        return this;
    }

    /** How many messages are in the queue, received or not, until they are acknowledged. */
    public synchronized int size() {
        return messages.size();
    }

    @Override
    public String description() {
        return "In-memory queue";
    }

    @Override
    public List<String> partitions() {
        return lanes;
    }

    @Override
    public synchronized List<Delivery<E, Long>> receive(String lane, int max) {
        long now = System.currentTimeMillis();
        List<Delivery<E, Long>> received = new ArrayList<>();
        for (Map.Entry<Long, Message<E>> message : messages.entrySet()) {
            if (received.size() == max) {
                break;
            }
            if (message.getValue().visibleAt() <= now) {
                message.setValue(new Message<>(message.getValue().entry(), now + visibility.toMillis()));
                received.add(Delivery.of(message.getValue().entry(), message.getKey()));
            }
        }
        return received;
    }

    @Override
    public synchronized void ack(String lane, List<Long> receipts) {
        receipts.forEach(messages::remove);
    }

    @Override
    public synchronized void nack(String lane, List<Long> receipts) {
        receipts.forEach(receipt -> messages.computeIfPresent(receipt, (key, message) -> new Message<>(message.entry(), 0)));
    }

    /** Moves the messages to {@link #deadLetters()}, as a broker's dead-lettering would. */
    @Override
    public synchronized void reject(String lane, List<Long> receipts) {
        for (Long receipt : receipts) {
            Message<E> message = messages.remove(receipt);
            if (message != null) {
                deadLetters.add(message.entry());
            }
        }
    }

    /** The messages rejected so far, in the order they were rejected. */
    public synchronized List<E> deadLetters() {
        return List.copyOf(deadLetters);
    }

    @Override
    public String toString() {
        return "MemoryQueue[" + size() + " messages]";
    }
}
