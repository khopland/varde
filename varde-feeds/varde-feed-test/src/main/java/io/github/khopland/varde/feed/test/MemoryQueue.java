package io.github.khopland.varde.feed.test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.IntStream;

import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Delivery;

/**
 * A queue in memory, for tests: what is received is hidden until it is acknowledged (deleted),
 * given back, or its visibility timeout passes, in real time, as SQS does. What is
 * {@linkplain #reject rejected} leaves the queue for {@link #deadLetters()}.
 *
 * <pre>{@code
 * MemoryQueue<Order> orders = MemoryQueue.of(Duration.ofSeconds(30));
 * Feeds feeds = Feeds.of(Feed.builder("orders", orders).into(ORDERS, order -> Creation.of(order.id(), order)).build());
 * orders.send(new Order("o-1"));
 * }</pre>
 *
 * @param <E> a message
 */
public final class MemoryQueue<E> implements AckSource<E, Long> {

    private record Message<E>(E entry, long visibleAt) {
    }

    private final int lanes;
    private final Duration visibility;
    private final Map<Long, Message<E>> messages = new LinkedHashMap<>();
    private final List<E> deadLetters = new ArrayList<>();
    private long sequence;

    private MemoryQueue(int lanes, Duration visibility) {
        if (lanes < 1) {
            throw new IllegalArgumentException("A queue is read on at least one lane, not " + lanes);
        }
        if (!visibility.isPositive()) {
            throw new IllegalArgumentException("The visibility timeout must be positive, not " + visibility);
        }
        this.lanes = lanes;
        this.visibility = visibility;
    }

    /** A queue read on one lane, hiding what is received for {@code visibility}. */
    public static <E> MemoryQueue<E> of(Duration visibility) {
        return new MemoryQueue<>(1, Objects.requireNonNull(visibility, "visibility"));
    }

    /** A queue read on this many lanes at once across the cluster. */
    public static <E> MemoryQueue<E> withLanes(int lanes, Duration visibility) {
        return new MemoryQueue<>(lanes, Objects.requireNonNull(visibility, "visibility"));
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
        return IntStream.range(0, lanes).mapToObj(String::valueOf).toList();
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
