package io.github.khopland.varde.feed.test;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.LiveSource;

/**
 * Publish and subscribe in memory, for tests of a feed read through a
 * {@link io.github.khopland.varde.feed.source.LiveBridge}: a message published goes to whoever
 * is subscribed to its partition then, and to no one else, as Redis Pub/Sub does. Share one
 * between the engines of a test, each with a bridge of its own, as nodes share a broker.
 *
 * <pre>{@code
 * MemoryPubSub<String> prices = MemoryPubSub.of("eu", "us");
 * Feeds feeds = Feeds.of(Feed.builder("prices", LiveBridge.builder(prices).build())
 *     .into(PRICES, price -> Creation.of("prices", price)).build());
 * prices.publish("eu", "42");
 * }</pre>
 *
 * @param <E> a message
 */
public final class MemoryPubSub<E> implements LiveSource<E> {

    private final List<String> partitions;
    private final Map<String, List<Consumer<? super E>>> subscribers = new ConcurrentHashMap<>();

    private MemoryPubSub(List<String> partitions) {
        if (partitions.isEmpty()) {
            throw new IllegalArgumentException("Messages are published to at least one partition");
        }
        this.partitions = List.copyOf(partitions);
    }

    /** One partition, {@value FeedSource#SINGLE}. */
    public static <E> MemoryPubSub<E> of() {
        return new MemoryPubSub<>(List.of(FeedSource.SINGLE));
    }

    /** These partitions. */
    public static <E> MemoryPubSub<E> of(String... partitions) {
        return new MemoryPubSub<>(List.of(partitions));
    }

    @Override
    public String description() {
        return "In-memory pub/sub";
    }

    @Override
    public List<String> partitions() {
        return partitions;
    }

    @Override
    public AutoCloseable subscribe(String partition, Consumer<? super E> sink) {
        Objects.requireNonNull(sink, "sink");
        List<Consumer<? super E>> listening = subscribers.computeIfAbsent(partition, _ -> new CopyOnWriteArrayList<>());
        listening.add(sink);
        return () -> listening.remove(sink);
    }

    /** Hands a message to whoever is subscribed to the partition now; says how many were. */
    public int publish(String partition, E message) {
        Objects.requireNonNull(message, "message");
        List<Consumer<? super E>> listening = subscribers.getOrDefault(partition, List.of());
        listening.forEach(sink -> sink.accept(message));
        return listening.size();
    }

    /** Hands a message to the partition {@value FeedSource#SINGLE}. */
    public int publish(E message) {
        return publish(FeedSource.SINGLE, message);
    }

    /** How many are subscribed to the partition now. */
    public int subscribers(String partition) {
        return subscribers.getOrDefault(partition, List.of()).size();
    }

    @Override
    public String toString() {
        return "MemoryPubSub" + partitions;
    }
}
