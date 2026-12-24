package io.github.khopland.varde.feed.test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * A feed in memory, for tests: each partition a list that entries are appended to, the cursor the
 * number of entries read. Partitions can be added while it is read.
 *
 * <pre>{@code
 * MemoryFeed<OrderEvent> events = MemoryFeed.of();
 * VardeFeeds feeds = VardeFeeds.of(new OrdersFeed(events)); // a FeedHandler whose source() returns events
 * Varde varde = Varde.builder(dataSource).configure(feeds).handler(new OrderEventsHandler()).build();
 * events.append(new OrderEvent("order-1", "placed"));
 * }</pre>
 *
 * @param <E> an entry
 */
@Experimental
public final class MemoryFeed<E> implements ReverseCursorSource<E, Long>, Lag<Long> {

    private final Map<String, List<E>> partitions = new ConcurrentSkipListMap<>();

    private MemoryFeed(List<String> partitions) {
        partitions.forEach(this::addPartition);
    }

    /** A feed with one partition, {@value FeedSource#SINGLE}. */
    public static <E> MemoryFeed<E> of() {
        return new MemoryFeed<>(List.of(SINGLE));
    }

    /** A feed with these partitions. */
    public static <E> MemoryFeed<E> partitioned(String... partitions) {
        if (partitions.length == 0) {
            throw new IllegalArgumentException("A feed has at least one partition");
        }
        return new MemoryFeed<>(Arrays.asList(partitions));
    }

    /** Adds a partition, read from the next keeper run on. */
    public MemoryFeed<E> addPartition(String partition) {
        partitions.putIfAbsent(partition, new CopyOnWriteArrayList<>());
        return this;
    }

    /** Appends entries to the single partition. */
    public MemoryFeed<E> append(List<? extends E> entries) {
        return appendTo(SINGLE, entries);
    }

    /** Appends an entry to the single partition. */
    public MemoryFeed<E> append(E entry) {
        return appendTo(SINGLE, List.of(entry));
    }

    /** Appends entries to a partition. */
    public MemoryFeed<E> appendTo(String partition, List<? extends E> entries) {
        List<E> list = partitions.get(partition);
        if (list == null) {
            throw new IllegalArgumentException("No partition " + partition + "; add it with addPartition first");
        }
        list.addAll(entries);
        return this;
    }

    /** Every entry of a partition, oldest first. */
    public List<E> entries(String partition) {
        return List.copyOf(partitions.getOrDefault(partition, List.of()));
    }

    @Override
    public String description() {
        return "In memory";
    }

    @Override
    public List<String> partitions() {
        return List.copyOf(partitions.keySet());
    }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.number();
    }

    @Override
    public Long beginning(String partition) {
        return 0L;
    }

    @Override
    public Long latest(String partition) {
        return (long) entries(partition).size();
    }

    @Override
    public long behind(String partition, Long cursor) {
        return Math.max(0, entries(partition).size() - cursor);
    }

    @Override
    public Page<E, Long> read(String partition, Long cursor, int max) {
        List<E> all = entries(partition);
        int from = Math.clamp(cursor, 0, all.size());
        int to = Math.min(all.size(), from + max);
        return Page.of(all.subList(from, to), (long) to, to < all.size());
    }

    @Override
    public Page<E, Long> readBackward(String partition, Long cursor, @Nullable Long stopAfter, int max) {
        List<E> all = entries(partition);
        int floor = stopAfter == null ? 0 : Math.clamp(stopAfter, 0, all.size());
        int to = Math.clamp(cursor, floor, all.size());
        int from = Math.max(floor, to - max);
        return Page.of(all.subList(from, to).reversed(), (long) from, from > floor);
    }

    @Override
    public String toString() {
        return "MemoryFeed" + partitions.keySet();
    }
}
