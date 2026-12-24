package io.github.khopland.varde.feed.source;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link CursorSource} whose partitions come and go while it runs, each read from a source of its own. It asks which
 * there are when the feed starts, every {@code keeperInterval}, and when the feed is told to
 * {@link io.github.khopland.varde.feed.FeedClient#pollNow() poll now}.
 *
 * @param <E> entry type
 * @param <C> cursor type of every partition
 */
@Experimental
public final class PartitionedSource<E, C> implements ReverseCursorSource<E, C>, Bounded<E, C>, TimeSeekable<C>, Lag<C> {

    private static final Logger log = LoggerFactory.getLogger(PartitionedSource.class);

    /** The source of a partition, closed once the partition is gone and nothing reads it any more. */
    private static final class Child<E, C> {
        private final CursorSource<E, C> source;
        private String partition = SINGLE;
        /** The reads that use it, and one for being active. */
        private int users = 1;

        Child(CursorSource<E, C> source) {
            this.source = source;
        }

        synchronized void enter() {
            users++;
        }

        void leave() {
            synchronized (this) {
                if (--users > 0) {
                    return;
                }
            }
            try {
                source.close();
            } catch (Exception e) {
                log.warn("Failed to close {}", source.description(), e);
            }
        }
    }

    private final Supplier<Set<String>> partitions;
    private final CursorCodec<C> codec;
    private final Function<String, CursorSource<E, C>> sources;
    private Map<String, Child<E, C>> active = Map.of();

    private PartitionedSource(
        Supplier<Set<String>> partitions, CursorCodec<C> codec, Function<String, CursorSource<E, C>> sources
    ) {
        this.partitions = Objects.requireNonNull(partitions, "partitions");
        this.codec = Objects.requireNonNull(codec, "codec");
        this.sources = Objects.requireNonNull(sources, "sources");
    }

    /**
     * @param partitions the partitions there are now
     * @param codec      the cursors of every partition's source
     * @param sources    makes the source of a partition, which has a single partition itself
     */
    public static <E, C> PartitionedSource<E, C> of(
        Supplier<Set<String>> partitions, CursorCodec<C> codec, Function<String, CursorSource<E, C>> sources
    ) {
        return new PartitionedSource<>(partitions, codec, sources);
    }

    /** Opens the sources of new partitions and closes those of partitions that are gone, or fails and changes nothing. */
    @Override
    public synchronized List<String> partitions() throws Exception {
        Map<String, Child<E, C>> next = new LinkedHashMap<>();
        try {
            for (String partition : partitions.get()) {
                Child<E, C> child = active.get(partition);
                if (child == null) {
                    child = new Child<>(sources.apply(partition));
                    next.put(partition, child);
                    child.source.open();
                    List<String> own = child.source.partitions();
                    if (own.size() != 1) {
                        throw new IllegalStateException("The source of partition '" + partition + "' has " + own.size()
                            + " partitions, not one: " + own);
                    }
                    child.partition = own.getFirst();
                }
                next.put(partition, child);
            }
        } catch (Exception | Error e) {
            next.values().removeAll(active.values());
            next.values().forEach(Child::leave);
            throw e;
        }
        List<Child<E, C>> gone = active.entrySet().stream().filter(e -> !next.containsKey(e.getKey())).map(Map.Entry::getValue).toList();
        active = next;
        gone.forEach(Child::leave);
        return List.copyOf(next.keySet());
    }

    /** Whether {@code partition} was there when last asked. */
    public synchronized boolean isActive(String partition) {
        return active.containsKey(partition);
    }

    @Override
    public synchronized void close() {
        active.values().forEach(Child::leave);
        active = Map.of();
    }

    @Override
    public CursorCodec<C> cursors() {
        return codec;
    }

    /** What the sources of the partitions there are now all have. Before there are any, it is taken that they will. */
    @Override
    public synchronized boolean supports(Class<?> capability) {
        return capability.isInstance(this) && active.values().stream().allMatch(child -> child.source.supports(capability));
    }

    @FunctionalInterface
    private interface Call<S, T> {
        T on(S source, String partition) throws Exception;
    }

    /** Calls the partition's source, which isn't closed meanwhile. */
    @SuppressWarnings("unchecked")
    private <S, T> T call(String partition, Call<S, T> call) throws Exception {
        Child<E, C> child = enter(partition);
        try {
            return call.on((S) child.source, child.partition);
        } finally {
            child.leave();
        }
    }

    @Override
    public C beginning(String partition) throws Exception {
        return this.<CursorSource<E, C>, C>call(partition, CursorSource::beginning);
    }

    @Override
    public Page<E, C> read(String partition, C cursor, int max) throws Exception {
        return this.<CursorSource<E, C>, Page<E, C>>call(partition, (source, own) -> source.read(own, cursor, max));
    }

    @Override
    public Page<E, C> readBackward(String partition, C cursor, @Nullable C stopAfter, int max) throws Exception {
        return this.<ReverseCursorSource<E, C>, Page<E, C>>call(partition, (source, own) -> source.readBackward(own, cursor, stopAfter, max));
    }

    @Override
    public C latest(String partition) throws Exception {
        return this.<SeeksToLatest<C>, C>call(partition, SeeksToLatest::latest);
    }

    @Override
    public C at(String partition, Instant time) throws Exception {
        return this.<TimeSeekable<C>, C>call(partition, (source, own) -> source.at(own, time));
    }

    @Override
    public long behind(String partition, C cursor) throws Exception {
        return this.<Lag<C>, Long>call(partition, (source, own) -> source.behind(own, cursor));
    }

    @Override
    @SuppressWarnings("unchecked")
    public C after(String partition, E entry) {
        Child<E, C> child = active(partition);
        return ((Bounded<E, C>) child.source).after(child.partition, entry);
    }

    @Override
    @SuppressWarnings("unchecked")
    public int compare(String partition, C left, C right) {
        Child<E, C> child = active(partition);
        return ((Bounded<E, C>) child.source).compare(child.partition, left, right);
    }

    private synchronized Child<E, C> active(String partition) {
        Child<E, C> child = active.get(partition);
        if (child == null) {
            throw new IllegalStateException("Partition '" + partition + "' is not active");
        }
        return child;
    }

    private synchronized Child<E, C> enter(String partition) {
        Child<E, C> child = active(partition);
        child.enter();
        return child;
    }

    @Override
    public synchronized String description() {
        return "PartitionedSource" + active.keySet();
    }
}
