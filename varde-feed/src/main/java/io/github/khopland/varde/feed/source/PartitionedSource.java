package io.github.khopland.varde.feed.source;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link CursorSource} whose partitions change dynamically at runtime, driven by a
 * {@link Supplier} of active partition keys.
 *
 * @param <K> dynamic key type (e.g. {@link java.time.Year} or {@link String})
 * @param <E> entry type
 * @param <C> cursor type shared by child sources
 */
public final class PartitionedSource<K, E, C> implements CursorSource<E, C> {

    private static final Logger log = LoggerFactory.getLogger(PartitionedSource.class);

    /** Notification fired when active partitions are added or removed. */
    public record PartitionChange(Set<String> added, Set<String> removed) {
        public PartitionChange {
            added = Set.copyOf(added);
            removed = Set.copyOf(removed);
        }

        public boolean isEmpty() {
            return added.isEmpty() && removed.isEmpty();
        }
    }

    @FunctionalInterface
    private interface KeySubscription<K> {
        AutoCloseable subscribe(Consumer<Set<K>> listener);
    }

    /** A partition's child source. The lock guards how many reads use it, and whether it is to be closed after them. */
    private static final class ActivePartition<E, C> {
        private final String partition;
        private final CursorSource<E, C> source;
        private final String childPartition;
        private int users;
        private boolean retired;

        ActivePartition(String partition, CursorSource<E, C> source, String childPartition) {
            this.partition = partition;
            this.source = source;
            this.childPartition = childPartition;
        }
    }

    @FunctionalInterface
    private interface ChildCall<E, C, T> {
        T apply(CursorSource<E, C> source, String childPartition) throws Exception;
    }

    private final Supplier<Set<K>> keysSupplier;
    private final @Nullable KeySubscription<K> keySubscription;
    private final Function<K, CursorSource<E, C>> sourceFactory;
    private volatile Function<K, String> partitionNaming;
    private volatile @Nullable CursorCodec<C> cursorCodec;

    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, ActivePartition<E, C>> activePartitions = new LinkedHashMap<>();
    private final Map<String, K> knownKeysByPartition = new ConcurrentHashMap<>();
    private final List<Consumer<PartitionChange>> changeListeners = new CopyOnWriteArrayList<>();
    private final List<Runnable> resetRunnables = new CopyOnWriteArrayList<>();
    private final List<BiConsumer<K, String>> partitionResetHooks = new CopyOnWriteArrayList<>();

    private boolean opened;
    private @Nullable AutoCloseable subscriptionHandle;

    private PartitionedSource(
        Supplier<Set<K>> keysSupplier,
        @Nullable KeySubscription<K> keySubscription,
        @Nullable CursorCodec<C> cursorCodec,
        Function<K, CursorSource<E, C>> sourceFactory,
        Function<K, String> partitionNaming
    ) {
        this.keysSupplier = Objects.requireNonNull(keysSupplier, "keysSupplier");
        this.keySubscription = keySubscription;
        this.cursorCodec = cursorCodec;
        this.sourceFactory = Objects.requireNonNull(sourceFactory, "sourceFactory");
        this.partitionNaming = Objects.requireNonNull(partitionNaming, "partitionNaming");
    }

    // -------------------------------------------------------------------------
    // Factory methods
    // -------------------------------------------------------------------------

    /**
     * Creates a dynamic partitioned source whose active partition keys are supplied by
     * {@code keysSupplier} and whose per-partition {@link CursorSource} is built by
     * {@code sourceFactory}.
     */
    public static <E, C> PartitionedSource<String, E, C> dynamic(
        Supplier<Set<String>> keysSupplier,
        Function<String, CursorSource<E, C>> sourceFactory
    ) {
        return new PartitionedSource<>(
            Objects.requireNonNull(keysSupplier, "keysSupplier"),
            null,
            null,
            Objects.requireNonNull(sourceFactory, "sourceFactory"),
            Function.identity()
        );
    }

    /**
     * Creates a dynamic partitioned source with an explicit {@link CursorCodec}, useful when the
     * initial key set may be empty.
     */
    public static <E, C> PartitionedSource<String, E, C> dynamic(
        Supplier<Set<String>> keysSupplier,
        CursorCodec<C> cursorCodec,
        Function<String, CursorSource<E, C>> sourceFactory
    ) {
        return new PartitionedSource<>(
            Objects.requireNonNull(keysSupplier, "keysSupplier"),
            null,
            Objects.requireNonNull(cursorCodec, "cursorCodec"),
            Objects.requireNonNull(sourceFactory, "sourceFactory"),
            Function.identity()
        );
    }

    /**
     * Creates a dynamic partitioned source for typed keys supplied by {@code keysSupplier}.
     */
    public static <K, E, C> PartitionedSource<K, E, C> dynamicKeys(
        Supplier<Set<K>> keysSupplier,
        Function<K, CursorSource<E, C>> sourceFactory
    ) {
        return new PartitionedSource<>(
            Objects.requireNonNull(keysSupplier, "keysSupplier"),
            null,
            null,
            Objects.requireNonNull(sourceFactory, "sourceFactory"),
            PartitionedSource::defaultPartitionName
        );
    }

    // -------------------------------------------------------------------------
    // Fluent configuration
    // -------------------------------------------------------------------------

    /** Customizes how each key {@code K} is formatted as a feed partition name. */
    public PartitionedSource<K, E, C> partitionNaming(Function<K, String> naming) {
        this.partitionNaming = Objects.requireNonNull(naming, "naming");
        return this;
    }

    /** Registers a callback invoked when the feed using this source is reset and restarted. */
    public PartitionedSource<K, E, C> onReset(Runnable action) {
        resetRunnables.add(Objects.requireNonNull(action, "action"));
        return this;
    }

    /** Registers a per-partition reset callback receiving the typed key {@code K}. */
    public PartitionedSource<K, E, C> onReset(Consumer<K> action) {
        Objects.requireNonNull(action, "action");
        partitionResetHooks.add((key, _partition) -> action.accept(key));
        return this;
    }

    /** Registers a per-partition reset callback receiving both the typed key {@code K} and partition name. */
    public PartitionedSource<K, E, C> onReset(BiConsumer<K, String> action) {
        partitionResetHooks.add(Objects.requireNonNull(action, "action"));
        return this;
    }

    // -------------------------------------------------------------------------
    // Runtime inspection & reconciliation
    // -------------------------------------------------------------------------

    /**
     * Returns the typed key {@code K} corresponding to {@code partition}.
     *
     * @throws IllegalArgumentException if {@code partition} has never been seen by this source
     */
    public K keyOf(String partition) {
        Objects.requireNonNull(partition, "partition");
        K key = knownKeysByPartition.get(partition);
        if (key == null) {
            throw new IllegalArgumentException("Unknown partition '" + partition + "'");
        }
        return key;
    }

    /** Returns the typed key {@code K} for {@code partition}, if known. */
    public Optional<K> findKey(String partition) {
        return Optional.ofNullable(knownKeysByPartition.get(Objects.requireNonNull(partition, "partition")));
    }

    /** Returns {@code true} if {@code partition} is currently active. */
    public boolean isPartitionActive(String partition) {
        Objects.requireNonNull(partition, "partition");
        lock.lock();
        try {
            return activePartitions.containsKey(partition);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Re-reads the active key set from the supplier/family, opening newly added child sources,
     * closing removed child sources, and notifying listeners of any change.
     */
    public PartitionChange reconcile() {
        Set<K> desired = Objects.requireNonNull(keysSupplier.get(), "keysSupplier returned null");
        return applyKeys(desired);
    }

    /**
     * Registers a listener notified whenever active partitions are added or removed.
     *
     * @return an idempotent handle that unregisters the listener when closed
     */
    public AutoCloseable onPartitionsChanged(Consumer<PartitionChange> listener) {
        Objects.requireNonNull(listener, "listener");
        changeListeners.add(listener);
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                changeListeners.remove(listener);
            }
        };
    }

    /** Invokes registered reset callbacks for the given reset partitions (called by {@code VardeFeeds}). */
    public void fireResetHooks(List<String> resetPartitions) {
        for (Runnable r : resetRunnables) {
            r.run();
        }
        if (!partitionResetHooks.isEmpty()) {
            for (String partition : resetPartitions) {
                K key = knownKeysByPartition.get(partition);
                if (key != null) {
                    for (BiConsumer<K, String> hook : partitionResetHooks) {
                        hook.accept(key, partition);
                    }
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // CursorSource implementation
    // -------------------------------------------------------------------------

    @Override
    public List<String> partitions() {
        reconcile();
        lock.lock();
        try {
            return List.copyOf(activePartitions.keySet());
        } finally {
            lock.unlock();
        }
    }

    @Override
    public CursorCodec<C> cursors() {
        CursorCodec<C> codec = this.cursorCodec;
        if (codec != null) {
            return codec;
        }
        lock.lock();
        try {
            codec = this.cursorCodec;
            if (codec != null) {
                return codec;
            }
            for (ActivePartition<E, C> ap : activePartitions.values()) {
                codec = ap.source.cursors();
                this.cursorCodec = codec;
                return codec;
            }
        } finally {
            lock.unlock();
        }
        throw new IllegalStateException(
            "PartitionedSource has no active partitions yet and no explicit CursorCodec was configured");
    }

    @Override
    public C beginning(String partition) throws Exception {
        return withChild(partition, CursorSource::beginning);
    }

    @Override
    public Page<E, C> read(String partition, C cursor, int max) throws Exception {
        return withChild(partition, (source, childPartition) -> source.read(childPartition, cursor, max));
    }

    @Override
    public void open() throws Exception {
        PartitionChange change;
        lock.lock();
        try {
            if (opened) {
                return;
            }
            opened = true;
            if (keySubscription != null) {
                subscriptionHandle = keySubscription.subscribe(this::onFamilyKeysChanged);
            }
            Set<K> initial = Objects.requireNonNull(keysSupplier.get(), "keysSupplier returned null");
            change = applyKeysLocked(initial);
        } catch (Exception | Error e) {
            closeQuietlyLocked();
            throw e;
        } finally {
            lock.unlock();
        }
        if (!change.isEmpty()) {
            notifyListeners(change);
        }
    }

    @Override
    public void close() {
        lock.lock();
        try {
            closeQuietlyLocked();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public String description() {
        lock.lock();
        try {
            return "PartitionedSource[" + activePartitions.keySet() + "]";
        } finally {
            lock.unlock();
        }
    }

    // -------------------------------------------------------------------------
    // Internals
    // -------------------------------------------------------------------------

    private void onFamilyKeysChanged(Set<K> newKeys) {
        try {
            applyKeys(Objects.requireNonNull(newKeys, "newKeys"));
        } catch (RuntimeException e) {
            log.warn("Failed to reconcile PartitionedSource after family key change", e);
        }
    }

    private PartitionChange applyKeys(Set<K> desiredKeys) {
        PartitionChange change;
        lock.lock();
        try {
            change = applyKeysLocked(desiredKeys);
        } finally {
            lock.unlock();
        }
        if (!change.isEmpty()) {
            notifyListeners(change);
        }
        return change;
    }

    /** Opens what is new before it changes anything, so a child that can't be opened leaves everything as it was. */
    private PartitionChange applyKeysLocked(Set<K> desiredKeys) {
        Map<String, K> desiredByPartition = new LinkedHashMap<>(desiredKeys.size());
        Function<K, String> naming = this.partitionNaming;
        for (K key : desiredKeys) {
            Objects.requireNonNull(key, "key");
            String partition = Objects.requireNonNull(naming.apply(key), "partitionNaming returned null");
            if (desiredByPartition.putIfAbsent(partition, key) != null) {
                throw new IllegalArgumentException("Duplicate partition name '" + partition + "' for key " + key);
            }
        }

        Map<String, ActivePartition<E, C>> added = new LinkedHashMap<>();
        CursorCodec<C> codec = this.cursorCodec;
        try {
            for (Map.Entry<String, K> entry : desiredByPartition.entrySet()) {
                if (!activePartitions.containsKey(entry.getKey())) {
                    added.put(entry.getKey(), openChild(entry.getValue(), entry.getKey()));
                }
            }
            if (codec == null && !added.isEmpty()) {
                codec = added.values().iterator().next().source.cursors();
            }
        } catch (RuntimeException | Error e) {
            added.values().forEach(child -> closeChildQuietly(child.source, child.partition));
            throw e;
        }

        this.cursorCodec = codec;
        knownKeysByPartition.putAll(desiredByPartition);
        Set<String> removed = new LinkedHashSet<>(activePartitions.keySet());
        removed.removeAll(desiredByPartition.keySet());
        for (String partition : removed) {
            ActivePartition<E, C> child = activePartitions.remove(partition);
            if (child != null) {
                retireLocked(child);
            }
        }
        activePartitions.putAll(added);
        return new PartitionChange(added.keySet(), removed);
    }

    private ActivePartition<E, C> openChild(K key, String partition) {
        CursorSource<E, C> child = Objects.requireNonNull(
            sourceFactory.apply(key), "sourceFactory returned null for key " + key);
        try {
            if (opened) {
                try {
                    child.open();
                } catch (Exception e) {
                    throw new VardeException("Failed to open child feed source for partition '" + partition + "'", e);
                }
            }
            return new ActivePartition<>(partition, child, resolveChildPartition(child, partition));
        } catch (RuntimeException | Error e) {
            closeChildQuietly(child, partition);
            throw e;
        }
    }

    /** Calls the partition's child source, which isn't closed before the call returns. */
    private <T> T withChild(String partition, ChildCall<E, C, T> call) throws Exception {
        ActivePartition<E, C> child;
        lock.lock();
        try {
            child = activePartitions.get(partition);
            if (child == null) {
                throw new IllegalStateException("Partition '" + partition + "' is not active");
            }
            child.users++;
        } finally {
            lock.unlock();
        }
        try {
            return call.apply(child.source, child.childPartition);
        } finally {
            boolean close;
            lock.lock();
            try {
                close = --child.users == 0 && child.retired;
            } finally {
                lock.unlock();
            }
            if (close) {
                closeChildQuietly(child.source, child.partition);
            }
        }
    }

    /** Closes a child that is no longer active, or leaves that to the last read still using it. */
    private void retireLocked(ActivePartition<E, C> child) {
        child.retired = true;
        if (child.users == 0) {
            closeChildQuietly(child.source, child.partition);
        }
    }

    private void closeQuietlyLocked() {
        opened = false;
        AutoCloseable sub = subscriptionHandle;
        subscriptionHandle = null;
        if (sub != null) {
            try {
                sub.close();
            } catch (Exception e) {
                log.warn("Failed to close family key subscription on PartitionedSource", e);
            }
        }
        List<ActivePartition<E, C>> entries = new ArrayList<>(activePartitions.values());
        activePartitions.clear();
        for (ActivePartition<E, C> ap : entries) {
            retireLocked(ap);
        }
    }

    private static void closeChildQuietly(CursorSource<?, ?> child, String partition) {
        try {
            child.close();
        } catch (Exception e) {
            log.warn("Failed to close child feed source for partition '{}'", partition, e);
        }
    }

    private void notifyListeners(PartitionChange change) {
        for (Consumer<PartitionChange> listener : changeListeners) {
            try {
                listener.accept(change);
            } catch (RuntimeException e) {
                log.warn("PartitionChange listener failed for {}", change, e);
            }
        }
    }

    private static <E, C> String resolveChildPartition(CursorSource<E, C> child, String outerPartition) {
        try {
            List<String> childPartitions = child.partitions();
            if (childPartitions.isEmpty()) {
                return FeedSource.SINGLE;
            }
            if (childPartitions.size() == 1) {
                return childPartitions.getFirst();
            }
            throw new IllegalStateException(
                "Child source for partition '" + outerPartition + "' returned " + childPartitions.size()
                    + " partitions; PartitionedSource expects single-partition child sources");
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new VardeException("Failed to inspect child source partitions for '" + outerPartition + "'", e);
        }
    }

    private static <K> String defaultPartitionName(K key) {
        if (key instanceof Enum<?> e) {
            return e.name();
        }
        return key.toString();
    }
}
