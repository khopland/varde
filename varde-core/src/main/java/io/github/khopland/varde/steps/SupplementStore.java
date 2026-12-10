package io.github.khopland.varde.steps;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.function.Supplier;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * Package-private concurrent store backing {@link TaskSupplement} and {@link BatchSupplement}.
 *
 * <p>Uses per-key {@link CompletableFuture} single-flight slots for {@code computeIfAbsent} so
 * user factories never execute inside {@link ConcurrentHashMap}'s internal bin locks (preventing
 * virtual-thread contention on sibling keys and {@code Recursive update} failures on nested calls).
 */
final class SupplementStore {

    private final ConcurrentMap<EntryKey, Slot> slots = new ConcurrentHashMap<>();

    SupplementStore() {}

    /** Copies all ready entries from another store (for reusing a seeded {@link BatchSupplement}). */
    static SupplementStore copyOf(BatchSupplement seed) {
        Objects.requireNonNull(seed, "seed");
        SupplementStore copy = new SupplementStore();
        if (seed instanceof BatchView view) {
            view.store.slots.forEach((k, slot) -> {
                if (slot instanceof Ready ready) {
                    copy.slots.put(k, ready);
                }
            });
            return copy;
        }
        throw new IllegalArgumentException("Unsupported BatchSupplement implementation: " + seed.getClass().getName());
    }

    <V> void putBatch(BatchKey<V> key, V value) {
        putEntry(batchEntry(key), value);
    }

    <V> void putTask(TaskKey<V> key, long taskId, V value) {
        putEntry(taskEntry(key, taskId), value);
    }

    <V> V getBatch(BatchKey<V> key) {
        return cast(key, requireEntry(batchEntry(key)));
    }

    <V> V getTask(TaskKey<V> key, long taskId) {
        return cast(key, requireEntry(taskEntry(key, taskId)));
    }

    <V> Optional<V> findBatch(BatchKey<V> key) {
        return findEntry(batchEntry(key)).map(v -> cast(key, v));
    }

    <V> Optional<V> findTask(TaskKey<V> key, long taskId) {
        return findEntry(taskEntry(key, taskId)).map(v -> cast(key, v));
    }

    <V> V computeBatchIfAbsent(BatchKey<V> key, Supplier<? extends V> factory) {
        return cast(key, computeEntry(batchEntry(key), factory));
    }

    <V> V computeTaskIfAbsent(TaskKey<V> key, long taskId, Supplier<? extends V> factory) {
        return cast(key, computeEntry(taskEntry(key, taskId), factory));
    }

    <V> V resolve(SupplementKey<V> key, long taskId) {
        return switch (key) {
            case TaskKey<V> tk -> getTask(tk, taskId);
            case BatchKey<V> bk -> getBatch(bk);
        };
    }

    BatchSupplement unrestrictedBatchView() {
        return new BatchView(this, null, null, null);
    }

    TaskSupplement unrestrictedTaskView(long taskId) {
        return new TaskView(this, taskId, null, null, null);
    }

    BatchSupplement restrictedBatchView(
        Set<SupplementKey<?>> readable,
        Set<SupplementKey<?>> writable,
        Set<SupplementKey<?>> cacheable
    ) {
        return new BatchView(this, readable, writable, cacheable);
    }

    TaskSupplement restrictedTaskView(
        long taskId,
        Set<SupplementKey<?>> readable,
        Set<SupplementKey<?>> writable,
        Set<SupplementKey<?>> cacheable
    ) {
        return new TaskView(this, taskId, readable, writable, cacheable);
    }

    // -- core slot operations -------------------------------------------------------------------

    private void putEntry(EntryKey entryKey, Object value) {
        Objects.requireNonNull(value, "value");
        if (slots.putIfAbsent(entryKey, new Ready(value)) != null) {
            throw new SupplementException("Supplement already has " + entryKey);
        }
    }

    private Object requireEntry(EntryKey entryKey) {
        Object value = awaitOrNull(entryKey);
        if (value == null) {
            throw new SupplementException("Supplement has no " + entryKey);
        }
        return value;
    }

    private Optional<Object> findEntry(EntryKey entryKey) {
        return Optional.ofNullable(awaitOrNull(entryKey));
    }

    private @Nullable Object awaitOrNull(EntryKey entryKey) {
        Slot slot = slots.get(entryKey);
        if (slot == null) {
            return null;
        }
        return switch (slot) {
            case Ready(Object value) -> value;
            case Pending pending -> awaitPending(entryKey, pending);
        };
    }

    private Object computeEntry(EntryKey entryKey, Supplier<?> factory) {
        Objects.requireNonNull(factory, "factory");
        Slot existing = slots.get(entryKey);
        if (existing instanceof Ready(Object value)) {
            return value;
        }
        Pending mine = new Pending();
        Slot prev = slots.putIfAbsent(entryKey, mine);
        if (prev == null) {
            try {
                Object computed = factory.get();
                if (computed == null) {
                    throw new SupplementException("Factory for " + entryKey + " returned null");
                }
                slots.replace(entryKey, mine, new Ready(computed));
                mine.future.complete(computed);
                return computed;
            } catch (Throwable t) {
                slots.remove(entryKey, mine);
                mine.future.completeExceptionally(t);
                throw t;
            }
        }
        return switch (prev) {
            case Ready(Object value) -> value;
            case Pending pending -> awaitPending(entryKey, pending);
        };
    }

    private static Object awaitPending(EntryKey entryKey, Pending pending) {
        if (pending.owner == Thread.currentThread()) {
            throw new SupplementException("Recursive computeIfAbsent for " + entryKey);
        }
        try {
            return pending.future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new VardeException("Interrupted while waiting for " + entryKey, e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw new VardeException("Factory failed for " + entryKey, cause != null ? cause : e);
        }
    }

    /** Safe because every key is identity-typed by {@link SupplementKey}. */
    @SuppressWarnings({"unchecked", "UnusedVariable"})
    private static <V> V cast(SupplementKey<V> key, Object value) {
        return (V) value;
    }

    private static EntryKey batchEntry(BatchKey<?> key) {
        return new EntryKey(Objects.requireNonNull(key, "key"), null);
    }

    private static EntryKey taskEntry(TaskKey<?> key, long taskId) {
        return new EntryKey(Objects.requireNonNull(key, "key"), taskId);
    }

    private static long requireTaskId(Task<?> task) {
        return Objects.requireNonNull(task, "task").id();
    }

    private static void checkAllowed(
        @Nullable Set<SupplementKey<?>> allowed,
        SupplementKey<?> key,
        String action
    ) {
        if (allowed != null && !allowed.contains(key)) {
            throw new SupplementException(
                "Step attempted to " + action + " undeclared key " + key + " (declare it via requires/provides/caches)");
        }
    }

    private record EntryKey(SupplementKey<?> key, @Nullable Long taskId) {
        @Override
        public String toString() {
            return taskId == null ? key.toString() : key + " for task " + taskId;
        }
    }

    private sealed interface Slot permits Ready, Pending {}

    private record Ready(Object value) implements Slot {}

    private static final class Pending implements Slot {
        final Thread owner = Thread.currentThread();
        final CompletableFuture<Object> future = new CompletableFuture<>();
    }

    // -- views ----------------------------------------------------------------------------------

    private static final class TaskView implements TaskSupplement {

        private final SupplementStore store;
        private final long taskId;
        private final @Nullable Set<SupplementKey<?>> readable;
        private final @Nullable Set<SupplementKey<?>> writable;
        private final @Nullable Set<SupplementKey<?>> cacheable;

        TaskView(
            SupplementStore store,
            long taskId,
            @Nullable Set<SupplementKey<?>> readable,
            @Nullable Set<SupplementKey<?>> writable,
            @Nullable Set<SupplementKey<?>> cacheable
        ) {
            this.store = store;
            this.taskId = taskId;
            this.readable = readable;
            this.writable = writable;
            this.cacheable = cacheable;
        }

        @Override
        public <V> void put(TaskKey<V> key, V value) {
            checkAllowed(writable, Objects.requireNonNull(key, "key"), "write");
            store.putTask(key, taskId, value);
        }

        @Override
        public <V> void put(BatchKey<V> key, V value) {
            checkAllowed(writable, Objects.requireNonNull(key, "key"), "write");
            store.putBatch(key, value);
        }

        @Override
        public <V> V get(TaskKey<V> key) {
            checkAllowed(readable, Objects.requireNonNull(key, "key"), "read");
            return store.getTask(key, taskId);
        }

        @Override
        public <V> V get(BatchKey<V> key) {
            checkAllowed(readable, Objects.requireNonNull(key, "key"), "read");
            return store.getBatch(key);
        }

        @Override
        public <V> Optional<V> find(TaskKey<V> key) {
            checkAllowed(readable, Objects.requireNonNull(key, "key"), "read");
            return store.findTask(key, taskId);
        }

        @Override
        public <V> Optional<V> find(BatchKey<V> key) {
            checkAllowed(readable, Objects.requireNonNull(key, "key"), "read");
            return store.findBatch(key);
        }

        @Override
        public <V> V computeIfAbsent(TaskKey<V> key, Supplier<? extends V> factory) {
            checkAllowed(cacheable, Objects.requireNonNull(key, "key"), "compute");
            return store.computeTaskIfAbsent(key, taskId, factory);
        }

        @Override
        public <V> V computeIfAbsent(BatchKey<V> key, Supplier<? extends V> factory) {
            checkAllowed(cacheable, Objects.requireNonNull(key, "key"), "compute");
            return store.computeBatchIfAbsent(key, factory);
        }
    }

    private static final class BatchView implements BatchSupplement {

        private final SupplementStore store;
        private final @Nullable Set<SupplementKey<?>> readable;
        private final @Nullable Set<SupplementKey<?>> writable;
        private final @Nullable Set<SupplementKey<?>> cacheable;

        BatchView(
            SupplementStore store,
            @Nullable Set<SupplementKey<?>> readable,
            @Nullable Set<SupplementKey<?>> writable,
            @Nullable Set<SupplementKey<?>> cacheable
        ) {
            this.store = store;
            this.readable = readable;
            this.writable = writable;
            this.cacheable = cacheable;
        }

        @Override
        public <V> void put(BatchKey<V> key, V value) {
            checkAllowed(writable, Objects.requireNonNull(key, "key"), "write");
            store.putBatch(key, value);
        }

        @Override
        public <V> void put(TaskKey<V> key, Task<?> task, V value) {
            checkAllowed(writable, Objects.requireNonNull(key, "key"), "write");
            store.putTask(key, requireTaskId(task), value);
        }

        @Override
        public <T, V> void putAll(TaskKey<V> key, List<Task<T>> tasks, Function<Task<T>, @Nullable V> lookup) {
            checkAllowed(writable, Objects.requireNonNull(key, "key"), "write");
            Objects.requireNonNull(tasks, "tasks");
            Objects.requireNonNull(lookup, "lookup");
            for (Task<T> task : tasks) {
                V value = lookup.apply(Objects.requireNonNull(task, "task"));
                if (value != null) {
                    store.putTask(key, task.id(), value);
                }
            }
        }

        @Override
        public <V> V get(BatchKey<V> key) {
            checkAllowed(readable, Objects.requireNonNull(key, "key"), "read");
            return store.getBatch(key);
        }

        @Override
        public <V> V get(TaskKey<V> key, Task<?> task) {
            checkAllowed(readable, Objects.requireNonNull(key, "key"), "read");
            return store.getTask(key, requireTaskId(task));
        }

        @Override
        public <V> Optional<V> find(BatchKey<V> key) {
            checkAllowed(readable, Objects.requireNonNull(key, "key"), "read");
            return store.findBatch(key);
        }

        @Override
        public <V> Optional<V> find(TaskKey<V> key, Task<?> task) {
            checkAllowed(readable, Objects.requireNonNull(key, "key"), "read");
            return store.findTask(key, requireTaskId(task));
        }

        @Override
        public <V> V computeIfAbsent(BatchKey<V> key, Supplier<? extends V> factory) {
            checkAllowed(cacheable, Objects.requireNonNull(key, "key"), "compute");
            return store.computeBatchIfAbsent(key, factory);
        }

        @Override
        public <V> V computeIfAbsent(TaskKey<V> key, Task<?> task, Supplier<? extends V> factory) {
            checkAllowed(cacheable, Objects.requireNonNull(key, "key"), "compute");
            return store.computeTaskIfAbsent(key, requireTaskId(task), factory);
        }

        @Override
        public <T, V> Map<Task<T>, V> all(TaskKey<V> key, List<Task<T>> tasks) {
            checkAllowed(readable, Objects.requireNonNull(key, "key"), "read");
            Objects.requireNonNull(tasks, "tasks");
            Map<Task<T>, V> out = new LinkedHashMap<>();
            for (Task<T> task : tasks) {
                Optional<V> found = store.findTask(key, requireTaskId(task));
                if (found.isPresent()) {
                    out.put(task, found.get());
                }
            }
            return Collections.unmodifiableMap(out);
        }

        @Override
        public TaskSupplement forTask(Task<?> task) {
            return new TaskView(store, requireTaskId(task), readable, writable, cacheable);
        }
    }
}
