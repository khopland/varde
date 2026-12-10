package io.github.khopland.varde.steps;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Per-task view of a {@link Pipeline} batch's shared state, passed to {@link EachStep}.
 *
 * <p>Already bound to the step's current task, so {@link TaskKey} lookups need no {@code task}
 * argument. When invoked by a {@link Pipeline}, this view is restricted to the keys declared by
 * the step's contract ({@link EachStep#requiredKeys()}, {@link EachStep#providedKeys()},
 * {@link EachStep#cachedKeys()}); accessing an undeclared key throws {@link SupplementException}.
 *
 * <p>Use {@link #empty()}, {@link #of}, or {@link #builder()} to seed a standalone view when unit
 * testing a single {@link EachStep} without a pipeline or database.
 */
public interface TaskSupplement {

    /** Registers a per-task value for this task; fails with {@link SupplementException} if already present. */
    <V> void put(TaskKey<V> key, V value);

    /** Registers a batch-wide value; fails with {@link SupplementException} if already present. */
    <V> void put(BatchKey<V> key, V value);

    /** Returns the per-task value for this task, or throws {@link SupplementException} if absent. */
    <V> V get(TaskKey<V> key);

    /** Returns the batch-wide value, or throws {@link SupplementException} if absent. */
    <V> V get(BatchKey<V> key);

    /** Returns the per-task value for this task if present. */
    <V> Optional<V> find(TaskKey<V> key);

    /** Returns the batch-wide value if present. */
    <V> Optional<V> find(BatchKey<V> key);

    /**
     * Returns the per-task value for this task, computing and storing it at most once if absent.
     * The factory runs outside any map lock, so blocking I/O and nested calls on other keys are safe.
     */
    <V> V computeIfAbsent(TaskKey<V> key, Supplier<? extends V> factory);

    /**
     * Returns the batch-wide value, computing and storing it at most once across all virtual threads
     * in the batch. The factory runs outside any map lock, so blocking I/O and nested calls on other
     * keys are safe.
     */
    <V> V computeIfAbsent(BatchKey<V> key, Supplier<? extends V> factory);

    /** An empty standalone view for unit testing a single {@link EachStep}. */
    static TaskSupplement empty() {
        return builder().build();
    }

    /** A standalone view pre-populated with one key/value pair (task or batch key). */
    static <A> TaskSupplement of(SupplementKey<A> k1, A v1) {
        return builder().putKey(k1, v1).build();
    }

    /** A standalone view pre-populated with two key/value pairs (any mix of task and batch keys). */
    static <A, B> TaskSupplement of(SupplementKey<A> k1, A v1, SupplementKey<B> k2, B v2) {
        return builder().putKey(k1, v1).putKey(k2, v2).build();
    }

    /** A standalone view pre-populated with three key/value pairs (any mix of task and batch keys). */
    static <A, B, C> TaskSupplement of(
        SupplementKey<A> k1, A v1,
        SupplementKey<B> k2, B v2,
        SupplementKey<C> k3, C v3
    ) {
        return builder().putKey(k1, v1).putKey(k2, v2).putKey(k3, v3).build();
    }

    /** Starts a standalone {@link TaskSupplement} builder for unit tests. */
    static Builder builder() {
        return new Builder();
    }

    /** Builder for standalone {@link TaskSupplement} instances used in unit tests. */
    final class Builder {

        private static final long STANDALONE_TASK_ID = 0L;

        private final SupplementStore store = new SupplementStore();

        private Builder() {}

        public <V> Builder put(TaskKey<V> key, V value) {
            store.putTask(key, STANDALONE_TASK_ID, value);
            return this;
        }

        public <V> Builder put(BatchKey<V> key, V value) {
            store.putBatch(key, value);
            return this;
        }

        <V> Builder putKey(SupplementKey<V> key, V value) {
            Objects.requireNonNull(key, "key");
            switch (key) {
                case TaskKey<V> tk -> store.putTask(tk, STANDALONE_TASK_ID, value);
                case BatchKey<V> bk -> store.putBatch(bk, value);
            }
            return this;
        }

        public TaskSupplement build() {
            return store.unrestrictedTaskView(STANDALONE_TASK_ID);
        }
    }
}
