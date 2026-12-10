package io.github.khopland.varde.steps;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

import io.github.khopland.varde.Task;

import org.jspecify.annotations.Nullable;

/**
 * Batch-level view of a {@link Pipeline} batch's shared state, passed to {@link BatchStep} and
 * returned in {@link Pipeline.Result#supplement()}.
 *
 * <p>Supports batch-wide {@link BatchKey} values, per-task {@link TaskKey} values, bulk helpers
 * ({@link #putAll}, {@link #all}), and per-task views ({@link #forTask}). When invoked by a
 * {@link Pipeline}, this view is restricted to the keys declared by the step's contract; accessing
 * an undeclared key throws {@link SupplementException}.
 *
 * <p>Use {@link #empty()} or {@link #builder()} to seed a {@link Pipeline.Fragment#run} or a
 * standalone {@link BatchStep} unit test.
 */
public interface BatchSupplement {

    /** Registers a batch-wide value; fails with {@link SupplementException} if already present. */
    <V> void put(BatchKey<V> key, V value);

    /** Registers a per-task value; fails with {@link SupplementException} if already present. */
    <V> void put(TaskKey<V> key, Task<?> task, V value);

    /**
     * Evaluates {@code lookup} for every task in {@code tasks} and registers every non-null result
     * under {@code key}. Tasks for which {@code lookup} returns {@code null} are skipped.
     */
    <T, V> void putAll(TaskKey<V> key, List<Task<T>> tasks, Function<Task<T>, @Nullable V> lookup);

    /** Returns the batch-wide value, or throws {@link SupplementException} if absent. */
    <V> V get(BatchKey<V> key);

    /** Returns the per-task value, or throws {@link SupplementException} if absent. */
    <V> V get(TaskKey<V> key, Task<?> task);

    /** Returns the batch-wide value if present. */
    <V> Optional<V> find(BatchKey<V> key);

    /** Returns the per-task value if present. */
    <V> Optional<V> find(TaskKey<V> key, Task<?> task);

    /**
     * Returns the batch-wide value, computing and storing it at most once if absent. The factory
     * runs outside any map lock, so blocking I/O and nested calls on other keys are safe.
     */
    <V> V computeIfAbsent(BatchKey<V> key, Supplier<? extends V> factory);

    /**
     * Returns the per-task value, computing and storing it at most once if absent. The factory runs
     * outside any map lock, so blocking I/O and nested calls on other keys are safe.
     */
    <V> V computeIfAbsent(TaskKey<V> key, Task<?> task, Supplier<? extends V> factory);

    /**
     * Returns an unmodifiable, batch-ordered map of every task in {@code tasks} that has a value
     * for {@code key}.
     */
    <T, V> Map<Task<T>, V> all(TaskKey<V> key, List<Task<T>> tasks);

    /** Returns a {@link TaskSupplement} view bound to {@code task} with the same access contract. */
    TaskSupplement forTask(Task<?> task);

    /** An empty standalone {@link BatchSupplement} for unit tests. */
    static BatchSupplement empty() {
        return builder().build();
    }

    /** Starts a standalone {@link BatchSupplement} builder for seeding tests and fragments. */
    static Builder builder() {
        return new Builder();
    }

    /** Builder for standalone {@link BatchSupplement} instances used in unit tests. */
    final class Builder {

        private final SupplementStore store = new SupplementStore();

        private Builder() {}

        public <V> Builder put(BatchKey<V> key, V value) {
            store.putBatch(key, value);
            return this;
        }

        public <V> Builder put(TaskKey<V> key, Task<?> task, V value) {
            store.putTask(key, Objects.requireNonNull(task, "task").id(), value);
            return this;
        }

        public <T, V> Builder putAll(TaskKey<V> key, List<Task<T>> tasks, Function<Task<T>, @Nullable V> lookup) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(tasks, "tasks");
            Objects.requireNonNull(lookup, "lookup");
            for (Task<T> task : tasks) {
                V value = lookup.apply(Objects.requireNonNull(task, "task"));
                if (value != null) {
                    store.putTask(key, task.id(), value);
                }
            }
            return this;
        }

        public BatchSupplement build() {
            return store.unrestrictedBatchView();
        }
    }
}
