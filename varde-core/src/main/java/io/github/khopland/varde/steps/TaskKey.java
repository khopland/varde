package io.github.khopland.varde.steps;

import java.util.Objects;

/**
 * Identity-keyed handle for a per-task value carried through a {@link Pipeline} batch.
 *
 * <p>Declare once as a constant, the same way you declare a {@link io.github.khopland.varde.TopicRef}:
 *
 * <pre>{@code
 * static final TaskKey<Customer> CUSTOMER = TaskKey.of("customer");
 * static final TaskKey<List<Line>> LINES  = TaskKey.of("lines");
 * }</pre>
 *
 * @param <V> value type
 */
public final class TaskKey<V> implements SupplementKey<V> {

    private final String name;

    private TaskKey(String name) {
        Objects.requireNonNull(name, "name");
        if (name.isBlank()) {
            throw new IllegalArgumentException("TaskKey name must not be blank");
        }
        this.name = name;
    }

    public static <V> TaskKey<V> of(String name) {
        return new TaskKey<>(name);
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public String toString() {
        return "TaskKey[" + name + "]";
    }
}
