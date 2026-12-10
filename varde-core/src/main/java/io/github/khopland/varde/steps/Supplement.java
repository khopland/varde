package io.github.khopland.varde.steps;

import java.lang.reflect.Type;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Supplier;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.TypeRef;

import org.jspecify.annotations.Nullable;

/**
 * State the steps of a {@link Pipeline} share while they work on one batch: what one step
 * fetched, the next one reads. A new supplement is made for every batch and dropped when the
 * batch is done; nothing in it is stored.
 *
 * <p>Values are keyed by type, optionally by task (one value per task, such as the customer
 * fetched for it) and optionally by a qualifier (two values of the same type). Generic types
 * use a {@link TypeRef}: {@code new TypeRef<List<Line>>() {}}. Safe to use from steps running
 * in parallel.
 *
 * <p>The methods mirror skatt-task's {@code TaskSupplement}: {@code register} adds a value and
 * fails if one is there, {@code require} reads one and fails if none is, {@code probe} reads
 * one if it is there, and {@code suggest} reads one or adds what the factory makes.
 */
public final class Supplement {

    private final ConcurrentMap<Key, Object> values = new ConcurrentHashMap<>();

    // -- register -------------------------------------------------------------------------------

    public <V> void register(Class<V> type, V value) {
        put(key(type, null, null), value);
    }

    public <V> void register(Class<V> type, Task<?> task, V value) {
        put(key(type, requireTask(task), null), value);
    }

    public <V> void register(Class<V> type, String qualifier, V value) {
        put(key(type, null, requireQualifier(qualifier)), value);
    }

    public <V> void register(Class<V> type, Task<?> task, String qualifier, V value) {
        put(key(type, requireTask(task), requireQualifier(qualifier)), value);
    }

    public <V> void register(TypeRef<V> type, V value) {
        put(key(type, null, null), value);
    }

    public <V> void register(TypeRef<V> type, Task<?> task, V value) {
        put(key(type, requireTask(task), null), value);
    }

    public <V> void register(TypeRef<V> type, String qualifier, V value) {
        put(key(type, null, requireQualifier(qualifier)), value);
    }

    public <V> void register(TypeRef<V> type, Task<?> task, String qualifier, V value) {
        put(key(type, requireTask(task), requireQualifier(qualifier)), value);
    }

    // -- require --------------------------------------------------------------------------------

    public <V> V require(Class<V> type) {
        return cast(type, requireValue(key(type, null, null)));
    }

    public <V> V require(Class<V> type, Task<?> task) {
        return cast(type, requireValue(key(type, requireTask(task), null)));
    }

    public <V> V require(Class<V> type, String qualifier) {
        return cast(type, requireValue(key(type, null, requireQualifier(qualifier))));
    }

    public <V> V require(Class<V> type, Task<?> task, String qualifier) {
        return cast(type, requireValue(key(type, requireTask(task), requireQualifier(qualifier))));
    }

    public <V> V require(TypeRef<V> type) {
        return cast(type, requireValue(key(type, null, null)));
    }

    public <V> V require(TypeRef<V> type, Task<?> task) {
        return cast(type, requireValue(key(type, requireTask(task), null)));
    }

    public <V> V require(TypeRef<V> type, String qualifier) {
        return cast(type, requireValue(key(type, null, requireQualifier(qualifier))));
    }

    public <V> V require(TypeRef<V> type, Task<?> task, String qualifier) {
        return cast(type, requireValue(key(type, requireTask(task), requireQualifier(qualifier))));
    }

    // -- probe ----------------------------------------------------------------------------------

    public <V> Optional<V> probe(Class<V> type) {
        return probeValue(key(type, null, null)).map(v -> cast(type, v));
    }

    public <V> Optional<V> probe(Class<V> type, Task<?> task) {
        return probeValue(key(type, requireTask(task), null)).map(v -> cast(type, v));
    }

    public <V> Optional<V> probe(Class<V> type, String qualifier) {
        return probeValue(key(type, null, requireQualifier(qualifier))).map(v -> cast(type, v));
    }

    public <V> Optional<V> probe(Class<V> type, Task<?> task, String qualifier) {
        return probeValue(key(type, requireTask(task), requireQualifier(qualifier))).map(v -> cast(type, v));
    }

    public <V> Optional<V> probe(TypeRef<V> type) {
        return probeValue(key(type, null, null)).map(v -> cast(type, v));
    }

    public <V> Optional<V> probe(TypeRef<V> type, Task<?> task) {
        return probeValue(key(type, requireTask(task), null)).map(v -> cast(type, v));
    }

    public <V> Optional<V> probe(TypeRef<V> type, String qualifier) {
        return probeValue(key(type, null, requireQualifier(qualifier))).map(v -> cast(type, v));
    }

    public <V> Optional<V> probe(TypeRef<V> type, Task<?> task, String qualifier) {
        return probeValue(key(type, requireTask(task), requireQualifier(qualifier))).map(v -> cast(type, v));
    }

    // -- suggest --------------------------------------------------------------------------------

    public <V> V suggest(Class<V> type, Supplier<? extends V> factory) {
        return cast(type, suggestValue(key(type, null, null), factory));
    }

    public <V> V suggest(Class<V> type, Task<?> task, Supplier<? extends V> factory) {
        return cast(type, suggestValue(key(type, requireTask(task), null), factory));
    }

    public <V> V suggest(Class<V> type, String qualifier, Supplier<? extends V> factory) {
        return cast(type, suggestValue(key(type, null, requireQualifier(qualifier)), factory));
    }

    public <V> V suggest(Class<V> type, Task<?> task, String qualifier, Supplier<? extends V> factory) {
        return cast(type, suggestValue(key(type, requireTask(task), requireQualifier(qualifier)), factory));
    }

    public <V> V suggest(TypeRef<V> type, Supplier<? extends V> factory) {
        return cast(type, suggestValue(key(type, null, null), factory));
    }

    public <V> V suggest(TypeRef<V> type, Task<?> task, Supplier<? extends V> factory) {
        return cast(type, suggestValue(key(type, requireTask(task), null), factory));
    }

    public <V> V suggest(TypeRef<V> type, String qualifier, Supplier<? extends V> factory) {
        return cast(type, suggestValue(key(type, null, requireQualifier(qualifier)), factory));
    }

    public <V> V suggest(TypeRef<V> type, Task<?> task, String qualifier, Supplier<? extends V> factory) {
        return cast(type, suggestValue(key(type, requireTask(task), requireQualifier(qualifier)), factory));
    }

    @Override
    public String toString() {
        return "Supplement" + values.keySet();
    }

    // -- internals ------------------------------------------------------------------------------

    private void put(Key key, Object value) {
        Objects.requireNonNull(value, "value");
        if (values.putIfAbsent(key, value) != null) {
            throw new IllegalStateException("Supplement already has " + key);
        }
    }

    private Object requireValue(Key key) {
        Object value = values.get(key);
        if (value == null) {
            throw new IllegalStateException("Supplement has no " + key);
        }
        return value;
    }

    private Optional<Object> probeValue(Key key) {
        return Optional.ofNullable(values.get(key));
    }

    private Object suggestValue(Key key, Supplier<?> factory) {
        Objects.requireNonNull(factory, "factory");
        return values.computeIfAbsent(key, _ -> Objects.requireNonNull(factory.get(), "factory returned null"));
    }

    private static <V> V cast(Class<V> type, Object value) {
        return type.cast(value);
    }

    /** Unchecked, as a generic type can't be checked at runtime; the key's type vouches for it. */
    @SuppressWarnings({"unchecked", "UnusedVariable"})
    private static <V> V cast(TypeRef<V> type, Object value) {
        return (V) value;
    }

    private static Key key(Class<?> type, @Nullable Long taskId, @Nullable String qualifier) {
        return new Key(Objects.requireNonNull(type, "type"), taskId, qualifier);
    }

    private static Key key(TypeRef<?> type, @Nullable Long taskId, @Nullable String qualifier) {
        // TypeRef.of(Foo.class) and Foo.class name the same value
        return new Key(Objects.requireNonNull(type, "type").type(), taskId, qualifier);
    }

    private static Long requireTask(Task<?> task) {
        return Objects.requireNonNull(task, "task").id();
    }

    private static String requireQualifier(String qualifier) {
        return Objects.requireNonNull(qualifier, "qualifier");
    }

    private record Key(Type type, @Nullable Long taskId, @Nullable String qualifier) {
        @Override
        public String toString() {
            return type.getTypeName()
                + (taskId == null ? "" : " for task " + taskId)
                + (qualifier == null ? " without qualifier" : " with qualifier '" + qualifier + "'");
        }
    }
}
