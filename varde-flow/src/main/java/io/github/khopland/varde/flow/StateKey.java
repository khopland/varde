package io.github.khopland.varde.flow;

import java.util.Objects;

import io.github.khopland.varde.TypeRef;

/**
 * Typed key for live run state written with {@link Flow#publish(StateKey, Object)} and read with
 * {@link RunHandle#query(StateKey)}.
 *
 * @param <V> state value type
 */
public record StateKey<V>(String name, TypeRef<V> valueType) {

    public StateKey {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(valueType, "valueType");
        if (name.isBlank()) {
            throw new IllegalArgumentException("State key name must not be blank");
        }
    }

    public static <V> StateKey<V> of(String name, Class<V> value) {
        return new StateKey<>(name, TypeRef.of(value));
    }

    public static <V> StateKey<V> of(String name, TypeRef<V> value) {
        return new StateKey<>(name, value);
    }
}
