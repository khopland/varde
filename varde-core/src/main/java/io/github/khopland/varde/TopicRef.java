package io.github.khopland.varde;

import java.util.Objects;

/**
 * Typed reference to a task topic, shared between producers, workers, and admin operations.
 *
 * @param <T> payload type
 */
public record TopicRef<T>(String name, TypeRef<T> payloadType) {

    public TopicRef {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(payloadType, "payloadType");
        if (name.isBlank()) {
            throw new IllegalArgumentException("Topic name must not be blank");
        }
    }

    public static <T> TopicRef<T> of(String name, Class<T> payloadClass) {
        return new TopicRef<>(name, TypeRef.of(payloadClass));
    }

    public static <T> TopicRef<T> of(String name, TypeRef<T> payloadType) {
        return new TopicRef<>(name, payloadType);
    }
}
