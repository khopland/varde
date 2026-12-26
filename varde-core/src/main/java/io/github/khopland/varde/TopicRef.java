package io.github.khopland.varde;

import io.github.khopland.varde.extension.SpecResolver;
import java.util.Objects;

/**
 * Lightweight, immutable, native-image-safe token pairing a persisted topic name with its payload
 * {@link TypeRef}.
 *
 * <p>Useful with annotation-driven {@code @VardeTask(name = "welcome-email")} handlers or across
 * producer/consumer boundaries where defining a {@link TopicSpec} marker interface is unnecessary.
 *
 * @param <T> payload type ({@code Void} for payload-less key topics)
 */
public record TopicRef<T>(String name, TypeRef<T> payloadType) {

    public TopicRef {
        Objects.requireNonNull(name, "name");
        SpecResolver.requireName(name, "TopicRef");
        Objects.requireNonNull(payloadType, "payloadType");
    }

    /** Creates a typed topic reference for {@code name} with a class payload type. */
    public static <T> TopicRef<T> of(String name, Class<T> payloadType) {
        return new TopicRef<>(name, TypeRef.of(Objects.requireNonNull(payloadType, "payloadType")));
    }

    /** Creates a typed topic reference for {@code name} with a generic {@link TypeRef} payload type. */
    public static <T> TopicRef<T> of(String name, TypeRef<T> payloadType) {
        return new TopicRef<>(name, payloadType);
    }

    /** Creates a payload-less key-only topic reference for {@code name}. */
    public static TopicRef<Void> keyOnly(String name) {
        return new TopicRef<>(name, TypeRef.of(Void.class));
    }
}
