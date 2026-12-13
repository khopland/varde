package io.github.khopland.varde.flow;

import java.util.Objects;

import io.github.khopland.varde.TypeRef;

/**
 * Typed reference to a signal: a message sent to a running workflow with {@link VardeFlows#signal} or
 * {@link RunHandle#signal}, and received with {@link Flow#await(SignalRef)} or {@link Flow#awaitAny}.
 *
 * @param <S> payload type ({@link Void} for signals without a payload)
 */
public record SignalRef<S>(String name, TypeRef<S> payloadType) {

    public SignalRef {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(payloadType, "payloadType");
        if (name.isBlank()) {
            throw new IllegalArgumentException("Signal name must not be blank");
        }
    }

    public static <S> SignalRef<S> of(String name, Class<S> payload) {
        return new SignalRef<>(name, TypeRef.of(payload));
    }

    public static <S> SignalRef<S> of(String name, TypeRef<S> payload) {
        return new SignalRef<>(name, payload);
    }

    public static SignalRef<Void> ofVoid(String name) {
        return new SignalRef<>(name, TypeRef.of(Void.class));
    }
}
