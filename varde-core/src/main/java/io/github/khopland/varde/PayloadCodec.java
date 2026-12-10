package io.github.khopland.varde;

import org.jspecify.annotations.Nullable;

/**
 * Byte-native serializer for task payloads stored in Postgres {@code bytea}.
 *
 * @param <T> payload type
 */
public interface PayloadCodec<T> {

    /** Short content-type tag persisted alongside the payload (e.g. {@code json}, {@code text}, {@code bin}). */
    String contentType();

    byte[] encode(T payload);

    @Nullable T decode(byte[] bytes);
}
