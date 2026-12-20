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

    /**
     * Decodes {@code bytes} written with the given persisted {@code contentType}.
     * Override to handle format evolution, compression, or envelope encryption based on {@code contentType}.
     */
    default @Nullable T decode(byte[] bytes, String contentType) {
        return decode(bytes);
    }
}
