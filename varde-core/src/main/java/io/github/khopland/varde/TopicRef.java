package io.github.khopland.varde;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Immutable, native-image-safe token pairing a persisted topic name with its payload {@link TypeRef}.
 *
 * <p>Declare one constant per topic and share it between producers, handlers, admin calls, and tests:
 *
 * {@snippet :
 * public static final TopicRef<SendReceipt> SEND_RECEIPT =
 *     TopicRef.of("send-receipt", SendReceipt.class);
 * public static final TopicRef<Void> RECALC_TAX =
 *     TopicRef.keyOnly("recalc-tax");
 * }
 *
 * @param <T> payload type ({@code Void} for payload-less key topics)
 */
public record TopicRef<T>(String name, TypeRef<T> payloadType) {

    private static final Pattern SAFE_NAME = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$");

    public TopicRef {
        requireName(name, "TopicRef");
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

    /** Validates that {@code name} is a safe persisted topic name. */
    public static void requireName(String name, String where) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException(where + " must have a non-blank topic name");
        }
        if (!SAFE_NAME.matcher(name).matches()) {
            throw new IllegalArgumentException(
                "Invalid topic name '" + name + "' on " + where
                    + ": must be 1..200 chars matching [A-Za-z0-9][A-Za-z0-9._:/-]*");
        }
    }
}
