package io.github.khopland.varde;

import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/**
 * A header with a type, for {@link Task#header(HeaderKey)} and {@link TaskDraft.Builder#header(HeaderKey, Object)}.
 *
 * <p>Name the ones that follow a chain of work in {@link Varde.Builder#propagateHeaders}: a task then hands them on to the
 * tasks it pushes. A header with an {@link #withMdcKey MDC key} is also in the logging context while such a task runs.
 *
 * {@snippet :
 * static final HeaderKey<Long> SHOP = HeaderKey.ofLong("shop-id").withMdcKey("shopId");
 *
 * Varde.builder(dataSource).propagateHeaders(HeaderKey.CORRELATION_ID, SHOP);
 * long shop = task.requireHeader(SHOP);
 * }
 *
 * @param <T> type of the value
 */
public final class HeaderKey<T> {

    /** {@code correlation-id}, {@code correlationId} in the MDC. */
    public static final HeaderKey<String> CORRELATION_ID = ofString("correlation-id").withMdcKey("correlationId");
    /** {@code tenant-id}, {@code tenantId} in the MDC. */
    public static final HeaderKey<String> TENANT_ID = ofString("tenant-id").withMdcKey("tenantId");
    /** {@code actor-id}, {@code actorId} in the MDC: who the work is done for. */
    public static final HeaderKey<String> ACTOR_ID = ofString("actor-id").withMdcKey("actorId");

    private final String name;
    private final Function<T, String> encoder;
    private final Function<String, T> decoder;
    private final @Nullable String mdcKey;

    private HeaderKey(String name, Function<T, String> encoder, Function<String, T> decoder, @Nullable String mdcKey) {
        this.name = name;
        this.encoder = encoder;
        this.decoder = decoder;
        this.mdcKey = mdcKey;
    }

    /** A key whose values {@code encoder} writes and {@code decoder} reads. */
    public static <T> HeaderKey<T> of(String name, Function<T, String> encoder, Function<String, T> decoder) {
        if (Checks.notBlank(name, "header name").indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Postgres can't store the character 0 in a header name");
        }
        return new HeaderKey<>(name, Objects.requireNonNull(encoder, "encoder"), Objects.requireNonNull(decoder, "decoder"), null);
    }

    /** A string header key (shorthand for {@link #ofString(String)}). */
    public static HeaderKey<String> of(String name) {
        return ofString(name);
    }

    public static HeaderKey<String> ofString(String name) {
        return of(name, value -> value, value -> value);
    }

    public static HeaderKey<UUID> ofUuid(String name) {
        return of(name, UUID::toString, UUID::fromString);
    }

    public static HeaderKey<Long> ofLong(String name) {
        return of(name, value -> Long.toString(value), Long::valueOf);
    }

    public static HeaderKey<Integer> ofInt(String name) {
        return of(name, value -> Integer.toString(value), Integer::valueOf);
    }

    public static <E extends Enum<E>> HeaderKey<E> ofEnum(String name, Class<E> type) {
        Objects.requireNonNull(type, "type");
        return of(name, Enum::name, value -> Enum.valueOf(type, value));
    }

    /** This key, with its value in the SLF4J MDC under {@code key} where it is {@linkplain Varde.Builder#propagateHeaders propagated}. */
    public HeaderKey<T> withMdcKey(String key) {
        return new HeaderKey<>(name, encoder, decoder, Checks.notBlank(key, "MDC key"));
    }

    public String name() {
        return name;
    }

    /** Where the value is in the MDC, or null for nowhere. */
    public @Nullable String mdcKey() {
        return mdcKey;
    }

    public String encode(T value) {
        return Objects.requireNonNull(encoder.apply(Objects.requireNonNull(value, "value")), "encoder returned null");
    }

    /** @throws IllegalArgumentException if {@code text} is no such value */
    public T decode(String text) {
        try {
            return Objects.requireNonNull(decoder.apply(Objects.requireNonNull(text, "text")), "decoder returned null");
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Header '" + name + "' has a value that its key can't read", e);
        }
    }

    /** Two keys are equal if they have the same name. */
    @Override
    public boolean equals(@Nullable Object o) {
        return o instanceof HeaderKey<?> other && name.equals(other.name);
    }

    @Override
    public int hashCode() {
        return name.hashCode();
    }

    @Override
    public String toString() {
        return "HeaderKey[" + name + "]";
    }
}
