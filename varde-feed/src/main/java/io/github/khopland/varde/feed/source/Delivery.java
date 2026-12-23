package io.github.khopland.varde.feed.source;

import java.util.Objects;
import java.util.function.Function;

import io.github.khopland.varde.engine.EngineSupport;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * A message received from an {@link AckSource}, with the receipt that acknowledges it.
 *
 * <p>A source that can't decode a message returns {@link #undecodable} in its place rather than
 * throwing or dropping it, so the feed's {@link io.github.khopland.varde.feed.PoisonPolicy} decides
 * what happens to it, and the rest of the batch isn't lost.
 *
 * @param value   what {@link #entry} returns, or null if the message couldn't be decoded
 * @param failure why the message couldn't be decoded, or null if it was
 * @param <E>     entry type
 * @param <R>     receipt type
 */
@Experimental
public record Delivery<E, R>(@Nullable E value, R receipt, @Nullable Exception failure) {

    public Delivery {
        Objects.requireNonNull(receipt, "receipt");
        if ((value == null) == (failure == null)) {
            throw new IllegalArgumentException("A delivery has either an entry or a failure");
        }
    }

    public static <E, R> Delivery<E, R> of(E entry, R receipt) {
        return new Delivery<>(entry, receipt, null);
    }

    /** A message that couldn't be decoded, and why. */
    public static <E, R> Delivery<E, R> undecodable(R receipt, Exception cause) {
        return new Delivery<>(null, receipt, cause);
    }

    /** @throws IllegalStateException for an {@linkplain #undecodable undecodable} delivery */
    public E entry() {
        if (value == null) {
            throw new IllegalStateException("Delivery " + receipt + " could not be decoded", failure);
        }
        return value;
    }

    public boolean decoded() {
        return value != null;
    }

    /** This delivery with its entry transformed, or undecodable if {@code mapper} fails. */
    public <T> Delivery<T, R> map(Function<? super E, ? extends T> mapper) {
        if (value == null) {
            return new Delivery<>(null, receipt, failure);
        }
        try {
            return of(mapper.apply(value), receipt);
        } catch (Throwable t) {
            return undecodable(receipt, EngineSupport.asException(t));
        }
    }
}
