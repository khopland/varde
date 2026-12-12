package io.github.khopland.varde.feed.source;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * A single message received from an {@link AckSource}, paired with the receipt used to acknowledge
 * it.
 *
 * <p>A source that can't decode a message returns {@link #undecodable} in its place rather than
 * throwing or dropping it, so the feed's {@link io.github.khopland.varde.feed.PoisonPolicy} decides
 * what happens to it, and the rest of the batch isn't lost.
 *
 * @param <E> entry type
 * @param <R> receipt type
 */
public final class Delivery<E, R> {

    private final @Nullable E entry;
    private final R receipt;
    private final @Nullable Exception failure;

    private Delivery(@Nullable E entry, R receipt, @Nullable Exception failure) {
        this.entry = entry;
        this.receipt = Objects.requireNonNull(receipt, "receipt");
        this.failure = failure;
    }

    public static <E, R> Delivery<E, R> of(E entry, R receipt) {
        return new Delivery<>(Objects.requireNonNull(entry, "entry"), receipt, null);
    }

    /** A message that couldn't be decoded, and why. */
    public static <E, R> Delivery<E, R> undecodable(R receipt, Exception cause) {
        return new Delivery<>(null, receipt, Objects.requireNonNull(cause, "cause"));
    }

    /**
     * The decoded entry.
     *
     * @throws IllegalStateException for an {@linkplain #undecodable undecodable} delivery
     */
    public E entry() {
        if (entry == null) {
            throw new IllegalStateException("Delivery " + receipt + " could not be decoded", failure);
        }
        return entry;
    }

    public R receipt() {
        return receipt;
    }

    /** Why the message couldn't be decoded, or {@code null} when it was. */
    public @Nullable Exception failure() {
        return failure;
    }

    public boolean decoded() {
        return failure == null;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Delivery<?, ?> other
            && Objects.equals(entry, other.entry)
            && receipt.equals(other.receipt)
            && Objects.equals(failure, other.failure);
    }

    @Override
    public int hashCode() {
        return Objects.hash(entry, receipt, failure);
    }

    @Override
    public String toString() {
        return failure == null
            ? "Delivery[entry=" + entry + ", receipt=" + receipt + "]"
            : "Delivery[undecodable, receipt=" + receipt + ", failure=" + failure + "]";
    }
}
