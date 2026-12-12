package io.github.khopland.varde.feed.source;

import java.util.Objects;

/**
 * A single message received from an {@link AckSource}, paired with the receipt used to acknowledge it.
 */
public record Delivery<E, R>(E entry, R receipt) {

    public Delivery {
        Objects.requireNonNull(entry, "entry");
        Objects.requireNonNull(receipt, "receipt");
    }

    public static <E, R> Delivery<E, R> of(E entry, R receipt) {
        return new Delivery<>(entry, receipt);
    }
}
