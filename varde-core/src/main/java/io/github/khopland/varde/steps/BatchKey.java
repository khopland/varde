package io.github.khopland.varde.steps;

import java.util.Objects;

/**
 * Identity-keyed handle for a batch-wide value shared by all tasks in one {@link Pipeline} run.
 *
 * <pre>{@code
 * static final BatchKey<ExchangeRates> RATES = BatchKey.of("exchange-rates");
 * }</pre>
 *
 * @param <V> value type
 */
public final class BatchKey<V> implements SupplementKey<V> {

    private final String name;

    private BatchKey(String name) {
        Objects.requireNonNull(name, "name");
        if (name.isBlank()) {
            throw new IllegalArgumentException("BatchKey name must not be blank");
        }
        this.name = name;
    }

    public static <V> BatchKey<V> of(String name) {
        return new BatchKey<>(name);
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public String toString() {
        return "BatchKey[" + name + "]";
    }
}
