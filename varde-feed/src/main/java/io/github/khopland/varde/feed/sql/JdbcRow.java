package io.github.khopland.varde.feed.sql;

import java.util.Objects;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * A row read by {@link JdbcFeedSource}, pairing its monotonic {@code long} sequence cursor with the
 * mapped domain value.
 */
@Experimental
public record JdbcRow<E>(long cursor, E value) {

    public JdbcRow {
        Objects.requireNonNull(value, "value");
    }
}
