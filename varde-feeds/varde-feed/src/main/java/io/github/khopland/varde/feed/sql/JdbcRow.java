package io.github.khopland.varde.feed.sql;

import java.util.Objects;

/**
 * A row read by {@link JdbcFeedSource}, pairing its monotonic {@code long} sequence cursor with the
 * mapped domain value.
 */
public record JdbcRow<E>(long cursor, E value) {

    public JdbcRow {
        Objects.requireNonNull(value, "value");
    }
}
