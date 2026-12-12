package io.github.khopland.varde.feed.sql;

import java.util.Objects;
import java.util.function.Consumer;
import javax.sql.DataSource;

/**
 * Discoverable one-line factories for {@link JdbcFeedSource}.
 */
public final class SqlFeeds {

    private SqlFeeds() {}

    /** Polls {@code table} ordered by {@code cursorColumn}, which must grow in commit order (see {@link JdbcFeedSource}). */
    public static <E> JdbcFeedSource<E> table(
        DataSource dataSource,
        String table,
        String cursorColumn,
        JdbcFeedSource.RowMapper<E> mapper
    ) {
        return JdbcFeedSource.builder(dataSource, table, cursorColumn, mapper).build();
    }

    /** Polls {@code table} ordered by {@code cursorColumn}, which must grow in commit order (see {@link JdbcFeedSource}) with custom builder settings. */
    public static <E> JdbcFeedSource<E> table(
        DataSource dataSource,
        String table,
        String cursorColumn,
        JdbcFeedSource.RowMapper<E> mapper,
        Consumer<JdbcFeedSource.Builder<E>> configure
    ) {
        JdbcFeedSource.Builder<E> b = JdbcFeedSource.builder(dataSource, table, cursorColumn, mapper);
        Objects.requireNonNull(configure, "configure").accept(b);
        return b.build();
    }
}
