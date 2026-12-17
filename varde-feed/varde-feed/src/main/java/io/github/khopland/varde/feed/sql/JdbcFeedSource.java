package io.github.khopland.varde.feed.sql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;
import javax.sql.DataSource;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.SeeksToLatest;

import org.jspecify.annotations.Nullable;

/**
 * Polls a SQL table by a {@code bigint} cursor column that grows in <em>commit</em> order.
 * Implements {@link Bounded}, {@link SeeksToLatest}, and {@link Lag}.
 *
 * <p><strong>The cursor column must never commit out of order.</strong> Each read takes the rows
 * after the cursor ({@code WHERE col > ?}) and moves the cursor past the last one, so a row that
 * commits with a value below the cursor is never read. A plain auto-increment, identity or
 * sequence column does <em>not</em> qualify when several transactions insert at once: a sequence
 * hands out values when a transaction asks, not when it commits, so transaction A can take 41,
 * transaction B take 42 and commit first, the feed read 42, and A's row 41 is skipped for good.
 * Use a column that is assigned in commit order, for example by a single writer, or by writers
 * that take a lock on the table (or on a counter row) before assigning the value and hold it
 * until they commit. For a transactional outbox, pushing Varde tasks in the writing transaction
 * avoids the problem altogether.
 *
 * <pre>{@code
 * public class LegacyOutboxFeed implements FeedHandler<JdbcRow<String>> {
 *     @Override public FeedSource source() {
 *         return SqlFeeds.table(dataSource, "legacy_events", "id", rs -> rs.getString("payload"));
 *     }
 *
 *     @Override public void onEntry(JdbcRow<String> row, FeedContext ctx) {
 *         ctx.push(EventsHandler.class, Long.toString(row.cursor()), row.value());
 *     }
 * }
 * }</pre>
 */
public final class JdbcFeedSource<E> implements CursorSource<JdbcRow<E>, Long>, Bounded<JdbcRow<E>, Long>,
    SeeksToLatest<Long>, Lag<Long> {

    @FunctionalInterface
    public interface RowMapper<E> {
        E map(ResultSet rs) throws SQLException;
    }

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)?");

    private final DataSource dataSource;
    private final String table;
    private final String cursorColumn;
    private final RowMapper<E> mapper;
    private final String readSql;
    private final String latestSql;
    private final String lagSql;

    private JdbcFeedSource(Builder<E> b) {
        this.dataSource = b.dataSource;
        this.table = b.table;
        this.cursorColumn = b.cursorColumn;
        this.mapper = b.mapper;
        String wherePrefix = b.whereClause == null ? "" : "(" + b.whereClause + ") AND ";
        String whereOnly = b.whereClause == null ? "" : " WHERE " + b.whereClause;
        this.readSql = "SELECT " + b.selectColumns + " FROM " + table
            + " WHERE " + wherePrefix + cursorColumn + " > ? ORDER BY " + cursorColumn + " ASC LIMIT ?";
        this.latestSql = "SELECT COALESCE(MAX(" + cursorColumn + "), 0) FROM " + table + whereOnly;
        this.lagSql = "SELECT COUNT(*) FROM " + table + " WHERE " + wherePrefix + cursorColumn + " > ?";
    }

    public static <E> Builder<E> builder(DataSource dataSource, String table, String cursorColumn, RowMapper<E> mapper) {
        return new Builder<>(dataSource, table, cursorColumn, mapper);
    }

    @Override
    public String description() {
        return "SQL table " + table + " (" + cursorColumn + ")";
    }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.number();
    }

    @Override
    public Long beginning(String partition) {
        return 0L;
    }

    @Override
    public Page<JdbcRow<E>, Long> read(String partition, Long cursor, int max) throws SQLException {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(readSql)) {
            ps.setLong(1, cursor);
            ps.setInt(2, max + 1);
            try (ResultSet rs = ps.executeQuery()) {
                List<JdbcRow<E>> rows = new ArrayList<>();
                boolean more = false;
                while (rs.next()) {
                    if (rows.size() == max) {
                        more = true;
                        break;
                    }
                    long id = rs.getLong(cursorColumn);
                    E value = Objects.requireNonNull(mapper.map(rs), "mapped row");
                    rows.add(new JdbcRow<>(id, value));
                }
                if (rows.isEmpty()) {
                    return Page.empty(cursor);
                }
                return Page.of(rows, rows.getLast().cursor(), more);
            }
        }
    }

    @Override
    public Long after(String partition, JdbcRow<E> entry) {
        return entry.cursor();
    }

    @Override
    public int compare(String partition, Long left, Long right) {
        return Long.compare(left, right);
    }

    @Override
    public Long latest(String partition) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(latestSql);
             ResultSet rs = ps.executeQuery()) {
            return rs.next() ? rs.getLong(1) : 0L;
        }
    }

    @Override
    public long behind(String partition, Long cursor) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(lagSql)) {
            ps.setLong(1, cursor);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    private static String checkIdentifier(String name, String label) {
        Objects.requireNonNull(name, label);
        if (!IDENTIFIER.matcher(name).matches()) {
            throw new IllegalArgumentException("Invalid SQL " + label + " identifier: '" + name + "'");
        }
        return name;
    }

    public static final class Builder<E> {
        private final DataSource dataSource;
        private final String table;
        private final String cursorColumn;
        private final RowMapper<E> mapper;
        private String selectColumns = "*";
        private @Nullable String whereClause;

        private Builder(DataSource dataSource, String table, String cursorColumn, RowMapper<E> mapper) {
            this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
            this.table = checkIdentifier(table, "table");
            this.cursorColumn = checkIdentifier(cursorColumn, "cursorColumn");
            this.mapper = Objects.requireNonNull(mapper, "mapper");
        }

        /** Comma-separated columns to select (must include {@code cursorColumn}); defaults to {@code *}. */
        public Builder<E> select(String columns) {
            Objects.requireNonNull(columns, "columns");
            if (columns.isBlank()) {
                throw new IllegalArgumentException("select columns must not be blank");
            }
            this.selectColumns = columns;
            return this;
        }

        /** Optional static SQL filter predicate (without leading {@code WHERE}). */
        public Builder<E> where(String predicate) {
            Objects.requireNonNull(predicate, "predicate");
            if (predicate.isBlank()) {
                throw new IllegalArgumentException("where predicate must not be blank");
            }
            this.whereClause = predicate;
            return this;
        }

        public JdbcFeedSource<E> build() {
            return new JdbcFeedSource<>(this);
        }
    }
}
