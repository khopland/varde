package io.github.khopland.varde.feed.sql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;
import javax.sql.DataSource;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Polls a SQL table by a {@code bigint} cursor column that grows in <em>commit</em> order.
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
 *         return JdbcFeedSource.table(dataSource, "legacy_events", "id", rs -> rs.getString("payload"));
 *     }
 *
 *     @Override public void onEntry(JdbcRow<String> row, FeedContext ctx) {
 *         ctx.push(EventsHandler.class, Long.toString(row.cursor()), row.value());
 *     }
 * }
 * }</pre>
 */
@Experimental
public final class JdbcFeedSource<E> implements ReverseCursorSource<JdbcRow<E>, Long>, Bounded<JdbcRow<E>, Long>,
    Lag<Long> {

    @FunctionalInterface
    public interface RowMapper<E> {
        E map(ResultSet rs) throws SQLException;
    }

    private static final String NAME = "[A-Za-z_][A-Za-z0-9_]*";
    /** A table, perhaps in a schema, perhaps with an alias. */
    private static final Pattern TABLE = Pattern.compile(NAME + "(\\." + NAME + ")?( +([Aa][Ss] +)?" + NAME + ")?");
    /** A column, perhaps of a table or an alias, perhaps in a schema. */
    private static final Pattern COLUMN = Pattern.compile("(" + NAME + "\\.){0,2}" + NAME);
    /** What the cursor column is selected as, whatever its own name is and whatever else is selected. */
    private static final String CURSOR = "varde_feed_cursor";

    private final DataSource dataSource;
    private final String table;
    private final String column;
    private final RowMapper<E> mapper;
    private final String columns;
    private final String filter;
    private final Duration lagTimeout;

    private JdbcFeedSource(DataSource dataSource, String table, String column, RowMapper<E> mapper, String columns, String filter,
                           Duration lagTimeout) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.table = check(TABLE, table, "table");
        this.column = check(COLUMN, column, "cursorColumn");
        this.mapper = Objects.requireNonNull(mapper, "mapper");
        this.columns = columns;
        this.filter = filter;
        this.lagTimeout = lagTimeout;
        if (columns.isBlank() || filter.isBlank() || !lagTimeout.isPositive()) {
            throw new IllegalArgumentException("select and where must not be blank, and lagTimeout must be > 0");
        }
    }

    private static String check(Pattern pattern, String name, String label) {
        if (!pattern.matcher(Objects.requireNonNull(name, label)).matches()) {
            throw new IllegalArgumentException("Invalid SQL " + label + " identifier: '" + name + "'");
        }
        return name;
    }

    /**
     * Reads every row and column of a table.
     *
     * @param table        the table, with its schema and an alias if need be: {@code app.events e}
     * @param cursorColumn the column, which must grow in commit order, qualified if need be: {@code e.id}
     */
    public static <E> JdbcFeedSource<E> table(DataSource dataSource, String table, String cursorColumn, RowMapper<E> mapper) {
        return new JdbcFeedSource<>(dataSource, table, cursorColumn, mapper, "*", "TRUE", Duration.ofSeconds(5));
    }

    /** This source reading these comma-separated columns only. The cursor column is selected after them in any case. */
    public JdbcFeedSource<E> select(String columns) {
        return new JdbcFeedSource<>(dataSource, table, column, mapper, columns, filter, lagTimeout);
    }

    /** This source reading the rows only that match a SQL predicate. */
    public JdbcFeedSource<E> where(String predicate) {
        return new JdbcFeedSource<>(dataSource, table, column, mapper, columns, predicate, lagTimeout);
    }

    /**
     * This source with another limit on how long counting the rows a partition is behind may take, rounded up to whole
     * seconds: 5 seconds unless set. The lag is shown as unknown if it takes longer.
     */
    public JdbcFeedSource<E> lagTimeout(Duration timeout) {
        return new JdbcFeedSource<>(dataSource, table, column, mapper, columns, filter, timeout);
    }

    @Override
    public String description() {
        return "SQL table " + table + " (" + column + ")";
    }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.number();
    }

    /** Below every value the cursor column can have, 0 and negative ones too. */
    @Override
    public Long beginning(String partition) {
        return Long.MIN_VALUE;
    }

    @Override
    public Page<JdbcRow<E>, Long> read(String partition, Long cursor, int max) throws SQLException {
        List<JdbcRow<E>> rows = rows("{c} > ? AND {c} <= ? ORDER BY {c}", cursor, Long.MAX_VALUE, max);
        boolean more = rows.size() > max;
        List<JdbcRow<E>> page = more ? rows.subList(0, max) : rows;
        return page.isEmpty() ? Page.empty(cursor) : Page.of(page, page.getLast().cursor(), more);
    }

    @Override
    public Page<JdbcRow<E>, Long> readBackward(String partition, Long cursor, @Nullable Long stopAfter, int max) throws SQLException {
        long stop = stopAfter != null ? stopAfter : Long.MIN_VALUE;
        if (cursor <= stop) {
            return Page.empty(stop);
        }
        List<JdbcRow<E>> rows = rows("{c} > ? AND {c} <= ? ORDER BY {c} DESC", stop, cursor, max);
        if (rows.size() <= max) {
            return rows.isEmpty() ? Page.empty(stopAfter != null ? stop : cursor)
                : Page.last(rows, stopAfter != null ? stop : rows.getLast().cursor() - 1);
        }
        List<JdbcRow<E>> page = rows.subList(0, max);
        return Page.more(page, page.getLast().cursor() - 1);
    }

    /** One row more than {@code max}, if there is, which tells that there are more. */
    private List<JdbcRow<E>> rows(String range, long after, long upto, int max) throws SQLException {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        String sql = "SELECT " + columns + ", " + column + " AS " + CURSOR + " FROM " + table + " WHERE (" + filter + ") AND "
            + range.replace("{c}", column) + " LIMIT ?";
        return query(sql, 0, rs -> new JdbcRow<>(rs.getLong(CURSOR), mapper.map(rs)), after, upto, max + 1L);
    }

    private <T> List<T> query(String sql, int timeoutSeconds, RowMapper<T> rowMapper, long... parameters) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(timeoutSeconds);
            for (int i = 0; i < parameters.length; i++) {
                ps.setLong(i + 1, parameters[i]);
            }
            List<T> rows = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(rowMapper.map(rs));
                }
            }
            return rows;
        }
    }

    @Override
    public Long after(String partition, JdbcRow<E> entry) {
        return entry.cursor();
    }

    /** The highest value in the table, or {@link #beginning} while it has no rows. */
    @Override
    public Long latest(String partition) throws SQLException {
        String highest = "SELECT COALESCE(MAX(" + column + "), " + Long.MIN_VALUE + ") FROM " + table + " WHERE " + filter;
        return query(highest, 0, rs -> rs.getLong(1)).getFirst();
    }

    /** Counts the rows after the cursor, which fails if it takes longer than {@linkplain #lagTimeout allowed}. */
    @Override
    public long behind(String partition, Long cursor) throws SQLException {
        return query("SELECT COUNT(*) FROM " + table + " WHERE (" + filter + ") AND " + column + " > ?",
            Math.clamp(lagTimeout.plusMillis(999).toSeconds(), 1, Integer.MAX_VALUE), rs -> rs.getLong(1), cursor).getFirst();
    }
}
