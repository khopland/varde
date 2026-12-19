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

import org.jspecify.annotations.Nullable;

/**
 * Polls a SQL table by a {@code bigint} cursor column that grows in <em>commit</em> order.
 * Implements {@link ReverseCursorSource}, {@link Bounded}, and {@link Lag}.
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
public final class JdbcFeedSource<E> implements ReverseCursorSource<JdbcRow<E>, Long>, Bounded<JdbcRow<E>, Long>,
    Lag<Long> {

    @FunctionalInterface
    public interface RowMapper<E> {
        E map(ResultSet rs) throws SQLException;
    }

    /** How long counting the rows behind may take unless set. */
    public static final Duration DEFAULT_LAG_TIMEOUT = Duration.ofSeconds(5);

    private static final String NAME = "[A-Za-z_][A-Za-z0-9_]*";
    /** A table, perhaps in a schema, perhaps with an alias. */
    private static final Pattern TABLE = Pattern.compile(NAME + "(\\." + NAME + ")?( +([Aa][Ss] +)?" + NAME + ")?");
    /** A column, perhaps of a table or an alias, perhaps in a schema. */
    private static final Pattern COLUMN = Pattern.compile("(" + NAME + "\\.){0,2}" + NAME);
    /** What the cursor column is selected as, whatever its own name is and whatever else is selected. */
    private static final String CURSOR_LABEL = "varde_feed_cursor";

    private final DataSource dataSource;
    private final String table;
    private final String cursorColumn;
    private final RowMapper<E> mapper;
    private final String readSql;
    private final String readBackwardSql;
    private final String readBackwardBoundedSql;
    private final String latestSql;
    private final String lagSql;
    private final int lagTimeoutSeconds;

    private JdbcFeedSource(Builder<E> b) {
        this.dataSource = b.dataSource;
        this.table = b.table;
        this.cursorColumn = b.cursorColumn;
        this.mapper = b.mapper;
        String wherePrefix = b.whereClause == null ? "" : "(" + b.whereClause + ") AND ";
        String whereOnly = b.whereClause == null ? "" : " WHERE " + b.whereClause;
        this.readSql = "SELECT " + b.selectColumns + ", " + cursorColumn + " AS " + CURSOR_LABEL + " FROM " + table
            + " WHERE " + wherePrefix + cursorColumn + " > ? ORDER BY " + cursorColumn + " ASC LIMIT ?";
        this.readBackwardSql = "SELECT " + b.selectColumns + ", " + cursorColumn + " AS " + CURSOR_LABEL + " FROM " + table
            + " WHERE " + wherePrefix + cursorColumn + " <= ? ORDER BY " + cursorColumn + " DESC LIMIT ?";
        this.readBackwardBoundedSql = "SELECT " + b.selectColumns + ", " + cursorColumn + " AS " + CURSOR_LABEL + " FROM " + table
            + " WHERE " + wherePrefix + cursorColumn + " <= ? AND " + cursorColumn + " > ? ORDER BY " + cursorColumn + " DESC LIMIT ?";
        this.latestSql = "SELECT MAX(" + cursorColumn + ") FROM " + table + whereOnly;
        this.lagSql = "SELECT COUNT(*) FROM " + table + " WHERE " + wherePrefix + cursorColumn + " > ?";
        this.lagTimeoutSeconds = Math.clamp(b.lagTimeout.plusMillis(999).toSeconds(), 1, Integer.MAX_VALUE);
    }

    /**
     * Starts a source.
     *
     * @param table        the table, with its schema and an alias if need be: {@code app.events e}
     * @param cursorColumn the column, qualified if need be: {@code e.id}
     */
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

    /** Below every value the cursor column can have, 0 and negative ones too. */
    @Override
    public Long beginning(String partition) {
        return Long.MIN_VALUE;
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
                    long id = rs.getLong(CURSOR_LABEL);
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
    public Page<JdbcRow<E>, Long> readBackward(String partition, Long cursor, int max) throws SQLException {
        return readBackward(partition, cursor, null, max);
    }

    @Override
    public Page<JdbcRow<E>, Long> readBackward(String partition, Long cursor, @Nullable Long stopAfter, int max) throws SQLException {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        if (stopAfter != null && cursor <= stopAfter) {
            return Page.empty(stopAfter);
        }
        if (cursor == Long.MIN_VALUE) {
            return Page.empty(cursor);
        }
        String sql = stopAfter == null ? readBackwardSql : readBackwardBoundedSql;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, cursor);
            if (stopAfter != null) {
                ps.setLong(2, stopAfter);
                ps.setInt(3, max + 1);
            } else {
                ps.setInt(2, max + 1);
            }
            try (ResultSet rs = ps.executeQuery()) {
                List<JdbcRow<E>> rows = new ArrayList<>();
                boolean more = false;
                while (rs.next()) {
                    if (rows.size() == max) {
                        more = true;
                        break;
                    }
                    long id = rs.getLong(CURSOR_LABEL);
                    E value = Objects.requireNonNull(mapper.map(rs), "mapped row");
                    rows.add(new JdbcRow<>(id, value));
                }
                if (rows.isEmpty()) {
                    return Page.empty(stopAfter != null ? stopAfter : cursor);
                }
                long oldest = rows.getLast().cursor();
                long next = oldest == Long.MIN_VALUE ? Long.MIN_VALUE : oldest - 1;
                if (stopAfter != null) {
                    boolean hasMore = more && oldest != Long.MIN_VALUE && next > stopAfter;
                    return Page.of(rows, hasMore ? next : stopAfter, hasMore);
                }
                return Page.of(rows, next, more && oldest != Long.MIN_VALUE);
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

    /** The highest value in the table, or {@link #beginning} while it has no rows. */
    @Override
    public Long latest(String partition) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(latestSql);
             ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
                long highest = rs.getLong(1);
                if (!rs.wasNull()) {
                    return highest;
                }
            }
            return beginning(partition);
        }
    }

    /** Counts the rows after the cursor, which fails if it takes longer than {@linkplain Builder#lagTimeout allowed}. */
    @Override
    public long behind(String partition, Long cursor) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(lagSql)) {
            ps.setQueryTimeout(lagTimeoutSeconds);
            ps.setLong(1, cursor);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    private static String checkIdentifier(Pattern pattern, String name, String label) {
        Objects.requireNonNull(name, label);
        if (!pattern.matcher(name).matches()) {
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
        private Duration lagTimeout = DEFAULT_LAG_TIMEOUT;

        private Builder(DataSource dataSource, String table, String cursorColumn, RowMapper<E> mapper) {
            this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
            this.table = checkIdentifier(TABLE, table, "table");
            this.cursorColumn = checkIdentifier(COLUMN, cursorColumn, "cursorColumn");
            this.mapper = Objects.requireNonNull(mapper, "mapper");
        }

        /**
         * Comma-separated columns to select; defaults to {@code *}. The cursor column is selected after
         * them in any case.
         */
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

        /**
         * How long counting the rows a partition is behind may take, rounded up to whole seconds: 5 seconds
         * unless set. The lag is shown as unknown if it takes longer.
         */
        public Builder<E> lagTimeout(Duration timeout) {
            if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
                throw new IllegalArgumentException("lagTimeout must be > 0, not " + timeout);
            }
            this.lagTimeout = timeout;
            return this;
        }

        public JdbcFeedSource<E> build() {
            return new JdbcFeedSource<>(this);
        }
    }
}
