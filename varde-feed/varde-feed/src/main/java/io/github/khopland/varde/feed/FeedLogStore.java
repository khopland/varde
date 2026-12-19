package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.SqlSchema;

import org.jspecify.annotations.Nullable;

/** SQL for the logs of published feeds: {@code varde.feed_log} and {@code varde.feed_log_event}. */
final class FeedLogStore {

    static final int DELETE_BATCH = 5_000;
    private static final int MIN_NUMBER_BATCH = 1_000;
    private static final String EVENT_COLUMNS =
        "log_position, event_id, event_key, content_type, payload, appended_at, published_at";

    /** An event as stored. */
    @SuppressWarnings("ArrayRecordComponent")
    record Row(
        long position,
        UUID id,
        @Nullable String key,
        String contentType,
        byte[] payload,
        Instant appendedAt,
        Instant publishedAt
    ) {}

    /** Events read together with the state their log was in. */
    record Window(long trimmed, long last, Instant createdAt, List<Row> rows) {}

    /** The first and last positions a log can be read from. */
    record Bounds(long trimmed, long last) {}

    @FunctionalInterface
    private interface Work<R> {
        R run(Connection conn) throws SQLException;
    }

    private final DataSource dataSource;
    private final SqlSchema schema;

    FeedLogStore(DataSource dataSource, SqlSchema schema) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = Objects.requireNonNull(schema, "schema");
    }

    void ensureLogs(Collection<String> logs, Instant now) {
        if (logs.isEmpty()) {
            return;
        }
        inTransaction("register published feeds " + logs, conn -> {
            try (PreparedStatement ps = conn.prepareStatement("""
                INSERT INTO varde.feed_log (log_name, last_published_at, created_at)
                VALUES (?, ?, ?)
                ON CONFLICT (log_name) DO NOTHING
                """)) {
                for (String log : logs) {
                    ps.setString(1, log);
                    ps.setTimestamp(2, Timestamp.from(now));
                    ps.setTimestamp(3, Timestamp.from(now));
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            return true;
        });
    }

    /** Inserts an event on the caller's connection, which need not rewrite schema names itself. */
    void append(Connection conn, String log, UUID id, @Nullable String key, String contentType, byte[] payload, Instant now)
        throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(schema.render("""
            INSERT INTO varde.feed_log_event (log_name, event_id, event_key, content_type, payload, appended_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """))) {
            ps.setString(1, log);
            ps.setObject(2, id);
            ps.setString(3, key);
            ps.setString(4, contentType);
            ps.setBytes(5, payload);
            ps.setTimestamp(6, Timestamp.from(now));
            ps.executeUpdate();
        }
    }

    void append(String log, UUID id, @Nullable String key, String contentType, byte[] payload, Instant now) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(true);
            try {
                append(conn, log, id, key, contentType, payload, now);
            } finally {
                FeedStore.restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to append to published feed " + log, e);
        }
    }

    /**
     * Gives committed events without a position the next ones, oldest first. At least {@code wanted}
     * are numbered if there are that many.
     */
    void number(String log, int wanted, Instant now) {
        if (!hasUnnumbered(log)) {
            return;
        }
        inTransaction("number events of published feed " + log, conn -> {
            long last;
            Instant lastPublished;
            // NO KEY UPDATE is enough: it keeps out other numbering and deleting. The events must be
            // looked up by a later statement, whose snapshot has what the previous holder numbered.
            try (PreparedStatement ps = conn.prepareStatement("""
                SELECT last_position, last_published_at FROM varde.feed_log WHERE log_name = ? FOR NO KEY UPDATE
                """)) {
                ps.setString(1, log);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        throw new VardeException("Published feed " + log + " has no row in feed_log");
                    }
                    last = rs.getLong(1);
                    lastPublished = rs.getTimestamp(2).toInstant();
                }
            }
            // Every event gets its own published_at, a microsecond after the one before at least, so
            // readers that go by time (Atom and JSON Feed) see the same order as those that go by position.
            Timestamp base = Timestamp.from(now.isAfter(lastPublished) ? now : lastPublished);
            int numbered;
            try (PreparedStatement ps = conn.prepareStatement("""
                WITH next AS (
                    SELECT seq, row_number() OVER (ORDER BY seq) AS n
                    FROM (SELECT seq FROM varde.feed_log_event
                          WHERE log_name = ? AND log_position IS NULL
                          ORDER BY seq LIMIT ?) unnumbered
                )
                UPDATE varde.feed_log_event e
                SET log_position = ? + next.n,
                    published_at = ?::timestamptz + next.n * interval '1 microsecond'
                FROM next
                WHERE e.seq = next.seq
                """)) {
                ps.setString(1, log);
                ps.setInt(2, Math.max(MIN_NUMBER_BATCH, wanted));
                ps.setLong(3, last);
                ps.setTimestamp(4, base);
                numbered = ps.executeUpdate();
            }
            if (numbered > 0) {
                try (PreparedStatement ps = conn.prepareStatement("""
                    UPDATE varde.feed_log
                    SET last_position = last_position + ?,
                        last_published_at = ?::timestamptz + ? * interval '1 microsecond'
                    WHERE log_name = ?
                    """)) {
                    ps.setInt(1, numbered);
                    ps.setTimestamp(2, base);
                    ps.setInt(3, numbered);
                    ps.setString(4, log);
                    ps.executeUpdate();
                }
            }
            return true;
        });
    }

    private boolean hasUnnumbered(String log) {
        return query("look for new events of published feed " + log, """
            SELECT EXISTS (SELECT 1 FROM varde.feed_log_event WHERE log_name = ? AND log_position IS NULL)
            """, ps -> ps.setString(1, log), rs -> rs.next() && rs.getBoolean(1));
    }

    /** Up to {@code limit} events after {@code position}, oldest first. */
    Window after(String log, long position, int limit) {
        return window(log, position, limit, ">", "ASC");
    }

    /** Up to {@code limit} events before {@code position}, newest first. */
    Window before(String log, long position, int limit) {
        return window(log, position, limit, "<", "DESC");
    }

    /** Up to {@code limit} events at or before {@code position}, newest first. */
    Window beforeOrEqual(String log, long position, int limit) {
        return window(log, position, limit, "<=", "DESC");
    }

    /** Up to {@code limit} events in {@code (afterExclusive, atOrBeforeInclusive]}, newest first. */
    Window beforeOrEqualAfter(String log, long atOrBeforeInclusive, long afterExclusive, int limit) {
        String sql = "SELECT l.trimmed_position, l.last_position, l.created_at, e.* FROM varde.feed_log l LEFT JOIN LATERAL ("
            + "SELECT " + EVENT_COLUMNS + " FROM varde.feed_log_event WHERE log_name = l.log_name"
            + " AND log_position <= ? AND log_position > ? ORDER BY log_position DESC LIMIT ?) e ON true WHERE l.log_name = ?"
            + " ORDER BY e.log_position DESC";
        return query("read published feed " + log, sql, ps -> {
            ps.setLong(1, atOrBeforeInclusive);
            ps.setLong(2, afterExclusive);
            ps.setInt(3, limit);
            ps.setString(4, log);
        }, rs -> readWindow(log, rs));
    }

    private Window window(String log, long position, int limit, String comparison, String order) {
        // One statement, so a concurrent delete can't fall between reading the events and the log.
        String sql = "SELECT l.trimmed_position, l.last_position, l.created_at, e.* FROM varde.feed_log l LEFT JOIN LATERAL ("
            + "SELECT " + EVENT_COLUMNS + " FROM varde.feed_log_event WHERE log_name = l.log_name AND log_position "
            + comparison + " ? ORDER BY log_position " + order + " LIMIT ?) e ON true WHERE l.log_name = ?"
            + " ORDER BY e.log_position " + order;
        return query("read published feed " + log, sql, ps -> {
            ps.setLong(1, position);
            ps.setInt(2, limit);
            ps.setString(3, log);
        }, rs -> readWindow(log, rs));
    }

    private static Window readWindow(String log, ResultSet rs) throws SQLException {
        long trimmed = 0;
        long last = 0;
        @Nullable Instant created = null;
        List<Row> rows = new ArrayList<>();
        while (rs.next()) {
            trimmed = rs.getLong("trimmed_position");
            last = rs.getLong("last_position");
            created = rs.getTimestamp("created_at").toInstant();
            long at = rs.getLong("log_position");
            if (!rs.wasNull()) {
                rows.add(new Row(at, rs.getObject("event_id", UUID.class), rs.getString("event_key"),
                    rs.getString("content_type"), rs.getBytes("payload"),
                    rs.getTimestamp("appended_at").toInstant(), rs.getTimestamp("published_at").toInstant()));
            }
        }
        if (created == null) {
            throw new VardeException("Published feed " + log + " has no row in feed_log");
        }
        return new Window(trimmed, last, created, rows);
    }

    Bounds bounds(String log) {
        return query("read the bounds of published feed " + log, """
            SELECT trimmed_position, last_position FROM varde.feed_log WHERE log_name = ?
            """, ps -> ps.setString(1, log), rs -> {
                if (!rs.next()) {
                    throw new VardeException("Published feed " + log + " has no row in feed_log");
                }
                return new Bounds(rs.getLong(1), rs.getLong(2));
            });
    }

    /** The position before the first event published at or after {@code time}, or the last position. */
    long positionAt(String log, Instant time) {
        return query("find a time in published feed " + log, """
            SELECT COALESCE(
                (SELECT log_position - 1 FROM varde.feed_log_event
                 WHERE log_name = l.log_name AND log_position IS NOT NULL AND published_at >= ?
                 ORDER BY published_at LIMIT 1),
                l.last_position)
            FROM varde.feed_log l WHERE l.log_name = ?
            """, ps -> {
                ps.setTimestamp(1, Timestamp.from(time));
                ps.setString(2, log);
            }, rs -> {
                if (!rs.next()) {
                    throw new VardeException("Published feed " + log + " has no row in feed_log");
                }
                return rs.getLong(1);
            });
    }

    /** Events after {@code position}, with those that have no position yet. */
    long countAfter(String log, long position) {
        return query("count unread events of published feed " + log, """
            SELECT GREATEST(l.last_position - ?, 0)
                 + (SELECT count(*) FROM varde.feed_log_event WHERE log_name = l.log_name AND log_position IS NULL)
            FROM varde.feed_log l WHERE l.log_name = ?
            """, ps -> {
                ps.setLong(1, position);
                ps.setString(2, log);
            }, rs -> rs.next() ? rs.getLong(1) : 0L);
    }

    /**
     * Deletes up to {@value #DELETE_BATCH} of the oldest events published before {@code cutoff}, unless
     * another node is at it.
     *
     * @return how many were deleted
     */
    int deleteBefore(String log, Instant cutoff) {
        return inTransaction("delete old events of published feed " + log, conn -> {
            long trimmed;
            try (PreparedStatement ps = conn.prepareStatement("""
                SELECT trimmed_position FROM varde.feed_log WHERE log_name = ? FOR NO KEY UPDATE SKIP LOCKED
                """)) {
                ps.setString(1, log);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return 0;
                    }
                    trimmed = rs.getLong(1);
                }
            }
            // published_at grows with the position, so what is too old is a prefix of the log
            long upTo;
            try (PreparedStatement ps = conn.prepareStatement("""
                SELECT COALESCE(max(log_position), 0)
                FROM (SELECT log_position, published_at FROM varde.feed_log_event
                      WHERE log_name = ? AND log_position > ?
                      ORDER BY log_position LIMIT ?) oldest
                WHERE published_at < ?
                """)) {
                ps.setString(1, log);
                ps.setLong(2, trimmed);
                ps.setInt(3, DELETE_BATCH);
                ps.setTimestamp(4, Timestamp.from(cutoff));
                try (ResultSet rs = ps.executeQuery()) {
                    upTo = rs.next() ? rs.getLong(1) : 0;
                }
            }
            if (upTo <= trimmed) {
                return 0;
            }
            int deleted;
            try (PreparedStatement ps = conn.prepareStatement(
                "DELETE FROM varde.feed_log_event WHERE log_name = ? AND log_position <= ?")) {
                ps.setString(1, log);
                ps.setLong(2, upTo);
                deleted = ps.executeUpdate();
            }
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.feed_log SET trimmed_position = ? WHERE log_name = ?")) {
                ps.setLong(1, upTo);
                ps.setString(2, log);
                ps.executeUpdate();
            }
            return deleted;
        });
    }

    @FunctionalInterface
    private interface Parameters {
        void set(PreparedStatement ps) throws SQLException;
    }

    @FunctionalInterface
    private interface Reader<R> {
        R read(ResultSet rs) throws SQLException;
    }

    private <R> R query(String what, String sql, Parameters parameters, Reader<R> reader) {
        try (Connection conn = dataSource.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            parameters.set(ps);
            try (ResultSet rs = ps.executeQuery()) {
                return reader.read(rs);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to " + what, e);
        }
    }

    /** Test support: deletes every published feed's events and position, so {@link #ensureLogs} starts them anew. */
    void deleteAllForTests() {
        inTransaction("reset published feeds", conn -> {
            try (Statement st = conn.createStatement()) {
                st.execute("DELETE FROM varde.feed_log_event");
                st.execute("DELETE FROM varde.feed_log");
            }
            return true;
        });
    }

    private <R> R inTransaction(String what, Work<R> work) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                R result = work.run(conn);
                conn.commit();
                return result;
            } catch (Throwable t) {
                FeedStore.rollbackQuietly(conn, t);
                throw FeedStore.wrap(t, "Failed to " + what);
            } finally {
                FeedStore.restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to " + what, e);
        }
    }
}
