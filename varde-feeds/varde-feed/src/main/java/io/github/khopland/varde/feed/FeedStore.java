package io.github.khopland.varde.feed;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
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
import java.util.Optional;
import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.SqlSchema;

import org.jspecify.annotations.Nullable;

/**
 * Plain-SQL Postgres persistence for {@code varde.feed}, {@code varde.feed_partition},
 * {@code varde.feed_replay}, and {@code varde.feed_history}.
 */
final class FeedStore {

    private static final String SCHEMA_RESOURCE = "/io/github/khopland/varde/feed/db/V001__varde_feed.sql";

    private final DataSource dataSource;
    private final SqlSchema schema;

    FeedStore(DataSource dataSource, SqlSchema schema) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = Objects.requireNonNull(schema, "schema");
    }

    static void migrate(DataSource dataSource) {
        String sql = loadResource();
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.execute("SELECT pg_advisory_xact_lock(1003, 20)");
                st.execute(sql);
                conn.commit();
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    t.addSuppressed(suppressed);
                }
                if (t instanceof RuntimeException re) {
                    throw re;
                }
                if (t instanceof Error err) {
                    throw err;
                }
                throw new VardeException("Failed to migrate varde feed tables", t);
            } finally {
                if (!conn.isClosed()) {
                    conn.setAutoCommit(prevAuto);
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to migrate varde feed tables", e);
        }
    }

    /** Creates the {@code varde.feed} row of each configured feed that has none yet. */
    void ensureFeeds(Collection<String> feeds, Instant now) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 INSERT INTO varde.feed (feed_name, created_at, updated_at)
                 VALUES (?, ?, ?)
                 ON CONFLICT (feed_name) DO NOTHING
                 """)) {
            Timestamp ts = Timestamp.from(now);
            for (String feed : feeds) {
                ps.setString(1, feed);
                ps.setTimestamp(2, ts);
                ps.setTimestamp(3, ts);
                ps.addBatch();
            }
            ps.executeBatch();
        } catch (SQLException e) {
            throw new VardeException("Failed to register feeds " + feeds, e);
        }
    }

    PartitionRow ensurePartition(String feed, String partition, @Nullable String initialCursor, Instant now) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                try (PreparedStatement ins = conn.prepareStatement("""
                    INSERT INTO varde.feed_partition (feed_name, partition_name, cursor_value, version, paused, updated_at)
                    VALUES (?, ?, ?, 0, false, ?)
                    ON CONFLICT (feed_name, partition_name) DO NOTHING
                    """)) {
                    ins.setString(1, feed);
                    ins.setString(2, partition);
                    ins.setString(3, initialCursor);
                    ins.setTimestamp(4, Timestamp.from(now));
                    ins.executeUpdate();
                }
                PartitionRow row = readPartition(conn, feed, partition)
                    .orElseThrow(() -> new VardeException("Partition row disappeared: " + feed + "/" + partition));
                conn.commit();
                return row;
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw wrap(t, "Failed to ensure partition " + feed + "/" + partition);
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to ensure partition " + feed + "/" + partition, e);
        }
    }

    Optional<PartitionRow> findPartition(String feed, String partition) {
        try (Connection conn = dataSource.getConnection()) {
            return readPartition(conn, feed, partition);
        } catch (SQLException e) {
            throw new VardeException("Failed to read partition " + feed + "/" + partition, e);
        }
    }

    List<PartitionRow> listPartitions(String feed) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT p.feed_name, p.partition_name, p.cursor_value, p.version, p.paused,
                        COALESCE(f.paused, false) AS feed_paused,
                        p.items_ingested, p.items_rejected, p.failures, p.failing_since, p.last_error,
                        p.last_polled_at, p.last_moved_at
                 FROM varde.feed_partition p
                 LEFT JOIN varde.feed f ON f.feed_name = p.feed_name
                 WHERE p.feed_name = ?
                 ORDER BY p.partition_name ASC
                 """)) {
            ps.setString(1, feed);
            try (ResultSet rs = ps.executeQuery()) {
                List<PartitionRow> out = new ArrayList<>();
                while (rs.next()) {
                    out.add(mapPartition(rs));
                }
                return out;
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to list partitions for feed " + feed, e);
        }
    }

    /**
     * Atomically advances a cursor inside {@code task.onCommit(conn -> ...)}, fenced by the
     * partition's version and the unpaused state of both the partition and its feed (so pausing
     * the feed fences in-flight polls without touching partition rows). With {@code healthy} it
     * also clears the failing state.
     */
    boolean advancePartition(
        Connection conn,
        String feed,
        String partition,
        long expectedVersion,
        @Nullable String nextCursor,
        int itemsAdded,
        int itemsRejected,
        boolean healthy,
        Instant now
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(schema.render("""
            UPDATE varde.feed_partition
            SET cursor_value = ?,
                version = version + 1,
                items_ingested = items_ingested + ?,
                items_rejected = items_rejected + ?,
                failures = CASE WHEN ? THEN 0 ELSE failures END,
                failing_since = CASE WHEN ? THEN NULL ELSE failing_since END,
                last_error = CASE WHEN ? THEN NULL ELSE last_error END,
                last_polled_at = ?,
                last_moved_at = CASE WHEN ? > 0 THEN ? ELSE last_moved_at END,
                updated_at = ?
            WHERE feed_name = ? AND partition_name = ? AND version = ? AND NOT paused
              AND NOT EXISTS (SELECT 1 FROM varde.feed f WHERE f.feed_name = ? AND f.paused)
            """))) {
            ps.setString(1, nextCursor);
            ps.setInt(2, itemsAdded);
            ps.setInt(3, itemsRejected);
            ps.setBoolean(4, healthy);
            ps.setBoolean(5, healthy);
            ps.setBoolean(6, healthy);
            Timestamp ts = Timestamp.from(now);
            ps.setTimestamp(7, ts);
            ps.setInt(8, itemsAdded);
            ps.setTimestamp(9, ts);
            ps.setTimestamp(10, ts);
            ps.setString(11, feed);
            ps.setString(12, partition);
            ps.setLong(13, expectedVersion);
            ps.setString(14, feed);
            return ps.executeUpdate() == 1;
        }
    }

    /**
     * Marks the partition failing: counts the failure, keeps when the run of failures began, and
     * keeps the latest error. Doesn't bump the version, so it never fences a concurrent poll.
     */
    void recordFailure(String feed, String partition, String error, Instant now) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 UPDATE varde.feed_partition
                 SET failures = failures + 1,
                     failing_since = COALESCE(failing_since, ?),
                     last_error = ?,
                     last_polled_at = ?,
                     updated_at = ?
                 WHERE feed_name = ? AND partition_name = ?
                 """)) {
            Timestamp ts = Timestamp.from(now);
            ps.setTimestamp(1, ts);
            ps.setString(2, error);
            ps.setTimestamp(3, ts);
            ps.setTimestamp(4, ts);
            ps.setString(5, feed);
            ps.setString(6, partition);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new VardeException("Failed to record failure for " + feed + "/" + partition, e);
        }
    }

    /** Allows {@code count} more failing deliveries of the feed to be rejected, and records it. */
    void addSkipFailing(String feed, int count, Instant now) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                try (PreparedStatement ps = conn.prepareStatement("""
                    INSERT INTO varde.feed (feed_name, skip_failing, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT (feed_name) DO UPDATE
                    SET skip_failing = varde.feed.skip_failing + EXCLUDED.skip_failing,
                        updated_at = EXCLUDED.updated_at
                    """)) {
                    ps.setString(1, feed);
                    ps.setInt(2, count);
                    ps.setTimestamp(3, Timestamp.from(now));
                    ps.executeUpdate();
                }
                insertHistory(conn, feed, null, "SKIP_FAILING", Integer.toString(count), now);
                conn.commit();
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw wrap(t, "Failed to allow skipping failing deliveries of " + feed);
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to allow skipping failing deliveries of " + feed, e);
        }
    }

    /** Takes one allowed skip, if there is one, recording it against the partition that used it. */
    boolean takeSkipFailing(String feed, String partition, String detail, Instant now) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                int taken;
                try (PreparedStatement ps = conn.prepareStatement("""
                    UPDATE varde.feed
                    SET skip_failing = skip_failing - 1, updated_at = ?
                    WHERE feed_name = ? AND skip_failing > 0
                    """)) {
                    ps.setTimestamp(1, Timestamp.from(now));
                    ps.setString(2, feed);
                    taken = ps.executeUpdate();
                }
                if (taken == 1) {
                    insertHistory(conn, feed, partition, "SKIPPED_FAILING", detail, now);
                }
                conn.commit();
                return taken == 1;
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw wrap(t, "Failed to take a skip for " + feed);
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to take a skip for " + feed, e);
        }
    }

    void recordEmptyPoll(String feed, String partition, long expectedVersion, Instant now) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 UPDATE varde.feed_partition
                 SET last_polled_at = ?, updated_at = ?,
                     failures = 0, failing_since = NULL, last_error = NULL
                 WHERE feed_name = ? AND partition_name = ? AND version = ? AND NOT paused
                 """)) {
            Timestamp ts = Timestamp.from(now);
            ps.setTimestamp(1, ts);
            ps.setTimestamp(2, ts);
            ps.setString(3, feed);
            ps.setString(4, partition);
            ps.setLong(5, expectedVersion);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new VardeException("Failed to record empty poll for " + feed + "/" + partition, e);
        }
    }

    void setPaused(String feed, @Nullable String partition, boolean paused, Instant now) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                if (partition == null) {
                    // Only the feed's own flag: partitions paused on their own stay paused on resume.
                    try (PreparedStatement ps = conn.prepareStatement("""
                        INSERT INTO varde.feed (feed_name, paused, updated_at)
                        VALUES (?, ?, ?)
                        ON CONFLICT (feed_name) DO UPDATE
                        SET paused = EXCLUDED.paused, updated_at = EXCLUDED.updated_at
                        """)) {
                        ps.setString(1, feed);
                        ps.setBoolean(2, paused);
                        ps.setTimestamp(3, Timestamp.from(now));
                        ps.executeUpdate();
                    }
                } else {
                    try (PreparedStatement ps = conn.prepareStatement("""
                        INSERT INTO varde.feed_partition (feed_name, partition_name, paused, version, updated_at)
                        VALUES (?, ?, ?, 1, ?)
                        ON CONFLICT (feed_name, partition_name) DO UPDATE
                        SET paused = EXCLUDED.paused,
                            version = varde.feed_partition.version + 1,
                            updated_at = EXCLUDED.updated_at
                        """)) {
                        ps.setString(1, feed);
                        ps.setString(2, partition);
                        ps.setBoolean(3, paused);
                        ps.setTimestamp(4, Timestamp.from(now));
                        ps.executeUpdate();
                    }
                }
                insertHistory(conn, feed, partition, paused ? "PAUSE" : "RESUME", null, now);
                conn.commit();
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw wrap(t, "Failed to set paused=" + paused + " on " + feed);
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to set paused on " + feed, e);
        }
    }

    void seekPartition(String feed, String partition, String cursor, String action, Instant now) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                upsertSeek(conn, feed, partition, cursor, now);
                insertHistory(conn, feed, partition, action, cursor, now);
                conn.commit();
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw wrap(t, "Failed to seek " + feed + "/" + partition);
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to seek " + feed + "/" + partition, e);
        }
    }

    void seekAllPartitions(String feed, List<PartitionSeek> seeks, String action, String detail, Instant now) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                for (PartitionSeek s : seeks) {
                    upsertSeek(conn, feed, s.partition(), s.cursor(), now);
                }
                insertHistory(conn, feed, null, action, detail, now);
                conn.commit();
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw wrap(t, "Failed to seek all partitions of " + feed);
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to seek all partitions of " + feed, e);
        }
    }

    void createReplay(
        String id,
        String feed,
        String partition,
        String fromCursor,
        String toCursor,
        Instant now
    ) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                try (PreparedStatement ps = conn.prepareStatement("""
                    INSERT INTO varde.feed_replay
                        (id, feed_name, partition_name, from_cursor, to_cursor, current_cursor, version, status, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, 0, 0, ?)
                    """)) {
                    ps.setString(1, id);
                    ps.setString(2, feed);
                    ps.setString(3, partition);
                    ps.setString(4, fromCursor);
                    ps.setString(5, toCursor);
                    ps.setString(6, fromCursor);
                    ps.setTimestamp(7, Timestamp.from(now));
                    ps.executeUpdate();
                }
                insertHistory(conn, feed, partition, "REPLAY_START", id + " [" + fromCursor + " .. " + toCursor + "]", now);
                conn.commit();
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw wrap(t, "Failed to create replay " + id);
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to create replay " + id, e);
        }
    }

    Optional<ReplayRow> findReplay(String id) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT id, feed_name, partition_name, from_cursor, to_cursor, current_cursor,
                        version, status, items_replayed, created_at, finished_at
                 FROM varde.feed_replay
                 WHERE id = ?
                 """)) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapReplay(rs)) : Optional.empty();
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to find replay " + id, e);
        }
    }

    List<ReplayStatus> listReplays(String feed, boolean includeFinished) {
        String sql = includeFinished
            ? """
                SELECT id, feed_name, partition_name, from_cursor, to_cursor, current_cursor,
                       version, status, items_replayed, created_at, finished_at
                FROM varde.feed_replay
                WHERE feed_name = ?
                ORDER BY created_at DESC
                """
            : """
                SELECT id, feed_name, partition_name, from_cursor, to_cursor, current_cursor,
                       version, status, items_replayed, created_at, finished_at
                FROM varde.feed_replay
                WHERE feed_name = ? AND status = 0
                ORDER BY created_at DESC
                """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, feed);
            try (ResultSet rs = ps.executeQuery()) {
                List<ReplayStatus> out = new ArrayList<>();
                while (rs.next()) {
                    out.add(mapReplay(rs).toStatus());
                }
                return out;
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to list replays for " + feed, e);
        }
    }

    boolean advanceReplay(
        Connection conn,
        String id,
        long expectedVersion,
        String nextCursor,
        int itemsAdded,
        boolean finished,
        Instant now
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(schema.render("""
            UPDATE varde.feed_replay
            SET current_cursor = ?,
                version = version + 1,
                items_replayed = items_replayed + ?,
                status = CASE WHEN ? THEN 1 ELSE 0 END,
                finished_at = CASE WHEN ? THEN ? ELSE finished_at END
            WHERE id = ? AND version = ? AND status = 0
            """))) {
            ps.setString(1, nextCursor);
            ps.setInt(2, itemsAdded);
            ps.setBoolean(3, finished);
            ps.setBoolean(4, finished);
            ps.setTimestamp(5, Timestamp.from(now));
            ps.setString(6, id);
            ps.setLong(7, expectedVersion);
            return ps.executeUpdate() == 1;
        }
    }

    boolean cancelReplay(String feed, String id, Instant now) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                int updated;
                try (PreparedStatement ps = conn.prepareStatement("""
                    UPDATE varde.feed_replay
                    SET status = 2, version = version + 1, finished_at = ?
                    WHERE id = ? AND feed_name = ? AND status = 0
                    """)) {
                    ps.setTimestamp(1, Timestamp.from(now));
                    ps.setString(2, id);
                    ps.setString(3, feed);
                    updated = ps.executeUpdate();
                }
                if (updated == 1) {
                    insertHistory(conn, feed, null, "REPLAY_CANCEL", id, now);
                }
                conn.commit();
                return updated == 1;
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw wrap(t, "Failed to cancel replay " + id);
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to cancel replay " + id, e);
        }
    }

    List<FeedHistoryEntry> history(String feed, int limit) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT id, feed_name, partition_name, action, detail, occurred_at
                 FROM varde.feed_history
                 WHERE feed_name = ?
                 ORDER BY occurred_at DESC, id DESC
                 LIMIT ?
                 """)) {
            ps.setString(1, feed);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                List<FeedHistoryEntry> out = new ArrayList<>();
                while (rs.next()) {
                    out.add(new FeedHistoryEntry(
                        rs.getLong("id"),
                        rs.getString("feed_name"),
                        rs.getString("partition_name"),
                        rs.getString("action"),
                        rs.getString("detail"),
                        rs.getTimestamp("occurred_at").toInstant()
                    ));
                }
                return out;
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to read history for " + feed, e);
        }
    }

    private void upsertSeek(Connection conn, String feed, String partition, String cursor, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
            INSERT INTO varde.feed_partition (feed_name, partition_name, cursor_value, version, paused, updated_at)
            VALUES (?, ?, ?, 1, false, ?)
            ON CONFLICT (feed_name, partition_name) DO UPDATE
            SET cursor_value = EXCLUDED.cursor_value,
                version = varde.feed_partition.version + 1,
                updated_at = EXCLUDED.updated_at
            """)) {
            ps.setString(1, feed);
            ps.setString(2, partition);
            ps.setString(3, cursor);
            ps.setTimestamp(4, Timestamp.from(now));
            ps.executeUpdate();
        }
    }

    private void insertHistory(
        Connection conn,
        String feed,
        @Nullable String partition,
        String action,
        @Nullable String detail,
        Instant now
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
            INSERT INTO varde.feed_history (feed_name, partition_name, action, detail, occurred_at)
            VALUES (?, ?, ?, ?, ?)
            """)) {
            ps.setString(1, feed);
            ps.setString(2, partition);
            ps.setString(3, action);
            ps.setString(4, detail);
            ps.setTimestamp(5, Timestamp.from(now));
            ps.executeUpdate();
        }
    }

    private Optional<PartitionRow> readPartition(Connection conn, String feed, String partition) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
            SELECT p.feed_name, p.partition_name, p.cursor_value, p.version, p.paused,
                   COALESCE(f.paused, false) AS feed_paused,
                   p.items_ingested, p.items_rejected, p.failures, p.failing_since, p.last_error,
                   p.last_polled_at, p.last_moved_at
            FROM varde.feed_partition p
            LEFT JOIN varde.feed f ON f.feed_name = p.feed_name
            WHERE p.feed_name = ? AND p.partition_name = ?
            """)) {
            ps.setString(1, feed);
            ps.setString(2, partition);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapPartition(rs)) : Optional.empty();
            }
        }
    }

    private static PartitionRow mapPartition(ResultSet rs) throws SQLException {
        Timestamp polled = rs.getTimestamp("last_polled_at");
        Timestamp moved = rs.getTimestamp("last_moved_at");
        Timestamp failingSince = rs.getTimestamp("failing_since");
        return new PartitionRow(
            rs.getString("feed_name"),
            rs.getString("partition_name"),
            rs.getString("cursor_value"),
            rs.getLong("version"),
            rs.getBoolean("paused"),
            rs.getBoolean("feed_paused"),
            rs.getLong("items_ingested"),
            rs.getLong("items_rejected"),
            polled != null ? polled.toInstant() : null,
            moved != null ? moved.toInstant() : null,
            rs.getInt("failures"),
            failingSince != null ? failingSince.toInstant() : null,
            rs.getString("last_error")
        );
    }

    private static ReplayRow mapReplay(ResultSet rs) throws SQLException {
        Timestamp finished = rs.getTimestamp("finished_at");
        return new ReplayRow(
            rs.getString("id"),
            rs.getString("feed_name"),
            rs.getString("partition_name"),
            rs.getString("from_cursor"),
            rs.getString("to_cursor"),
            rs.getString("current_cursor"),
            rs.getLong("version"),
            ReplayStatus.State.fromCode(rs.getShort("status")),
            rs.getLong("items_replayed"),
            rs.getTimestamp("created_at").toInstant(),
            finished != null ? finished.toInstant() : null
        );
    }

    private static String loadResource() {
        try (InputStream in = FeedStore.class.getResourceAsStream(SCHEMA_RESOURCE)) {
            if (in == null) {
                throw new VardeException("Missing feed schema resource: " + SCHEMA_RESOURCE);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new VardeException("Failed to read feed schema resource: " + SCHEMA_RESOURCE, e);
        }
    }

    private static void rollbackQuietly(Connection conn, Throwable primary) {
        try {
            conn.rollback();
        } catch (SQLException suppressed) {
            primary.addSuppressed(suppressed);
        }
    }

    private static void restoreAutoCommit(Connection conn, boolean prevAuto) throws SQLException {
        if (!conn.isClosed()) {
            conn.setAutoCommit(prevAuto);
        }
    }

    private static RuntimeException wrap(Throwable t, String message) {
        if (t instanceof RuntimeException re) {
            return re;
        }
        if (t instanceof Error err) {
            throw err;
        }
        return new VardeException(message, t);
    }

    record PartitionSeek(String partition, String cursor) {}

    record PartitionRow(
        String feed,
        String partition,
        @Nullable String cursor,
        long version,
        boolean partitionPaused,
        boolean feedPaused,
        long itemsIngested,
        long itemsRejected,
        @Nullable Instant lastPolledAt,
        @Nullable Instant lastMovedAt,
        int failures,
        @Nullable Instant failingSince,
        @Nullable String lastError
    ) {
        /** Paused by its own flag or its feed's: not polled. */
        boolean paused() {
            return partitionPaused || feedPaused;
        }
    }

    record ReplayRow(
        String id,
        String feed,
        String partition,
        String fromCursor,
        String toCursor,
        String currentCursor,
        long version,
        ReplayStatus.State state,
        long itemsReplayed,
        Instant createdAt,
        @Nullable Instant finishedAt
    ) {
        ReplayStatus toStatus() {
            return new ReplayStatus(
                id, feed, partition, fromCursor, toCursor, currentCursor, state, itemsReplayed, createdAt, finishedAt
            );
        }
    }
}
