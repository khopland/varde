package io.github.khopland.varde.feed;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.SqlSchema;

import org.jspecify.annotations.Nullable;

/**
 * Plain-SQL Postgres persistence for {@code varde.feed}, {@code varde.feed_partition},
 * {@code varde.feed_seen_key}, {@code varde.feed_replay}, and {@code varde.feed_history}.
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
        String sql = loadResource(SCHEMA_RESOURCE);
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
    void ensureFeeds(Map<String, Boolean> feedStartPaused, Instant now) {
        if (feedStartPaused.isEmpty()) {
            return;
        }
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 INSERT INTO varde.feed (feed_name, paused, paused_at, paused_reason, created_at, updated_at)
                 VALUES (?, ?, ?, ?, ?, ?)
                 ON CONFLICT (feed_name) DO NOTHING
                 """)) {
            Timestamp ts = Timestamp.from(now);
            for (Map.Entry<String, Boolean> entry : feedStartPaused.entrySet()) {
                boolean paused = Boolean.TRUE.equals(entry.getValue());
                ps.setString(1, entry.getKey());
                ps.setBoolean(2, paused);
                ps.setTimestamp(3, paused ? ts : null);
                ps.setString(4, paused ? "Started paused" : null);
                ps.setTimestamp(5, ts);
                ps.setTimestamp(6, ts);
                ps.addBatch();
            }
            ps.executeBatch();
        } catch (SQLException e) {
            throw new VardeException("Failed to register feeds " + feedStartPaused.keySet(), e);
        }
    }

    /**
     * Test support: deletes every feed's state, history and deduplication keys. The feeds' rows go too, so
     * {@link #ensureFeeds} registers them again as on a first start.
     */
    void deleteAllForTests() {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.execute("DELETE FROM varde.feed_history");
                // Cascades to feed_partition, feed_seen_key and feed_replay
                st.execute("DELETE FROM varde.feed");
                conn.commit();
            } catch (SQLException | RuntimeException e) {
                rollbackQuietly(conn, e);
                throw e;
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to reset feed state", e);
        }
    }

    Optional<FeedRow> findFeed(String feed) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT feed_name, paused, paused_at, paused_reason, paused_by
                 FROM varde.feed
                 WHERE feed_name = ?
                 """)) {
            ps.setString(1, feed);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                Timestamp pausedAt = rs.getTimestamp("paused_at");
                return Optional.of(new FeedRow(
                    rs.getString("feed_name"),
                    rs.getBoolean("paused"),
                    pausedAt != null ? pausedAt.toInstant() : null,
                    rs.getString("paused_reason"),
                    rs.getString("paused_by")
                ));
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to read feed " + feed, e);
        }
    }

    PartitionRow ensurePartition(String feed, String partition, @Nullable String initialCursor, Instant now) {
        return ensurePartition(feed, partition, initialCursor, null, null, null, now);
    }

    PartitionRow ensurePartition(
        String feed,
        String partition,
        @Nullable String initialCursor,
        @Nullable String forwardCursor,
        @Nullable String lowerCursor,
        @Nullable String upperCursor,
        Instant now
    ) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                try (PreparedStatement ins = conn.prepareStatement("""
                    INSERT INTO varde.feed_partition
                        (feed_name, partition_name, cursor_value, forward_cursor_value,
                         lower_cursor_value, upper_cursor_value, version, paused, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, 0, false, ?)
                    ON CONFLICT (feed_name, partition_name) DO NOTHING
                    """)) {
                    ins.setString(1, feed);
                    ins.setString(2, partition);
                    ins.setString(3, initialCursor);
                    ins.setString(4, forwardCursor);
                    ins.setString(5, lowerCursor);
                    ins.setString(6, upperCursor);
                    ins.setTimestamp(7, Timestamp.from(now));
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
                        COALESCE(f.skip_failing, 0) AS skip_failing,
                        p.items_ingested, p.items_rejected, p.failures, p.failing_since, p.last_error,
                        p.last_polled_at, p.last_moved_at,
                        p.paused_at, p.paused_reason, p.paused_by,
                        p.completed, p.completed_at, p.initial_scan_done, p.forward_cursor_value,
                        p.lower_cursor_value, p.upper_cursor_value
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
     * Atomically advances a cursor inside the poll transaction, fenced by the partition's version
     * and the unpaused, non-completed state of both the partition and its feed.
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
        return advancePartition(conn, feed, partition, expectedVersion, nextCursor,
            null, null, itemsAdded, itemsRejected, healthy, false, false, now);
    }

    boolean advancePartition(
        Connection conn,
        String feed,
        String partition,
        long expectedVersion,
        @Nullable String nextCursor,
        @Nullable String lowerCursor,
        @Nullable String upperCursor,
        int itemsAdded,
        int itemsRejected,
        boolean healthy,
        boolean markCompleted,
        boolean markInitialScanDone,
        Instant now
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(schema.render("""
            UPDATE varde.feed_partition
            SET cursor_value = ?,
                lower_cursor_value = ?,
                upper_cursor_value = ?,
                version = version + 1,
                items_ingested = items_ingested + ?,
                items_rejected = items_rejected + ?,
                failures = CASE WHEN ? THEN 0 ELSE failures END,
                failing_since = CASE WHEN ? THEN NULL ELSE failing_since END,
                last_error = CASE WHEN ? THEN NULL ELSE last_error END,
                completed = CASE WHEN ? THEN true ELSE completed END,
                completed_at = CASE WHEN ? THEN ? ELSE completed_at END,
                initial_scan_done = CASE WHEN ? THEN true ELSE initial_scan_done END,
                last_polled_at = ?,
                last_moved_at = CASE WHEN ? > 0 THEN ? ELSE last_moved_at END,
                updated_at = ?
            WHERE feed_name = ? AND partition_name = ? AND version = ? AND NOT paused AND NOT completed
              AND NOT EXISTS (SELECT 1 FROM varde.feed f WHERE f.feed_name = ? AND f.paused)
            """))) {
            Timestamp ts = Timestamp.from(now);
            ps.setString(1, nextCursor);
            ps.setString(2, lowerCursor);
            ps.setString(3, upperCursor);
            ps.setInt(4, itemsAdded);
            ps.setInt(5, itemsRejected);
            ps.setBoolean(6, healthy);
            ps.setBoolean(7, healthy);
            ps.setBoolean(8, healthy);
            ps.setBoolean(9, markCompleted);
            ps.setBoolean(10, markCompleted);
            ps.setTimestamp(11, ts);
            ps.setBoolean(12, markInitialScanDone);
            ps.setTimestamp(13, ts);
            ps.setInt(14, itemsAdded);
            ps.setTimestamp(15, ts);
            ps.setTimestamp(16, ts);
            ps.setString(17, feed);
            ps.setString(18, partition);
            ps.setLong(19, expectedVersion);
            ps.setString(20, feed);
            return ps.executeUpdate() == 1;
        }
    }

    /**
     * Claims unseen keys for a multi-page {@link DedupScope#RUN} pass inside {@code conn}'s open
     * transaction and returns the subset newly inserted.
     */
    Set<String> claimRunUnseenKeys(
        Connection conn,
        String feed,
        String partition,
        List<String> keys
    ) throws SQLException {
        if (keys.isEmpty()) {
            return Set.of();
        }
        Array sqlArray = conn.createArrayOf("text", keys.toArray(new String[0]));
        try (PreparedStatement ps = conn.prepareStatement(schema.render("""
            INSERT INTO varde.feed_run_seen_key (feed_name, partition_name, dedup_key)
            SELECT ?, ?, k
            FROM unnest(?::text[]) AS k
            ON CONFLICT (feed_name, partition_name, dedup_key) DO NOTHING
            RETURNING dedup_key
            """))) {
            ps.setString(1, feed);
            ps.setString(2, partition);
            ps.setArray(3, sqlArray);
            Set<String> claimed = new HashSet<>(keys.size());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    claimed.add(rs.getString(1));
                }
            }
            return claimed;
        } finally {
            sqlArray.free();
        }
    }

    /** Deletes persisted {@link DedupScope#RUN} keys for {@code feed} (or one {@code partition} if non-null). */
    int clearRunSeenKeys(String feed, @Nullable String partition) {
        try (Connection conn = dataSource.getConnection()) {
            return clearRunSeenKeys(conn, feed, partition);
        } catch (SQLException e) {
            throw new VardeException("Failed to clear run deduplication keys for " + feed, e);
        }
    }

    int clearRunSeenKeys(Connection conn, String feed, @Nullable String partition) throws SQLException {
        String sql = partition == null
            ? "DELETE FROM varde.feed_run_seen_key WHERE feed_name = ?"
            : "DELETE FROM varde.feed_run_seen_key WHERE feed_name = ? AND partition_name = ?";
        try (PreparedStatement ps = conn.prepareStatement(schema.render(sql))) {
            ps.setString(1, feed);
            if (partition != null) {
                ps.setString(2, partition);
            }
            return ps.executeUpdate();
        }
    }

    /**
     * Inserts unseen deduplication keys into {@code varde.feed_seen_key} inside {@code conn}'s open
     * transaction and returns the subset of keys newly claimed. Those seen already, but not since
     * {@code refreshBefore}, are noted as seen now, so that {@link #pruneSeenKeys} keeps the keys a
     * source goes on giving.
     */
    Set<String> claimUnseenKeys(
        Connection conn,
        String feed,
        String partition,
        List<String> keys,
        Instant refreshBefore,
        Instant now
    ) throws SQLException {
        if (keys.isEmpty()) {
            return Set.of();
        }
        Array sqlArray = conn.createArrayOf("text", keys.toArray(new String[0]));
        // xmax is 0 only for a row this statement inserted.
        try (PreparedStatement ps = conn.prepareStatement(schema.render("""
            INSERT INTO varde.feed_seen_key AS seen (feed_name, partition_name, dedup_key, seen_at)
            SELECT ?, ?, k, ?
            FROM unnest(?::text[]) AS k
            ON CONFLICT (feed_name, partition_name, dedup_key) DO UPDATE
            SET seen_at = EXCLUDED.seen_at
            WHERE seen.seen_at < ?
            RETURNING dedup_key, (xmax = 0) AS inserted
            """))) {
            ps.setString(1, feed);
            ps.setString(2, partition);
            ps.setTimestamp(3, Timestamp.from(now));
            ps.setArray(4, sqlArray);
            ps.setTimestamp(5, Timestamp.from(refreshBefore));
            Set<String> claimed = new HashSet<>(keys.size());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    if (rs.getBoolean(2)) {
                        claimed.add(rs.getString(1));
                    }
                }
            }
            return claimed;
        } finally {
            sqlArray.free();
        }
    }

    /** Deletes up to {@code limit} of the feed's deduplication keys last seen before {@code before}; returns how many. */
    int pruneSeenKeys(String feed, Instant before, int limit) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 DELETE FROM varde.feed_seen_key
                 WHERE (feed_name, partition_name, dedup_key) IN (
                     SELECT old.feed_name, old.partition_name, old.dedup_key
                     FROM varde.feed_partition p
                     CROSS JOIN LATERAL (
                         SELECT k.feed_name, k.partition_name, k.dedup_key
                         FROM varde.feed_seen_key k
                         WHERE k.feed_name = p.feed_name AND k.partition_name = p.partition_name AND k.seen_at < ?
                         ORDER BY k.seen_at
                         LIMIT ?
                         FOR UPDATE SKIP LOCKED
                     ) old
                     WHERE p.feed_name = ?
                     LIMIT ?
                 )
                 """)) {
            ps.setTimestamp(1, Timestamp.from(before));
            ps.setInt(2, limit);
            ps.setString(3, feed);
            ps.setInt(4, limit);
            return ps.executeUpdate();
        } catch (SQLException e) {
            throw new VardeException("Failed to delete old deduplication keys of " + feed, e);
        }
    }

    /** Deletes persisted deduplication keys for {@code feed} (or one {@code partition} if non-null). */
    int clearSeenKeys(String feed, @Nullable String partition) {
        try (Connection conn = dataSource.getConnection()) {
            return clearSeenKeys(conn, feed, partition);
        } catch (SQLException e) {
            throw new VardeException("Failed to clear deduplication keys for " + feed, e);
        }
    }

    int clearSeenKeys(Connection conn, String feed, @Nullable String partition) throws SQLException {
        String sql = partition == null
            ? "DELETE FROM varde.feed_seen_key WHERE feed_name = ?"
            : "DELETE FROM varde.feed_seen_key WHERE feed_name = ? AND partition_name = ?";
        try (PreparedStatement ps = conn.prepareStatement(schema.render(sql))) {
            ps.setString(1, feed);
            if (partition != null) {
                ps.setString(2, partition);
            }
            return ps.executeUpdate();
        }
    }

    /** Records injected entries without altering the partition's cursor or version. */
    void recordInjected(Connection conn, String feed, String partition, int count, Instant now) throws SQLException {
        Timestamp ts = Timestamp.from(now);
        try (PreparedStatement ps = conn.prepareStatement(schema.render("""
            INSERT INTO varde.feed_partition
                (feed_name, partition_name, version, paused, items_ingested, last_moved_at, updated_at)
            VALUES (?, ?, 0, false, ?, ?, ?)
            ON CONFLICT (feed_name, partition_name) DO UPDATE
            SET items_ingested = varde.feed_partition.items_ingested + EXCLUDED.items_ingested,
                last_moved_at = CASE WHEN EXCLUDED.items_ingested > 0 THEN EXCLUDED.last_moved_at ELSE varde.feed_partition.last_moved_at END,
                updated_at = EXCLUDED.updated_at
            """))) {
            ps.setString(1, feed);
            ps.setString(2, partition);
            ps.setInt(3, count);
            ps.setTimestamp(4, ts);
            ps.setTimestamp(5, ts);
            ps.executeUpdate();
        }
        insertHistoryRendered(conn, feed, partition, "INJECT", Integer.toString(count), now);
    }

    /** Marks one partition or all partitions of {@code feed} as completed. */
    void markCompleted(String feed, @Nullable String partition, Instant now) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                Timestamp ts = Timestamp.from(now);
                if (partition == null) {
                    try (PreparedStatement ps = conn.prepareStatement("""
                        UPDATE varde.feed_partition
                        SET completed = true, completed_at = COALESCE(completed_at, ?),
                            version = version + 1, updated_at = ?
                        WHERE feed_name = ?
                        """)) {
                        ps.setTimestamp(1, ts);
                        ps.setTimestamp(2, ts);
                        ps.setString(3, feed);
                        ps.executeUpdate();
                    }
                } else {
                    try (PreparedStatement ps = conn.prepareStatement("""
                        INSERT INTO varde.feed_partition
                            (feed_name, partition_name, version, paused, completed, completed_at, updated_at)
                        VALUES (?, ?, 1, false, true, ?, ?)
                        ON CONFLICT (feed_name, partition_name) DO UPDATE
                        SET completed = true,
                            completed_at = COALESCE(varde.feed_partition.completed_at, EXCLUDED.completed_at),
                            version = varde.feed_partition.version + 1,
                            updated_at = EXCLUDED.updated_at
                        """)) {
                        ps.setString(1, feed);
                        ps.setString(2, partition);
                        ps.setTimestamp(3, ts);
                        ps.setTimestamp(4, ts);
                        ps.executeUpdate();
                    }
                }
                insertHistory(conn, feed, partition, "COMPLETE", null, now);
                conn.commit();
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw wrap(t, "Failed to mark completed on " + feed);
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to mark completed on " + feed, e);
        }
    }

    /**
     * Marks the partition failing: counts the failure, keeps when the run of failures began, and
     * keeps the latest error. Doesn't bump the version, so it never fences a concurrent poll.
     */
    int recordFailure(String feed, String partition, String error, Instant now) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 UPDATE varde.feed_partition
                 SET failures = failures + 1,
                     failing_since = COALESCE(failing_since, ?),
                     last_error = ?,
                     last_polled_at = ?,
                     updated_at = ?
                 WHERE feed_name = ? AND partition_name = ?
                 RETURNING failures
                 """)) {
            Timestamp ts = Timestamp.from(now);
            ps.setTimestamp(1, ts);
            ps.setString(2, error);
            ps.setTimestamp(3, ts);
            ps.setTimestamp(4, ts);
            ps.setString(5, feed);
            ps.setString(6, partition);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getInt(1) : 1;
            }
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

    /**
     * Takes one allowed skip, if there is one, recording it against the partition that used it. In
     * {@code conn}'s open transaction, so the skip is only spent if what used it commits.
     */
    boolean takeSkipFailing(Connection conn, String feed, String partition, String detail, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(schema.render("""
            UPDATE varde.feed
            SET skip_failing = skip_failing - 1, updated_at = ?
            WHERE feed_name = ? AND skip_failing > 0
            """))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setString(2, feed);
            if (ps.executeUpdate() == 0) {
                return false;
            }
        }
        insertHistoryRendered(conn, feed, partition, "SKIPPED_FAILING", detail, now);
        return true;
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

    void setPaused(
        String feed,
        @Nullable String partition,
        boolean paused,
        @Nullable String reason,
        @Nullable String pausedBy,
        Instant now
    ) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                Timestamp ts = Timestamp.from(now);
                Timestamp pausedAt = paused ? ts : null;
                String storedReason = paused ? reason : null;
                String storedBy = paused ? pausedBy : null;
                if (partition == null) {
                    // Only the feed's own flag: partitions paused on their own stay paused on resume.
                    try (PreparedStatement ps = conn.prepareStatement("""
                        INSERT INTO varde.feed (feed_name, paused, paused_at, paused_reason, paused_by, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        ON CONFLICT (feed_name) DO UPDATE
                        SET paused = EXCLUDED.paused,
                            paused_at = EXCLUDED.paused_at,
                            paused_reason = EXCLUDED.paused_reason,
                            paused_by = EXCLUDED.paused_by,
                            updated_at = EXCLUDED.updated_at
                        """)) {
                        ps.setString(1, feed);
                        ps.setBoolean(2, paused);
                        ps.setTimestamp(3, pausedAt);
                        ps.setString(4, storedReason);
                        ps.setString(5, storedBy);
                        ps.setTimestamp(6, ts);
                        ps.executeUpdate();
                    }
                } else {
                    try (PreparedStatement ps = conn.prepareStatement("""
                        INSERT INTO varde.feed_partition
                            (feed_name, partition_name, paused, paused_at, paused_reason, paused_by, version, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, 1, ?)
                        ON CONFLICT (feed_name, partition_name) DO UPDATE
                        SET paused = EXCLUDED.paused,
                            paused_at = EXCLUDED.paused_at,
                            paused_reason = EXCLUDED.paused_reason,
                            paused_by = EXCLUDED.paused_by,
                            version = varde.feed_partition.version + 1,
                            updated_at = EXCLUDED.updated_at
                        """)) {
                        ps.setString(1, feed);
                        ps.setString(2, partition);
                        ps.setBoolean(3, paused);
                        ps.setTimestamp(4, pausedAt);
                        ps.setString(5, storedReason);
                        ps.setString(6, storedBy);
                        ps.setTimestamp(7, ts);
                        ps.executeUpdate();
                    }
                }
                String detail = paused ? formatPauseDetail(reason, pausedBy) : null;
                insertHistory(conn, feed, partition, paused ? "PAUSE" : "RESUME", detail, now);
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

    private static @Nullable String formatPauseDetail(@Nullable String reason, @Nullable String pausedBy) {
        if (reason != null && pausedBy != null) {
            return pausedBy + ": " + reason;
        }
        return reason != null ? reason : pausedBy;
    }

    /**
     * Moves one partition's cursor.
     *
     * @param forwardCursor   where a {@link FeedDirection#BACKWARD_THEN_FORWARD} feed goes on from once
     *                        its backward scan, started over from {@code cursor}, is done; null otherwise
     * @param initialScanDone whether such a feed reads forward from {@code cursor} instead
     */
    void seekPartition(
        String feed,
        String partition,
        String cursor,
        @Nullable String forwardCursor,
        @Nullable String lowerCursor,
        @Nullable String upperCursor,
        boolean initialScanDone,
        boolean clearDedupKeys,
        String action,
        Instant now
    ) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                upsertSeek(conn, feed, partition, cursor, forwardCursor, lowerCursor, upperCursor, initialScanDone, now);
                clearRunSeenKeys(conn, feed, partition);
                if (clearDedupKeys) {
                    clearSeenKeys(conn, feed, partition);
                }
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

    void seekAllPartitions(
        String feed,
        List<PartitionSeek> seeks,
        boolean clearDedupKeys,
        String action,
        String detail,
        Instant now
    ) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                for (PartitionSeek s : seeks) {
                    upsertSeek(conn, feed, s.partition(), s.cursor(), s.forwardCursor(),
                        s.lowerCursor(), s.upperCursor(), s.initialScanDone(), now);
                }
                clearRunSeenKeys(conn, feed, null);
                if (clearDedupKeys) {
                    clearSeenKeys(conn, feed, null);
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

    /** Records a replay in {@code conn}'s open transaction, which also pushes its first poll. */
    void createReplay(
        Connection conn,
        String id,
        String feed,
        String partition,
        String fromCursor,
        String toCursor,
        Instant now
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(schema.render("""
            INSERT INTO varde.feed_replay
                (id, feed_name, partition_name, from_cursor, to_cursor, current_cursor, version, status, created_at)
            VALUES (?, ?, ?, ?, ?, ?, 0, 0, ?)
            """))) {
            ps.setString(1, id);
            ps.setString(2, feed);
            ps.setString(3, partition);
            ps.setString(4, fromCursor);
            ps.setString(5, toCursor);
            ps.setString(6, fromCursor);
            ps.setTimestamp(7, Timestamp.from(now));
            ps.executeUpdate();
        }
        insertHistoryRendered(conn, feed, partition, "REPLAY_START", id + " [" + fromCursor + " .. " + toCursor + "]", now);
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

    /** Whether the partition or its feed is paused, also when the partition has no row. */
    boolean isPaused(String feed, String partition) {
        return findPartition(feed, partition).map(PartitionRow::paused)
            .orElseGet(() -> findFeed(feed).map(FeedRow::paused).orElse(false));
    }

    /**
     * Advances a running replay inside the poll's transaction, fenced by its version and by neither its
     * feed nor its partition being paused.
     */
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
            UPDATE varde.feed_replay r
            SET current_cursor = ?,
                version = version + 1,
                items_replayed = items_replayed + ?,
                status = CASE WHEN ? THEN 1 ELSE 0 END,
                finished_at = CASE WHEN ? THEN ? ELSE finished_at END
            WHERE id = ? AND version = ? AND status = 0
              AND NOT EXISTS (SELECT 1 FROM varde.feed f WHERE f.feed_name = r.feed_name AND f.paused)
              AND NOT EXISTS (SELECT 1 FROM varde.feed_partition p
                              WHERE p.feed_name = r.feed_name AND p.partition_name = r.partition_name AND p.paused)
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

    private void upsertSeek(
        Connection conn,
        String feed,
        String partition,
        String cursor,
        @Nullable String forwardCursor,
        @Nullable String lowerCursor,
        @Nullable String upperCursor,
        boolean initialScanDone,
        Instant now
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
            INSERT INTO varde.feed_partition
                (feed_name, partition_name, cursor_value, forward_cursor_value,
                 lower_cursor_value, upper_cursor_value,
                 completed, completed_at, initial_scan_done, version, paused, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, false, NULL, ?, 1, false, ?)
            ON CONFLICT (feed_name, partition_name) DO UPDATE
            SET cursor_value = EXCLUDED.cursor_value,
                forward_cursor_value = EXCLUDED.forward_cursor_value,
                lower_cursor_value = EXCLUDED.lower_cursor_value,
                upper_cursor_value = EXCLUDED.upper_cursor_value,
                completed = false,
                completed_at = NULL,
                initial_scan_done = EXCLUDED.initial_scan_done,
                version = varde.feed_partition.version + 1,
                updated_at = EXCLUDED.updated_at
            """)) {
            ps.setString(1, feed);
            ps.setString(2, partition);
            ps.setString(3, cursor);
            ps.setString(4, forwardCursor);
            ps.setString(5, lowerCursor);
            ps.setString(6, upperCursor);
            ps.setBoolean(7, initialScanDone);
            ps.setTimestamp(8, Timestamp.from(now));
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

    private void insertHistoryRendered(
        Connection conn,
        String feed,
        @Nullable String partition,
        String action,
        @Nullable String detail,
        Instant now
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(schema.render("""
            INSERT INTO varde.feed_history (feed_name, partition_name, action, detail, occurred_at)
            VALUES (?, ?, ?, ?, ?)
            """))) {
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
                   COALESCE(f.skip_failing, 0) AS skip_failing,
                   p.items_ingested, p.items_rejected, p.failures, p.failing_since, p.last_error,
                   p.last_polled_at, p.last_moved_at,
                   p.paused_at, p.paused_reason, p.paused_by,
                   p.completed, p.completed_at, p.initial_scan_done, p.forward_cursor_value,
                   p.lower_cursor_value, p.upper_cursor_value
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
        Timestamp pausedAt = rs.getTimestamp("paused_at");
        Timestamp completedAt = rs.getTimestamp("completed_at");
        return new PartitionRow(
            rs.getString("feed_name"),
            rs.getString("partition_name"),
            rs.getString("cursor_value"),
            rs.getLong("version"),
            rs.getBoolean("paused"),
            rs.getBoolean("feed_paused"),
            rs.getInt("skip_failing"),
            rs.getLong("items_ingested"),
            rs.getLong("items_rejected"),
            polled != null ? polled.toInstant() : null,
            moved != null ? moved.toInstant() : null,
            rs.getInt("failures"),
            failingSince != null ? failingSince.toInstant() : null,
            rs.getString("last_error"),
            pausedAt != null ? pausedAt.toInstant() : null,
            rs.getString("paused_reason"),
            rs.getString("paused_by"),
            rs.getBoolean("completed"),
            completedAt != null ? completedAt.toInstant() : null,
            rs.getBoolean("initial_scan_done"),
            rs.getString("forward_cursor_value"),
            rs.getString("lower_cursor_value"),
            rs.getString("upper_cursor_value")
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

    private static String loadResource(String resource) {
        try (InputStream in = FeedStore.class.getResourceAsStream(resource)) {
            if (in == null) {
                throw new VardeException("Missing feed schema resource: " + resource);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new VardeException("Failed to read feed schema resource: " + resource, e);
        }
    }

    static void rollbackQuietly(Connection conn, Throwable primary) {
        try {
            conn.rollback();
        } catch (SQLException suppressed) {
            primary.addSuppressed(suppressed);
        }
    }

    /** For {@code finally} blocks: a broken connection must not replace the failure that broke it. */
    static void restoreAutoCommit(Connection conn, boolean prevAuto) {
        try {
            conn.setAutoCommit(prevAuto);
        } catch (SQLException ignored) {
            // the pool discards a broken connection
        }
    }

    static RuntimeException wrap(Throwable t, String message) {
        if (t instanceof RuntimeException re) {
            return re;
        }
        if (t instanceof Error err) {
            throw err;
        }
        return new VardeException(message, t);
    }

    /** Where to move a partition's cursor, as {@link #seekPartition} has it. */
    record PartitionSeek(
        String partition,
        String cursor,
        @Nullable String forwardCursor,
        @Nullable String lowerCursor,
        @Nullable String upperCursor,
        boolean initialScanDone
    ) {}

    record FeedRow(
        String feed,
        boolean paused,
        @Nullable Instant pausedAt,
        @Nullable String pausedReason,
        @Nullable String pausedBy
    ) {}

    record PartitionRow(
        String feed,
        String partition,
        @Nullable String cursor,
        long version,
        boolean partitionPaused,
        boolean feedPaused,
        int skipFailing,
        long itemsIngested,
        long itemsRejected,
        @Nullable Instant lastPolledAt,
        @Nullable Instant lastMovedAt,
        int failures,
        @Nullable Instant failingSince,
        @Nullable String lastError,
        @Nullable Instant pausedAt,
        @Nullable String pausedReason,
        @Nullable String pausedBy,
        boolean completed,
        @Nullable Instant completedAt,
        boolean initialScanDone,
        @Nullable String forwardCursor,
        @Nullable String lowerCursor,
        @Nullable String upperCursor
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
