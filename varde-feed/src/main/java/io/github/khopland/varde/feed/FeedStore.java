package io.github.khopland.varde.feed;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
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
import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.engine.QueryTimeouts;
import io.github.khopland.varde.engine.SqlSchema;

import org.jspecify.annotations.Nullable;

/**
 * Plain-SQL Postgres persistence for {@code varde.feed}, {@code varde.feed_partition},
 * {@code varde.feed_seen_key}, {@code varde.feed_replay}, and {@code varde.feed_history}. Each statement is a file
 * in {@code sql/}.
 */
final class FeedStore {

    private static final String SCHEMA_RESOURCE = "/io/github/khopland/varde/feed/db/V001__varde_feed.sql";
    private static final String SQL_DIR = "/io/github/khopland/varde/feed/sql/";

    private static final String ENSURE_FEED = sql("ensure_feed");
    private static final String DELETE_ALL_HISTORY = sql("delete_all_history");
    /** Cascades to {@code feed_partition}, {@code feed_seen_key} and {@code feed_replay}. */
    private static final String DELETE_ALL_FEEDS = sql("delete_all_feeds");
    private static final String FIND_FEED = sql("find_feed");
    private static final String DATABASE_NOW = sql("database_now");
    private static final String ENSURE_PARTITION = sql("ensure_partition");
    private static final String FIND_PARTITION = sql("find_partition");
    private static final String LIST_PARTITIONS = sql("list_partitions");
    private static final String ADVANCE_PARTITION = sql("advance_partition");
    private static final String CLAIM_RUN_UNSEEN_KEYS = sql("claim_run_unseen_keys");
    private static final String CLEAR_RUN_SEEN_KEYS = sql("clear_run_seen_keys");
    private static final String CLEAR_PARTITION_RUN_SEEN_KEYS = sql("clear_partition_run_seen_keys");
    /** {@code xmax} is 0 only for a row the statement inserted. */
    private static final String CLAIM_UNSEEN_KEYS = sql("claim_unseen_keys");
    private static final String PRUNE_SEEN_KEYS = sql("prune_seen_keys");
    private static final String CLEAR_SEEN_KEYS = sql("clear_seen_keys");
    private static final String CLEAR_PARTITION_SEEN_KEYS = sql("clear_partition_seen_keys");
    private static final String RECORD_INJECTED = sql("record_injected");
    private static final String COMPLETE_FEED = sql("complete_feed");
    private static final String COMPLETE_PARTITION = sql("complete_partition");
    private static final String RECORD_FAILURE = sql("record_failure");
    private static final String ADD_SKIP_FAILING = sql("add_skip_failing");
    private static final String TAKE_SKIP_FAILING = sql("take_skip_failing");
    private static final String RECORD_EMPTY_POLL = sql("record_empty_poll");
    /** Only the feed's own flag: partitions paused on their own stay paused on resume. */
    private static final String SET_FEED_PAUSED = sql("set_feed_paused");
    private static final String SET_PARTITION_PAUSED = sql("set_partition_paused");
    private static final String SEEK_PARTITION = sql("seek_partition");
    private static final String CREATE_REPLAY = sql("create_replay");
    private static final String FIND_REPLAY = sql("find_replay");
    private static final String LIST_REPLAYS = sql("list_replays");
    private static final String LIST_RUNNING_REPLAYS = sql("list_running_replays");
    private static final String ADVANCE_REPLAY = sql("advance_replay");
    private static final String CANCEL_REPLAY = sql("cancel_replay");
    private static final String HISTORY = sql("history");
    private static final String INSERT_HISTORY = sql("insert_history");

    private final DataSource dataSource;
    private final SqlSchema schema;

    /**
     * @param dataSource renders each statement for {@code schema} itself; statements run on a caller's connection
     *                   are rendered here
     */
    FeedStore(DataSource dataSource, SqlSchema schema) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = Objects.requireNonNull(schema, "schema");
    }

    /** Loads {@code sql/<name>.sql}, once, when the statement constants are initialized. */
    private static String sql(String name) {
        return ExtensionJdbc.loadSqlResource(FeedStore.class, SQL_DIR + name + ".sql");
    }

    /** This store, whose statements fail once they have run for {@code timeout}, rounded up to seconds. */
    FeedStore withQueryTimeout(Duration timeout) {
        return new FeedStore(QueryTimeouts.wrap(dataSource, timeout), schema);
    }

    /** The versioned schema scripts under {@code db/}, in order. */
    static final List<String> SCRIPT_NAMES = List.of(SCHEMA_RESOURCE.substring(SCHEMA_RESOURCE.lastIndexOf('/') + 1));

    /** Runs the schema scripts on {@code dataSource}, which renders each statement for its schema itself. */
    static void migrate(DataSource dataSource) {
        ExtensionJdbc.migrateSchema(dataSource, 20, ExtensionJdbc.loadSqlResource(FeedStore.class, SCHEMA_RESOURCE),
            "Failed to migrate varde feed tables");
    }

    /** The schema scripts rendered for {@code schema}, in order. */
    static List<String> script(SqlSchema schema) {
        return List.of(schema.render(ExtensionJdbc.loadSqlResource(FeedStore.class, SCHEMA_RESOURCE)));
    }

    /** Creates the {@code varde.feed} row of each configured feed that has none yet. */
    void ensureFeeds(Map<String, Boolean> feedStartPaused, Instant now) {
        if (feedStartPaused.isEmpty()) {
            return;
        }
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(ENSURE_FEED)) {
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
        ExtensionJdbc.inTransactionVoid(dataSource, "Failed to reset feed state", conn -> {
            try (Statement st = conn.createStatement()) {
                st.execute(DELETE_ALL_HISTORY);
                st.execute(DELETE_ALL_FEEDS);
            }
        });
    }

    /** The database's current time plus {@code offset} (the engine's simulated clock offset). */
    Instant databaseNow(Duration offset) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(DATABASE_NOW)) {
            ps.setLong(1, offset.toNanos() / 1_000L);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getTimestamp(1).toInstant();
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to read the database clock", e);
        }
    }

    Optional<FeedRow> findFeed(String feed) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(FIND_FEED)) {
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
        return ExtensionJdbc.inTransaction(dataSource, "Failed to ensure partition " + feed + "/" + partition, conn -> {
            try (PreparedStatement ins = conn.prepareStatement(ENSURE_PARTITION)) {
                ins.setString(1, feed);
                ins.setString(2, partition);
                ins.setString(3, initialCursor);
                ins.setString(4, forwardCursor);
                ins.setString(5, lowerCursor);
                ins.setString(6, upperCursor);
                ins.setTimestamp(7, Timestamp.from(now));
                ins.executeUpdate();
            }
            return readPartition(conn, feed, partition)
                .orElseThrow(() -> new VardeException("Partition row disappeared: " + feed + "/" + partition));
        });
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
             PreparedStatement ps = conn.prepareStatement(LIST_PARTITIONS)) {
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
        try (PreparedStatement ps = conn.prepareStatement(schema.render(ADVANCE_PARTITION))) {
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
        try (PreparedStatement ps = conn.prepareStatement(schema.render(CLAIM_RUN_UNSEEN_KEYS))) {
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
        return deleteKeys(conn, partition == null ? CLEAR_RUN_SEEN_KEYS : CLEAR_PARTITION_RUN_SEEN_KEYS, feed, partition);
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
        try (PreparedStatement ps = conn.prepareStatement(schema.render(CLAIM_UNSEEN_KEYS))) {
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
             PreparedStatement ps = conn.prepareStatement(PRUNE_SEEN_KEYS)) {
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
        return deleteKeys(conn, partition == null ? CLEAR_SEEN_KEYS : CLEAR_PARTITION_SEEN_KEYS, feed, partition);
    }

    private int deleteKeys(Connection conn, String sql, String feed, @Nullable String partition) throws SQLException {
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
        try (PreparedStatement ps = conn.prepareStatement(schema.render(RECORD_INJECTED))) {
            ps.setString(1, feed);
            ps.setString(2, partition);
            ps.setInt(3, count);
            ps.setTimestamp(4, ts);
            ps.setTimestamp(5, ts);
            ps.executeUpdate();
        }
        insertHistory(conn, feed, partition, "INJECT", Integer.toString(count), now);
    }

    /** Marks one partition or all partitions of {@code feed} as completed. */
    void markCompleted(String feed, @Nullable String partition, Instant now) {
        ExtensionJdbc.inTransactionVoid(dataSource, "Failed to mark completed on " + feed, conn -> {
            Timestamp ts = Timestamp.from(now);
            if (partition == null) {
                try (PreparedStatement ps = conn.prepareStatement(COMPLETE_FEED)) {
                    ps.setTimestamp(1, ts);
                    ps.setTimestamp(2, ts);
                    ps.setString(3, feed);
                    ps.executeUpdate();
                }
            } else {
                try (PreparedStatement ps = conn.prepareStatement(COMPLETE_PARTITION)) {
                    ps.setString(1, feed);
                    ps.setString(2, partition);
                    ps.setTimestamp(3, ts);
                    ps.setTimestamp(4, ts);
                    ps.executeUpdate();
                }
            }
            insertHistory(conn, feed, partition, "COMPLETE", null, now);
        });
    }

    /**
     * Marks the partition failing: counts the failure, keeps when the run of failures began, and
     * keeps the latest error. Doesn't bump the version, so it never fences a concurrent poll.
     */
    int recordFailure(String feed, String partition, String error, Instant now) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(RECORD_FAILURE)) {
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
        ExtensionJdbc.inTransactionVoid(dataSource, "Failed to allow skipping failing deliveries of " + feed, conn -> {
            try (PreparedStatement ps = conn.prepareStatement(ADD_SKIP_FAILING)) {
                ps.setString(1, feed);
                ps.setInt(2, count);
                ps.setTimestamp(3, Timestamp.from(now));
                ps.executeUpdate();
            }
            insertHistory(conn, feed, null, "SKIP_FAILING", Integer.toString(count), now);
        });
    }

    /**
     * Takes one allowed skip, if there is one, recording it against the partition that used it. In
     * {@code conn}'s open transaction, so the skip is only spent if what used it commits.
     */
    boolean takeSkipFailing(Connection conn, String feed, String partition, String detail, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(schema.render(TAKE_SKIP_FAILING))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setString(2, feed);
            if (ps.executeUpdate() == 0) {
                return false;
            }
        }
        insertHistory(conn, feed, partition, "SKIPPED_FAILING", detail, now);
        return true;
    }

    void recordEmptyPoll(String feed, String partition, long expectedVersion, Instant now) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(RECORD_EMPTY_POLL)) {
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
        ExtensionJdbc.inTransactionVoid(dataSource, "Failed to set paused=" + paused + " on " + feed, conn -> {
            Timestamp ts = Timestamp.from(now);
            Timestamp pausedAt = paused ? ts : null;
            String storedReason = paused ? reason : null;
            String storedBy = paused ? pausedBy : null;
            if (partition == null) {
                try (PreparedStatement ps = conn.prepareStatement(SET_FEED_PAUSED)) {
                    ps.setString(1, feed);
                    ps.setBoolean(2, paused);
                    ps.setTimestamp(3, pausedAt);
                    ps.setString(4, storedReason);
                    ps.setString(5, storedBy);
                    ps.setTimestamp(6, ts);
                    ps.executeUpdate();
                }
            } else {
                try (PreparedStatement ps = conn.prepareStatement(SET_PARTITION_PAUSED)) {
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
        });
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
        ExtensionJdbc.inTransactionVoid(dataSource, "Failed to seek " + feed + "/" + partition, conn -> {
            upsertSeek(conn, feed, partition, cursor, forwardCursor, lowerCursor, upperCursor, initialScanDone, now);
            clearRunSeenKeys(conn, feed, partition);
            if (clearDedupKeys) {
                clearSeenKeys(conn, feed, partition);
            }
            insertHistory(conn, feed, partition, action, cursor, now);
        });
    }

    void seekAllPartitions(
        String feed,
        List<PartitionSeek> seeks,
        boolean clearDedupKeys,
        String action,
        String detail,
        Instant now
    ) {
        ExtensionJdbc.inTransactionVoid(dataSource, "Failed to seek all partitions of " + feed, conn -> {
            for (PartitionSeek s : seeks) {
                upsertSeek(conn, feed, s.partition(), s.cursor(), s.forwardCursor(),
                    s.lowerCursor(), s.upperCursor(), s.initialScanDone(), now);
            }
            clearRunSeenKeys(conn, feed, null);
            if (clearDedupKeys) {
                clearSeenKeys(conn, feed, null);
            }
            insertHistory(conn, feed, null, action, detail, now);
        });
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
        try (PreparedStatement ps = conn.prepareStatement(schema.render(CREATE_REPLAY))) {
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
    }

    Optional<ReplayRow> findReplay(String id) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(FIND_REPLAY)) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapReplay(rs)) : Optional.empty();
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to find replay " + id, e);
        }
    }

    List<ReplayStatus> listReplays(String feed, boolean includeFinished) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(includeFinished ? LIST_REPLAYS : LIST_RUNNING_REPLAYS)) {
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
        try (PreparedStatement ps = conn.prepareStatement(schema.render(ADVANCE_REPLAY))) {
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
        return ExtensionJdbc.inTransaction(dataSource, "Failed to cancel replay " + id, conn -> {
            int updated;
            try (PreparedStatement ps = conn.prepareStatement(CANCEL_REPLAY)) {
                ps.setTimestamp(1, Timestamp.from(now));
                ps.setString(2, id);
                ps.setString(3, feed);
                updated = ps.executeUpdate();
            }
            if (updated == 1) {
                insertHistory(conn, feed, null, "REPLAY_CANCEL", id, now);
            }
            return updated == 1;
        });
    }

    List<FeedHistoryEntry> history(String feed, int limit) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(HISTORY)) {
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
        try (PreparedStatement ps = conn.prepareStatement(SEEK_PARTITION)) {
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

    /**
     * Records an action in {@code conn}'s open transaction. Rendered here, as the connection may be a caller's;
     * rendering again on this store's own connections changes nothing.
     */
    private void insertHistory(
        Connection conn,
        String feed,
        @Nullable String partition,
        String action,
        @Nullable String detail,
        Instant now
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(schema.render(INSERT_HISTORY))) {
            ps.setString(1, feed);
            ps.setString(2, partition);
            ps.setString(3, action);
            ps.setString(4, detail);
            ps.setTimestamp(5, Timestamp.from(now));
            ps.executeUpdate();
        }
    }

    private Optional<PartitionRow> readPartition(Connection conn, String feed, String partition) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(FIND_PARTITION)) {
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

    /** {@code t} as it is if unchecked, or wrapped in a {@link VardeException} with {@code message}. */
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
