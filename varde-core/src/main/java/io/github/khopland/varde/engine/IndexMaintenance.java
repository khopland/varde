package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Rebuilds bloated {@code varde.run_queue} indexes with {@code REINDEX INDEX CONCURRENTLY} and cleans up the
 * {@code _ccnew}/{@code _ccold} indexes an interrupted rebuild leaves behind.
 *
 * <p>Partial indexes on a high-churn table bloat even when vacuum keeps the heap healthy, because emptied
 * leaf pages are only reused, never returned. A rebuild compacts them without blocking reads or writes.
 *
 * <p>Concurrent DDL cannot run inside a transaction block, so it uses its own autocommit connection. Two
 * nodes are kept apart by a {@code varde.maintenance_lock} row lease rather than a session advisory lock: a
 * row lease works through PgBouncer in transaction mode, where a session lock and its unlock can land on
 * different server connections.
 *
 * <p>No session settings are changed: behind a transaction-mode pooler a {@code SET} would leak into other
 * clients' sessions. If {@code statement_timeout} cancels a rebuild, the leftover index is dropped right away
 * (or on the next run), and the original index stays in place.
 */
final class IndexMaintenance {

    private static final Logger log = LoggerFactory.getLogger(IndexMaintenance.class);

    /** Lease names in {@code varde.maintenance_lock}. */
    static final String REINDEX_LEASE = "reindex";

    private static final Pattern SAFE_IDENT = Pattern.compile("[a-z0-9_]{1,63}");
    private static final Pattern LEFTOVER = Pattern.compile(".*_cc(new|old)[0-9]*");

    private static final int PAGE_BYTES = 8192;
    /** Usable bytes per btree leaf page: page minus header (24) and btree special space (16), at fillfactor 90. */
    private static final double LEAF_USABLE_BYTES = (PAGE_BYTES - 24 - 16) * 0.90;

    static final String SQL_INDEX_STATS = Sql.load("index/index_stats");

    /**
     * Takes the named lease when nobody holds it and its last run finished at least {@code minInterval} ago,
     * or when the holder started more than {@code staleAfter} ago (presumed dead). Atomic in one statement.
     */
    static final String SQL_ACQUIRE = Sql.load("index/acquire");

    static final String SQL_RELEASE = Sql.load("index/release");

    /** Size, estimated bloat and validity of one index. */
    record IndexStat(String name, long sizeBytes, double estimatedBloat, boolean valid) {

        boolean isLeftover() {
            return LEFTOVER.matcher(name).matches();
        }
    }

    /** What one maintenance pass did. */
    record Report(List<String> rebuilt, List<String> droppedLeftovers, List<String> failed) {
        static final Report SKIPPED = new Report(List.of(), List.of(), List.of());
    }

    private IndexMaintenance() {}

    static boolean tryAcquire(Connection conn, String lease, long nodeId, Duration minInterval, Duration staleAfter)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_ACQUIRE)) {
            ps.setString(1, lease);
            ps.setLong(2, nodeId);
            ps.setLong(3, minInterval.toMillis());
            ps.setLong(4, staleAfter.toMillis());
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    static void release(Connection conn, String lease, long nodeId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_RELEASE)) {
            ps.setString(1, lease);
            ps.setLong(2, nodeId);
            ps.executeUpdate();
        }
    }

    static List<IndexStat> indexStats(Connection conn) throws SQLException {
        List<IndexStat> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(SQL_INDEX_STATS);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                long size = rs.getLong("size_bytes");
                out.add(new IndexStat(
                    rs.getString("relname"),
                    size,
                    estimateBloat(size, rs.getDouble("reltuples"), rs.getLong("key_width")),
                    rs.getBoolean("indisvalid")));
            }
        }
        return out;
    }

    /**
     * Estimates the fraction of a btree index that is dead space, from its entry count and average key width
     * (from {@code pg_stats}). Returns 0 when the index has never been vacuumed or analyzed
     * ({@code reltuples < 0}), so an unknown index is never rebuilt on a guess.
     */
    static double estimateBloat(long sizeBytes, double reltuples, long keyWidth) {
        if (reltuples < 0 || sizeBytes <= PAGE_BYTES) {
            return 0.0;
        }
        // IndexTupleData header (8 bytes incl. heap TID) + key, MAXALIGNed, plus a 4-byte line pointer
        long tupleBytes = ((8 + Math.max(keyWidth, 1) + 7) / 8) * 8 + 4;
        double leafPages = Math.ceil(reltuples * tupleBytes / LEAF_USABLE_BYTES);
        // + metapage, + ~1% internal pages
        double expectedPages = 1 + leafPages * 1.01;
        double actualPages = (double) sizeBytes / PAGE_BYTES;
        return Math.clamp(1.0 - expectedPages / actualPages, 0.0, 1.0);
    }

    /**
     * Drops leftovers of interrupted rebuilds, then rebuilds every invalid index and every index at least
     * {@code minBytes} large whose estimated bloat is at least {@code bloatThreshold}. Never throws for a
     * single index: failures are logged and reported.
     *
     * @param autoCommitConn connection in autocommit mode (concurrent DDL cannot run in a transaction)
     */
    static Report run(Connection autoCommitConn, double bloatThreshold, long minBytes) throws SQLException {
        return run(autoCommitConn, bloatThreshold, minBytes, Integer.MAX_VALUE);
    }

    /**
     * Drops leftovers of interrupted rebuilds, rebuilds every invalid non-leftover index, and rebuilds at
     * most {@code maxBloatedRebuilds} bloated indexes (largest first) whose size is at least {@code minBytes}
     * and estimated bloat is at least {@code bloatThreshold}. Limiting bloated rebuilds per pass avoids
     * holding {@code ShareUpdateExclusiveLock} back-to-back across several indexes and starving autovacuum
     * on a busy {@code run_queue}.
     *
     * @param autoCommitConn connection in autocommit mode (concurrent DDL cannot run in a transaction)
     */
    static Report run(Connection autoCommitConn, double bloatThreshold, long minBytes, int maxBloatedRebuilds)
            throws SQLException {
        List<String> rebuilt = new ArrayList<>();
        List<String> dropped = new ArrayList<>();
        List<String> failed = new ArrayList<>();

        List<IndexStat> stats = indexStats(autoCommitConn);
        for (IndexStat s : stats) {
            if (s.isLeftover() && !s.valid()) {
                if (dropConcurrently(autoCommitConn, s.name())) {
                    dropped.add(s.name());
                }
            }
        }
        List<IndexStat> invalid = new ArrayList<>();
        List<IndexStat> bloated = new ArrayList<>();
        for (IndexStat s : stats) {
            if (s.isLeftover()) {
                continue;
            }
            if (!s.valid()) {
                invalid.add(s);
            } else if (s.sizeBytes() >= minBytes && s.estimatedBloat() >= bloatThreshold) {
                bloated.add(s);
            }
        }
        bloated.sort(Comparator.comparingLong(IndexStat::sizeBytes).reversed().thenComparing(IndexStat::name));

        List<IndexStat> due = new ArrayList<>(invalid.size() + Math.min(bloated.size(), Math.max(0, maxBloatedRebuilds)));
        due.addAll(invalid);
        int bloatedLimit = Math.min(bloated.size(), Math.max(0, maxBloatedRebuilds));
        for (int i = 0; i < bloatedLimit; i++) {
            due.add(bloated.get(i));
        }

        for (IndexStat s : due) {
            if (reindexConcurrently(autoCommitConn, s.name())) {
                rebuilt.add(s.name());
                log.info("Rebuilt index varde.{} ({} bytes, estimated bloat {}%, valid={})",
                    s.name(), s.sizeBytes(), Math.round(s.estimatedBloat() * 100), s.valid());
            } else {
                failed.add(s.name());
                // An interrupted rebuild leaves an invalid _ccnew index behind: drop it now rather than next run
                for (IndexStat leftover : indexStats(autoCommitConn)) {
                    if (leftover.isLeftover() && !leftover.valid() && dropConcurrently(autoCommitConn, leftover.name())) {
                        dropped.add(leftover.name());
                    }
                }
            }
        }
        return new Report(List.copyOf(rebuilt), List.copyOf(dropped), List.copyOf(failed));
    }

    private static boolean reindexConcurrently(Connection conn, String index) {
        requireSafe(index);
        try (Statement st = conn.createStatement()) {
            st.execute("REINDEX INDEX CONCURRENTLY varde." + index);
            return true;
        } catch (SQLException e) {
            log.warn("REINDEX INDEX CONCURRENTLY varde.{} failed (SQLSTATE {}): {}", index, e.getSQLState(), e.getMessage());
            return false;
        }
    }

    private static boolean dropConcurrently(Connection conn, String index) {
        requireSafe(index);
        try (Statement st = conn.createStatement()) {
            st.execute("DROP INDEX CONCURRENTLY IF EXISTS varde." + index);
            log.info("Dropped leftover index varde.{} from an interrupted rebuild", index);
            return true;
        } catch (SQLException e) {
            log.warn("DROP INDEX CONCURRENTLY varde.{} failed (SQLSTATE {}): {}", index, e.getSQLState(), e.getMessage());
            return false;
        }
    }

    private static void requireSafe(String ident) {
        if (!SAFE_IDENT.matcher(ident).matches()) {
            throw new IllegalArgumentException("Unexpected index name: " + ident);
        }
    }
}
