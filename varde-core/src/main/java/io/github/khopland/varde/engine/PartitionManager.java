package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

import io.github.khopland.varde.engine.PostgresProtocol.ExpiredPartition;

/**
 * Manages daily UTC range partitions for {@code varde.task_body} and {@code varde.task_outcome}
 * using plain SQL DDL and catalog queries (no PL/pgSQL helper functions).
 */
final class PartitionManager {

    private static final DateTimeFormatter SUFFIX_FMT = DateTimeFormatter.ofPattern("yyyyMMdd");
    private static final Pattern SAFE_PARTITION_IDENT = Pattern.compile("^(task_body|task_outcome)_[0-9]{8}$");

    private final DbClock clock;

    PartitionManager(DbClock clock) {
        this.clock = clock;
    }

    int ensurePartitions(Connection conn, int daysBack, int daysAhead) throws SQLException {
        return ensurePartitions(conn, clock.txNow(conn), daysBack, daysAhead);
    }

    int ensurePartitions(Connection conn, Instant center, int daysBack, int daysAhead) throws SQLException {
        LocalDate centerDay = center.atZone(ZoneOffset.UTC).toLocalDate();
        int created = 0;

        try (Statement st = conn.createStatement()) {
            st.execute("SET LOCAL lock_timeout = '2s'");
            st.execute("SELECT pg_advisory_xact_lock(1003, 1)");
        }

        for (LocalDate day = centerDay.minusDays(daysBack); !day.isAfter(centerDay.plusDays(daysAhead)); day = day.plusDays(1)) {
            String suffix = SUFFIX_FMT.format(day);
            Instant start = day.atStartOfDay(ZoneOffset.UTC).toInstant();
            Instant end = day.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant();

            if (createPartitionIfMissing(conn, "task_body", "task_body_" + suffix, start, end)) {
                created++;
            }
            if (createPartitionIfMissing(conn, "task_outcome", "task_outcome_" + suffix, start, end)) {
                created++;
            }
        }
        return created;
    }

    private static boolean createPartitionIfMissing(
        Connection conn,
        String parent,
        String partitionName,
        Instant start,
        Instant end
    ) throws SQLException {
        if (!SAFE_PARTITION_IDENT.matcher(partitionName).matches()) {
            throw new IllegalArgumentException("Unexpected partition name: " + partitionName);
        }
        try (PreparedStatement ps = conn.prepareStatement("SELECT to_regclass(?) IS NULL")) {
            ps.setString(1, "varde." + partitionName);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                if (!rs.getBoolean(1)) {
                    return false;
                }
            }
        }
        String ddl = "CREATE TABLE IF NOT EXISTS varde." + partitionName
            + " PARTITION OF varde." + parent
            + " FOR VALUES FROM ('" + start + "') TO ('" + end + "')";
        try (Statement st = conn.createStatement()) {
            st.execute(ddl);
        }
        return true;
    }

    /**
     * Lists partitions eligible for safe {@code DETACH PARTITION CONCURRENTLY} + {@code DROP}
     * (or {@code FINALIZE} if a previous detach was interrupted).
     *
     * <p>Uses {@code max(succeeded_retention_days)} across all topics plus a 1-day grace buffer,
     * and skips {@code task_body} partitions still referenced by {@code run_queue} or by any
     * retained {@code task_outcome} (preserving replay).
     */
    List<ExpiredPartition> findExpiredPartitions(Connection conn, int minRetentionDays) throws SQLException {
        Instant now = clock.txNow(conn);
        int retention = maxRetentionDays(conn, minRetentionDays);
        LocalDate cutoff = now.atZone(ZoneOffset.UTC).toLocalDate().minusDays(retention + 1L);
        Instant cutoffTs = cutoff.atStartOfDay(ZoneOffset.UTC).toInstant();

        List<ExpiredPartition> expired = new ArrayList<>();

        for (PartitionEntry p : listPartitions(conn, "task_outcome", "^task_outcome_[0-9]{8}$")) {
            LocalDate partDay = LocalDate.parse(p.relname().substring(13, 21), SUFFIX_FMT);
            if (p.detachPending() || partDay.isBefore(cutoff)) {
                expired.add(new ExpiredPartition("task_outcome", p.relname(), p.detachPending()));
            }
        }

        for (PartitionEntry p : listPartitions(conn, "task_body", "^task_body_[0-9]{8}$")) {
            LocalDate partDay = LocalDate.parse(p.relname().substring(10, 18), SUFFIX_FMT);
            if (p.detachPending()) {
                expired.add(new ExpiredPartition("task_body", p.relname(), true));
            } else if (partDay.isBefore(cutoff)) {
                Instant dayStart = partDay.atStartOfDay(ZoneOffset.UTC).toInstant();
                Instant dayEnd = partDay.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant();
                if (!isTaskBodyDayInUse(conn, dayStart, dayEnd, cutoffTs)) {
                    expired.add(new ExpiredPartition("task_body", p.relname(), false));
                }
            }
        }
        return expired;
    }

    private static int maxRetentionDays(Connection conn, int minRetentionDays) throws SQLException {
        String sql = "SELECT GREATEST(?, COALESCE(max(succeeded_retention_days), ?)) FROM varde.topic";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, minRetentionDays);
            ps.setInt(2, minRetentionDays);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private static List<PartitionEntry> listPartitions(Connection conn, String parentRel, String regex)
            throws SQLException {
        String sql = """
            SELECT c.relname, i.inhdetachpending
            FROM pg_inherits i
            JOIN pg_class c ON c.oid = i.inhrelid
            JOIN pg_class p ON p.oid = i.inhparent
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'varde'
              AND p.relname = ?
              AND c.relname ~ ?
            ORDER BY c.relname
            """;
        List<PartitionEntry> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, parentRel);
            ps.setString(2, regex);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new PartitionEntry(rs.getString(1), rs.getBoolean(2)));
                }
            }
        }
        return out;
    }

    private static boolean isTaskBodyDayInUse(Connection conn, Instant dayStart, Instant dayEnd, Instant cutoffTs)
            throws SQLException {
        String queueSql = """
            SELECT EXISTS(
                SELECT 1 FROM varde.run_queue
                WHERE created_at >= ? AND created_at < ?
            )
            """;
        try (PreparedStatement ps = conn.prepareStatement(queueSql)) {
            ps.setTimestamp(1, Timestamp.from(dayStart));
            ps.setTimestamp(2, Timestamp.from(dayEnd));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                if (rs.getBoolean(1)) {
                    return true;
                }
            }
        }
        String outcomeSql = """
            SELECT EXISTS(
                SELECT 1 FROM varde.task_outcome o
                WHERE o.completed_at >= ?
                  AND o.created_at >= ?
                  AND o.created_at < ?
            )
            """;
        try (PreparedStatement ps = conn.prepareStatement(outcomeSql)) {
            ps.setTimestamp(1, Timestamp.from(cutoffTs));
            ps.setTimestamp(2, Timestamp.from(dayStart));
            ps.setTimestamp(3, Timestamp.from(dayEnd));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    /**
     * Detaches a partition without blocking concurrent reads/writes using
     * {@code DETACH PARTITION CONCURRENTLY} (must run in autocommit mode), then drops it.
     */
    boolean detachAndDropPartitionConcurrently(Connection autoCommitConn, ExpiredPartition part) throws SQLException {
        if (!"task_outcome".equals(part.parentRel()) && !"task_body".equals(part.parentRel())) {
            throw new IllegalArgumentException("Unexpected parent relation: " + part.parentRel());
        }
        if (!SAFE_PARTITION_IDENT.matcher(part.partitionRel()).matches()) {
            throw new IllegalArgumentException("Unexpected partition name: " + part.partitionRel());
        }
        boolean locked = false;
        try (PreparedStatement ps = autoCommitConn.prepareStatement("SELECT pg_try_advisory_lock(1003, 2)")) {
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                locked = rs.getBoolean(1);
            }
        }
        if (!locked) {
            return false;
        }
        try (Statement st = autoCommitConn.createStatement()) {
            String detachSql = part.detachPending()
                ? "ALTER TABLE varde." + part.parentRel() + " DETACH PARTITION varde." + part.partitionRel() + " FINALIZE"
                : "ALTER TABLE varde." + part.parentRel() + " DETACH PARTITION varde." + part.partitionRel() + " CONCURRENTLY";
            try {
                st.execute(detachSql);
            } catch (SQLException e) {
                // 42P01 (undefined_table) or 42809 (wrong_object_type / already detached) -> safe to ignore
                if (!"42P01".equals(e.getSQLState()) && !"42809".equals(e.getSQLState())) {
                    throw e;
                }
            }
            st.execute("DROP TABLE IF EXISTS varde." + part.partitionRel());
            return true;
        } finally {
            try (PreparedStatement ps = autoCommitConn.prepareStatement("SELECT pg_advisory_unlock(1003, 2)")) {
                ps.execute();
            } catch (SQLException ignored) {
                // Connection closing will also release session advisory locks
            }
        }
    }

    List<String> findMissingUpcomingPartitions(Connection conn, int daysAhead) throws SQLException {
        Instant now = clock.txNow(conn);
        LocalDate today = now.atZone(ZoneOffset.UTC).toLocalDate();
        List<String> expected = new ArrayList<>((daysAhead + 1) * 2);
        for (int i = 0; i <= daysAhead; i++) {
            String suffix = SUFFIX_FMT.format(today.plusDays(i));
            expected.add("task_body_" + suffix);
            expected.add("task_outcome_" + suffix);
        }
        String sql = """
            SELECT rel
            FROM unnest(?) AS u(rel)
            WHERE to_regclass('varde.' || rel) IS NULL
            ORDER BY rel
            """;
        List<String> missing = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setArray(1, conn.createArrayOf("text", expected.toArray(String[]::new)));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    missing.add(rs.getString(1));
                }
            }
        }
        return missing;
    }

    private record PartitionEntry(String relname, boolean detachPending) {}
}
