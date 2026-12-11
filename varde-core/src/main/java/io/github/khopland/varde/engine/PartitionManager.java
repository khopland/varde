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

import org.jspecify.annotations.Nullable;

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

    /**
     * Finds the {@code task_body}/{@code task_outcome} daily partitions in {@code [today - daysBack, today + daysAhead]}
     * that do not exist yet, in one catalog round trip. "Today" is the UTC day of {@code center}, or of the
     * transaction start time (plus the test clock offset) when {@code center} is null.
     *
     * <p>A name counts as present when any relation by that name exists in schema {@code varde} (the same test as
     * {@code to_regclass}), so a partition whose detach is still pending is never re-created.
     */
    private static final String MISSING_PARTITIONS_SQL = """
        WITH base AS (
            SELECT (COALESCE(?::timestamptz, now() + ?::bigint * interval '1 microsecond') AT TIME ZONE 'UTC')::date
                AS today
        )
        SELECT par.parent, base.today + k AS day
        FROM base
        CROSS JOIN generate_series(-?::int, ?::int) AS k
        CROSS JOIN (VALUES ('task_body'), ('task_outcome')) AS par(parent)
        WHERE NOT EXISTS (
            SELECT 1
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'varde'
              AND c.relname = par.parent || '_' || to_char(base.today + k, 'YYYYMMDD')
        )
        ORDER BY par.parent, day
        """;

    int ensurePartitions(Connection conn, int daysBack, int daysAhead) throws SQLException {
        return ensurePartitions(conn, null, daysBack, daysAhead);
    }

    /**
     * Creates any missing daily partitions in {@code [center - daysBack, center + daysAhead]} (UTC days).
     *
     * <p>When every partition already exists (the steady state) this is a single read-only catalog query: no
     * advisory lock, no {@code lock_timeout}, no DDL. Otherwise it takes the partition-DDL advisory lock,
     * re-checks (another node may have just created them), and issues all {@code CREATE TABLE ... PARTITION OF}
     * statements in one multi-statement round trip.
     */
    int ensurePartitions(Connection conn, @Nullable Instant center, int daysBack, int daysAhead) throws SQLException {
        if (daysBack < 0 || daysAhead < 0) {
            throw new IllegalArgumentException("daysBack and daysAhead must be >= 0");
        }
        if (findMissing(conn, center, daysBack, daysAhead).isEmpty()) {
            return 0;
        }
        try (Statement st = conn.createStatement()) {
            st.execute("SELECT set_config('lock_timeout', '2s', true), pg_advisory_xact_lock(1003, 1)");
        }
        List<MissingPartition> missing = findMissing(conn, center, daysBack, daysAhead);
        if (missing.isEmpty()) {
            return 0;
        }
        StringBuilder ddl = new StringBuilder();
        for (MissingPartition m : missing) {
            String partitionName = m.name();
            if (!SAFE_PARTITION_IDENT.matcher(partitionName).matches()) {
                throw new IllegalArgumentException("Unexpected partition name: " + partitionName);
            }
            Instant start = m.day().atStartOfDay(ZoneOffset.UTC).toInstant();
            Instant end = m.day().plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant();
            ddl.append("CREATE TABLE IF NOT EXISTS varde.").append(partitionName)
                .append(" PARTITION OF varde.").append(m.parent())
                .append(" FOR VALUES FROM ('").append(start).append("') TO ('").append(end).append("');\n");
        }
        try (Statement st = conn.createStatement()) {
            st.execute(ddl.toString());
        }
        return missing.size();
    }

    private List<MissingPartition> findMissing(Connection conn, @Nullable Instant center, int daysBack, int daysAhead)
            throws SQLException {
        List<MissingPartition> missing = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(MISSING_PARTITIONS_SQL)) {
            ps.setTimestamp(1, DbClock.toTimestamp(center));
            ps.setLong(2, clock.offsetMicros());
            ps.setInt(3, daysBack);
            ps.setInt(4, daysAhead);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String parent = rs.getString(1);
                    LocalDate day = rs.getObject(2, LocalDate.class);
                    if (!"task_body".equals(parent) && !"task_outcome".equals(parent)) {
                        throw new IllegalStateException("Unexpected parent relation: " + parent);
                    }
                    missing.add(new MissingPartition(parent, day));
                }
            }
        }
        return missing;
    }

    /**
     * Lists partitions eligible for safe {@code DETACH PARTITION CONCURRENTLY} + {@code DROP}
     * (or {@code FINALIZE} if a previous detach was interrupted).
     *
     * <p>Uses the longest outcome retention of any topic plus a 1-day grace buffer,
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
        String sql = "SELECT GREATEST(?, COALESCE(max(" + HousekeepingStore.LONGEST_OUTCOME_RETENTION + "), ?)) FROM varde.topic";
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

    /** Names of the partitions for today through {@code today + daysAhead} (UTC) that do not exist, in one query. */
    List<String> findMissingUpcomingPartitions(Connection conn, int daysAhead) throws SQLException {
        List<String> names = new ArrayList<>();
        for (MissingPartition m : findMissing(conn, null, 0, daysAhead)) {
            names.add(m.name());
        }
        names.sort(null);
        return names;
    }

    private record PartitionEntry(String relname, boolean detachPending) {}

    private record MissingPartition(String parent, LocalDate day) {
        String name() {
            return parent + "_" + SUFFIX_FMT.format(day);
        }
    }
}
