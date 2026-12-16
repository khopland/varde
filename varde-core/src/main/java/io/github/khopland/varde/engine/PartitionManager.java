package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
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
 * Manages daily UTC range partitions for {@code varde.task_outcome}
 * using plain SQL DDL and catalog queries (no PL/pgSQL helper functions).
 */
final class PartitionManager {

    private static final DateTimeFormatter SUFFIX_FMT = DateTimeFormatter.ofPattern("yyyyMMdd");
    private static final Pattern SAFE_PARTITION_IDENT = Pattern.compile("^task_outcome_[0-9]{8}$");

    private final DbClock clock;

    PartitionManager(DbClock clock) {
        this.clock = clock;
    }

    /**
     * Finds the {@code task_outcome} daily partitions in {@code [today - daysBack, today + daysAhead]}
     * that do not exist yet, in one catalog round trip. "Today" is the UTC day of {@code center}, or of the
     * transaction start time (plus the test clock offset) when {@code center} is null.
     *
     * <p>A name counts as present when any relation by that name exists in schema {@code varde} (the same test as
     * {@code to_regclass}), so a partition whose detach is still pending is never re-created.
     */
    private static final String MISSING_PARTITIONS_SQL = Sql.load("partition/missing_partitions_sql");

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
                    if (!"task_outcome".equals(parent)) {
                        throw new IllegalStateException("Unexpected parent relation: " + parent);
                    }
                    missing.add(new MissingPartition(parent, day));
                }
            }
        }
        return missing;
    }

    /**
     * Lists {@code task_outcome} partitions eligible for safe {@code DETACH PARTITION CONCURRENTLY} + {@code DROP}
     * (or {@code FINALIZE} if a previous detach was interrupted).
     *
     * <p>Uses the longest outcome retention of any topic plus a 1-day grace buffer.
     */
    List<ExpiredPartition> findExpiredPartitions(Connection conn, int minRetentionDays) throws SQLException {
        Instant now = clock.txNow(conn);
        int retention = maxRetentionDays(conn, minRetentionDays);
        LocalDate cutoff = now.atZone(ZoneOffset.UTC).toLocalDate().minusDays(retention + 1L);

        List<ExpiredPartition> expired = new ArrayList<>();

        for (PartitionEntry p : listPartitions(conn, "task_outcome", "^task_outcome_[0-9]{8}$")) {
            LocalDate partDay = LocalDate.parse(p.relname().substring(13, 21), SUFFIX_FMT);
            if (p.detachPending() || partDay.isBefore(cutoff)) {
                expired.add(new ExpiredPartition("task_outcome", p.relname(), p.detachPending()));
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
        String sql = Sql.load("partition/list_partitions");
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

    /**
     * Detaches a partition without blocking concurrent reads/writes using
     * {@code DETACH PARTITION CONCURRENTLY} (must run in autocommit mode), then drops it.
     *
     * <p>The caller must hold the {@code partition-detach} lease in {@code varde.maintenance_lock} so two
     * nodes never detach at once. (A session advisory lock taken here would break behind PgBouncer in
     * transaction mode: the lock and its unlock can run on different server connections.)
     */
    boolean detachAndDropPartitionConcurrently(Connection autoCommitConn, ExpiredPartition part) throws SQLException {
        if (!"task_outcome".equals(part.parentRel())) {
            throw new IllegalArgumentException("Unexpected parent relation: " + part.parentRel());
        }
        if (!SAFE_PARTITION_IDENT.matcher(part.partitionRel()).matches()) {
            throw new IllegalArgumentException("Unexpected partition name: " + part.partitionRel());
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
