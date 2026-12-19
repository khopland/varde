package io.github.khopland.varde.bench;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import javax.sql.DataSource;

import io.github.khopland.varde.bench.SustainedReport.FunctionStat;
import io.github.khopland.varde.bench.SustainedReport.IndexStat;
import io.github.khopland.varde.bench.SustainedReport.StatementStat;
import io.github.khopland.varde.bench.SustainedReport.TableStat;
import io.github.khopland.varde.bench.SustainedReport.WalRecordStat;
import io.github.khopland.varde.bench.SustainedReport.WalRelationStat;

import com.zaxxer.hikari.HikariDataSource;
import org.jspecify.annotations.Nullable;

/**
 * Reads what a load run cost Postgres: statistics snapshots before and after the window, WAL records by type and
 * relation (pg_walinspect), top statements (pg_stat_statements) and server settings.
 */
final class PostgresStatsCollector {

    private static final long WAL_CHUNK_BYTES = 32L << 20;

    private PostgresStatsCollector() {}

    static void prepareStatistics(DataSource ds, boolean embedded, List<String> notes) {
        // Only when the server doesn't track them already: setting it per database needs a superuser
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("/*bench*/ DO $$ BEGIN IF current_setting('track_functions') = 'none' THEN "
                + "EXECUTE format('ALTER DATABASE %I SET track_functions = ''pl''', current_database()); END IF; END $$");
        } catch (SQLException e) {
            notes.add("Function statistics unavailable (track_functions): " + e.getMessage());
        }
        tryExecute(ds, "/*bench*/ CREATE EXTENSION IF NOT EXISTS pg_walinspect", "pg_walinspect unavailable", notes);
        if (embedded) {
            // Keep the WAL window readable across checkpoints (our own throwaway server only)
            tryExecute(ds, "/*bench*/ ALTER SYSTEM SET wal_keep_size = '1GB'", "wal_keep_size not set", notes);
            tryExecute(ds, "/*bench*/ SELECT pg_reload_conf()", "reload failed", notes);
            notes.add("Embedded Postgres runs with fsync, synchronous_commit and full_page_writes off, so WAL "
                + "bytes have no full-page images; use --jdbc-url for production-like WAL numbers.");
        }
        if (statementsPreloaded(ds)) {
            tryExecute(ds, "/*bench*/ CREATE EXTENSION IF NOT EXISTS pg_stat_statements", "pg_stat_statements unavailable",
                notes);
        } else {
            notes.add("pg_stat_statements is not in shared_preload_libraries; statement counts skipped.");
        }
        // New connections pick up the database-level track_functions setting
        if (ds instanceof HikariDataSource hikari && hikari.getHikariPoolMXBean() != null) {
            hikari.getHikariPoolMXBean().softEvictConnections();
        }
    }

    static boolean statementsPreloaded(DataSource ds) {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                 "/*bench*/ SELECT current_setting('shared_preload_libraries') LIKE '%pg_stat_statements%'")) {
            rs.next();
            return rs.getBoolean(1);
        } catch (SQLException e) {
            return false;
        }
    }

    static boolean statementsAvailable(DataSource ds) {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                 "/*bench*/ SELECT current_setting('shared_preload_libraries') LIKE '%pg_stat_statements%' "
                     + "AND EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')")) {
            rs.next();
            return rs.getBoolean(1);
        } catch (SQLException e) {
            return false;
        }
    }

    static void resetStatements(DataSource ds) {
        if (statementsAvailable(ds)) {
            tryExecute(ds, "/*bench*/ SELECT pg_stat_statements_reset()", "pg_stat_statements_reset failed", new ArrayList<>());
        }
    }

    static void tryExecute(DataSource ds, String sql, String failure, List<String> notes) {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute(sql);
        } catch (SQLException e) {
            notes.add(failure + ": " + e.getMessage());
        }
    }

    record TableRow(long ins, long upd, long hot, long del, long dead, long autovacuum, long autoanalyze) {}

    record IndexRow(long scans, long tuplesRead, long bytes) {}

    record FunctionRow(long calls, double totalMs) {}

    record Snapshot(
        long transactions,
        long walBytes,
        long walRecords,
        long walFpi,
        Map<String, TableRow> tables,
        Map<String, IndexRow> indexes,
        Map<String, FunctionRow> functions
    ) {
        static Snapshot take(DataSource ds) throws SQLException {
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                long xacts;
                try (ResultSet rs = st.executeQuery(
                    "/*bench*/ SELECT xact_commit + xact_rollback FROM pg_stat_database WHERE datname = current_database()")) {
                    rs.next();
                    xacts = rs.getLong(1);
                }
                long walBytes;
                long walRecords;
                long walFpi;
                try (ResultSet rs = st.executeQuery("/*bench*/ SELECT wal_bytes::bigint, wal_records, wal_fpi FROM pg_stat_wal")) {
                    rs.next();
                    walBytes = rs.getLong(1);
                    walRecords = rs.getLong(2);
                    walFpi = rs.getLong(3);
                }
                Map<String, TableRow> tables = new LinkedHashMap<>();
                try (ResultSet rs = st.executeQuery("""
                    /*bench*/ SELECT COALESCE(p.relname, c.relname)::text, sum(s.n_tup_ins), sum(s.n_tup_upd),
                           sum(s.n_tup_hot_upd), sum(s.n_tup_del), sum(s.n_dead_tup), sum(s.autovacuum_count),
                           sum(s.autoanalyze_count)
                    FROM pg_stat_user_tables s
                    JOIN pg_class c ON c.oid = s.relid
                    LEFT JOIN pg_inherits i ON i.inhrelid = c.oid
                    LEFT JOIN pg_class p ON p.oid = i.inhparent
                    WHERE s.schemaname = 'varde'
                    GROUP BY 1 ORDER BY 1
                    """)) {
                    while (rs.next()) {
                        tables.put(rs.getString(1), new TableRow(rs.getLong(2), rs.getLong(3), rs.getLong(4),
                            rs.getLong(5), rs.getLong(6), rs.getLong(7), rs.getLong(8)));
                    }
                }
                Map<String, IndexRow> indexes = new LinkedHashMap<>();
                try (ResultSet rs = st.executeQuery("""
                    /*bench*/ SELECT indexrelname::text, idx_scan, idx_tup_read, pg_relation_size(indexrelid)
                    FROM pg_stat_user_indexes
                    WHERE schemaname = 'varde' AND relname = 'run_queue'
                    ORDER BY 1
                    """)) {
                    while (rs.next()) {
                        indexes.put(rs.getString(1), new IndexRow(rs.getLong(2), rs.getLong(3), rs.getLong(4)));
                    }
                }
                Map<String, FunctionRow> functions = new LinkedHashMap<>();
                try (ResultSet rs = st.executeQuery(
                    "/*bench*/ SELECT funcname::text, sum(calls), sum(total_time) FROM pg_stat_user_functions "
                        + "WHERE schemaname = 'varde' GROUP BY 1 ORDER BY 1")) {
                    while (rs.next()) {
                        functions.put(rs.getString(1), new FunctionRow(rs.getLong(2), rs.getDouble(3)));
                    }
                }
                return new Snapshot(xacts, walBytes, walRecords, walFpi, tables, indexes, functions);
            }
        }
    }

    record WalMark(String lsn, long executed) {
        static @Nullable WalMark take(DataSource ds, long executed) {
            try (Connection conn = ds.getConnection();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("/*bench*/ SELECT pg_current_wal_insert_lsn()::text")) {
                rs.next();
                return new WalMark(rs.getString(1), executed);
            } catch (SQLException e) {
                return null;
            }
        }
    }

    record WalWindow(long tasks, List<WalRecordStat> records, List<WalRelationStat> relations) {
        static final WalWindow EMPTY = new WalWindow(0, List.of(), List.of());

        static @Nullable WalWindow read(DataSource ds, @Nullable WalMark from, long executedNow, List<String> notes) {
            WalMark to = WalMark.take(ds, executedNow);
            if (from == null || to == null) {
                notes.add("WAL record window skipped: could not read the WAL position.");
                return null;
            }
            return new WalWindow(to.executed() - from.executed(), walStats(ds, from.lsn(), to.lsn(), notes),
                walByRelation(ds, from.lsn(), to.lsn(), notes));
        }
    }

    /**
     * Splits {@code [from, to)} into {@link #WAL_CHUNK_BYTES} pieces, so each pg_walinspect query decodes a short
     * range. One query over a whole window at 1,800 tasks/s ran for 24 s, and a snapshot held that long keeps
     * vacuum from removing the dead rows the run is measuring. A record is counted in the chunk it starts in.
     */
    static List<String[]> walChunks(String from, String to) {
        long start = lsn(from);
        long end = lsn(to);
        List<String[]> out = new ArrayList<>();
        for (long a = start; a < end; a += WAL_CHUNK_BYTES) {
            out.add(new String[] {lsnText(a), lsnText(Math.min(end, a + WAL_CHUNK_BYTES))});
        }
        return out;
    }

    static long lsn(String text) {
        int slash = text.indexOf('/');
        return (Long.parseLong(text.substring(0, slash), 16) << 32) | Long.parseLong(text.substring(slash + 1), 16);
    }

    static String lsnText(long lsn) {
        return Long.toHexString(lsn >>> 32).toUpperCase(Locale.ROOT) + "/" + Long.toHexString(lsn & 0xFFFF_FFFFL).toUpperCase(Locale.ROOT);
    }

    static List<WalRecordStat> walStats(DataSource ds, String from, String to, List<String> notes) {
        Map<String, long[]> byType = new HashMap<>();
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 /*bench*/ SELECT "resource_manager/record_type", count, combined_size
                 FROM pg_get_wal_stats(?::pg_lsn, ?::pg_lsn, true)
                 WHERE count > 0
                 """)) {
            for (String[] chunk : walChunks(from, to)) {
                ps.setString(1, chunk[0]);
                ps.setString(2, chunk[1]);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        long[] sums = byType.computeIfAbsent(rs.getString(1), k -> new long[2]);
                        sums[0] += rs.getLong(2);
                        sums[1] += rs.getLong(3);
                    }
                }
            }
        } catch (SQLException e) {
            notes.add("WAL record window unavailable (pg_walinspect, or WAL recycled; raise wal_keep_size): "
                + e.getMessage());
            return List.of();
        }
        List<WalRecordStat> out = new ArrayList<>();
        byType.forEach((type, sums) -> out.add(new WalRecordStat(type, sums[0], sums[1])));
        out.sort(Comparator.comparingLong(WalRecordStat::count).reversed().thenComparing(WalRecordStat::recordType));
        return out;
    }

    static List<WalRelationStat> walByRelation(DataSource ds, String from, String to, List<String> notes) {
        Map<List<String>, Long> byRelation = new HashMap<>();
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 /*bench*/ SELECT COALESCE(p.relname, c.relname)::text, b.resource_manager || '/' || b.record_type, count(*)
                 FROM pg_get_wal_block_info(?::pg_lsn, ?::pg_lsn, false) b
                 JOIN pg_class c ON c.relfilenode = b.relfilenode
                 JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'varde'
                 LEFT JOIN pg_inherits i ON i.inhrelid = c.oid
                 LEFT JOIN pg_class p ON p.oid = i.inhparent
                 WHERE b.reldatabase = (SELECT oid FROM pg_database WHERE datname = current_database())
                 GROUP BY 1, 2
                 """)) {
            for (String[] chunk : walChunks(from, to)) {
                ps.setString(1, chunk[0]);
                ps.setString(2, chunk[1]);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        byRelation.merge(List.of(rs.getString(1), rs.getString(2)), rs.getLong(3), Long::sum);
                    }
                }
            }
        } catch (SQLException e) {
            notes.add("WAL per-relation window unavailable: " + e.getMessage());
            return List.of();
        }
        List<WalRelationStat> out = new ArrayList<>();
        byRelation.forEach((key, count) -> out.add(new WalRelationStat(key.get(0), key.get(1), count)));
        out.sort(Comparator.comparingLong(WalRelationStat::count).reversed()
            .thenComparing(WalRelationStat::relation).thenComparing(WalRelationStat::recordType));
        return out;
    }

    static List<StatementStat> statements(DataSource ds, List<String> notes) {
        if (!statementsAvailable(ds)) {
            return List.of();
        }
        List<StatementStat> out = new ArrayList<>();
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("""
                 /*bench*/ SELECT regexp_replace(query, '\\s+', ' ', 'g'), calls, rows, mean_exec_time
                 FROM pg_stat_statements
                 WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                   AND query NOT LIKE '/*bench*/%'
                 ORDER BY calls DESC
                 LIMIT 15
                 """)) {
            while (rs.next()) {
                out.add(new StatementStat(rs.getString(1), rs.getLong(2), rs.getLong(3), rs.getDouble(4)));
            }
        } catch (SQLException e) {
            notes.add("pg_stat_statements read failed: " + e.getMessage());
        }
        return out;
    }

    static List<TableStat> tableDiff(Snapshot before, Snapshot after) {
        List<TableStat> out = new ArrayList<>();
        after.tables().forEach((table, a) -> {
            TableRow b = Optional.ofNullable(before.tables().get(table)).orElse(new TableRow(0, 0, 0, 0, 0, 0, 0));
            out.add(new TableStat(table, a.ins() - b.ins(), a.upd() - b.upd(), a.hot() - b.hot(), a.del() - b.del(),
                a.dead(), a.autovacuum() - b.autovacuum(), a.autoanalyze() - b.autoanalyze()));
        });
        return out;
    }

    static long deleted(Snapshot after, Snapshot before, String table) {
        TableRow a = after.tables().get(table);
        TableRow b = before.tables().get(table);
        return (a != null ? a.del() : 0) - (b != null ? b.del() : 0);
    }

    static List<IndexStat> indexDiff(Snapshot before, Snapshot after, Map<String, Long> peak) {
        List<IndexStat> out = new ArrayList<>();
        after.indexes().forEach((index, a) -> {
            IndexRow b = Optional.ofNullable(before.indexes().get(index)).orElse(new IndexRow(0, 0, 0));
            out.add(new IndexStat(index, a.scans() - b.scans(), a.tuplesRead() - b.tuplesRead(), a.bytes(),
                Math.max(a.bytes(), peak.getOrDefault(index, 0L))));
        });
        out.sort(Comparator.comparingLong(IndexStat::scans).reversed());
        return out;
    }

    static List<FunctionStat> functionDiff(Snapshot before, Snapshot after) {
        List<FunctionStat> out = new ArrayList<>();
        after.functions().forEach((fn, a) -> {
            FunctionRow b = Optional.ofNullable(before.functions().get(fn)).orElse(new FunctionRow(0, 0));
            if (a.calls() - b.calls() > 0) {
                out.add(new FunctionStat(fn, a.calls() - b.calls(), a.totalMs() - b.totalMs()));
            }
        });
        out.sort(Comparator.comparingLong(FunctionStat::calls).reversed());
        return out;
    }

    static String serverVersion(DataSource ds) throws SQLException {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("/*bench*/ SELECT current_setting('server_version')")) {
            rs.next();
            return "PostgreSQL " + rs.getString(1);
        }
    }

    static Map<String, String> settings(DataSource ds) throws SQLException {
        Map<String, String> out = new LinkedHashMap<>();
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("""
                 /*bench*/ SELECT name, setting || COALESCE(unit, '') FROM pg_settings
                 WHERE name IN ('fsync', 'synchronous_commit', 'full_page_writes', 'shared_buffers', 'max_wal_size',
                                'autovacuum', 'autovacuum_naptime', 'track_functions')
                 ORDER BY name
                 """)) {
            while (rs.next()) {
                out.put(rs.getString(1), rs.getString(2));
            }
        }
        return out;
    }
}
