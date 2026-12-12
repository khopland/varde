package io.github.khopland.varde.bench;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;

/**
 * Measures what a window of work cost Postgres, in numbers that barely depend on the machine: WAL record bytes
 * and records (from {@code pg_walinspect}, exact for the LSN range), full-page-image bytes kept apart because
 * they depend on when the last checkpoint was, commits, B-tree and heap inserts, round trips, and statement
 * calls, rows and shared buffers (from {@code pg_stat_statements}).
 *
 * <p>Every query the harness sends starts with {@code /*bench*}{@code /}, and statement counts leave those out,
 * so only the engine's own SQL is counted.
 */
final class CostProbe {

    /** Statements that claim work: the FIFO pick and the SINGULAR shard lock and candidate search. */
    static final Pattern CLAIM = Pattern.compile("picked AS|locked_shards|active_idents|shard_candidates");

    private final DataSource ds;
    private final VardeBenchmark.BenchDb db;
    private final boolean walinspect;
    private final boolean statements;

    record Mark(String lsn, long roundTrips, Map<Long, StatementRow> statements) {}

    record StatementRow(String query, long calls, long rows, long sharedHit, long sharedRead, double totalMs) {}

    /**
     * The cost of one window.
     *
     * @param units what the per-unit figures divide by (tasks pushed or tasks executed)
     * @param walBytes all WAL written, from the LSN difference
     * @param walRecordBytes WAL without full-page images; null without {@code pg_walinspect}
     * @param walFpiBytes full-page-image bytes; null without {@code pg_walinspect}
     * @param walRecords WAL records; null without {@code pg_walinspect}
     * @param commits commit records, that is, transactions that wrote; null without {@code pg_walinspect}
     * @param btreeInserts B-tree leaf inserts (index tuples written); null without {@code pg_walinspect}
     * @param heapInserts heap insert records; null without {@code pg_walinspect}
     * @param heapUpdates heap update records (HOT included); null without {@code pg_walinspect}
     * @param roundTrips round trips the engines made
     * @param statementCalls engine statements executed; null without {@code pg_stat_statements}
     * @param sharedBuffers shared buffers hit plus read by engine statements; null without {@code pg_stat_statements}
     * @param claimCalls claim statements executed; null without {@code pg_stat_statements}
     * @param claimBuffers shared buffers hit plus read by claim statements; null without {@code pg_stat_statements}
     * @param claimRows rows returned by claim statements; null without {@code pg_stat_statements}
     * @param claimMicros time Postgres spent executing claim statements, in microseconds (depends on the machine,
     *     so never gated); null without {@code pg_stat_statements}
     * @param topStatements the engine statements with the most buffers in the window
     */
    record Cost(
        long units,
        long walBytes,
        @Nullable Long walRecordBytes,
        @Nullable Long walFpiBytes,
        @Nullable Long walRecords,
        @Nullable Long commits,
        @Nullable Long btreeInserts,
        @Nullable Long heapInserts,
        @Nullable Long heapUpdates,
        long roundTrips,
        @Nullable Long statementCalls,
        @Nullable Long sharedBuffers,
        @Nullable Long claimCalls,
        @Nullable Long claimBuffers,
        @Nullable Long claimRows,
        @Nullable Long claimMicros,
        List<StatementCost> topStatements
    ) {

        /** Every metric divided by {@link #units}, with buffers and rows per claim divided by claim calls. */
        Map<String, Double> perUnit() {
            Map<String, Double> out = new LinkedHashMap<>();
            double u = Math.max(1, units);
            put(out, "walRecordBytes", walRecordBytes, u);
            put(out, "walRecords", walRecords, u);
            put(out, "commits", commits, u);
            put(out, "btreeInserts", btreeInserts, u);
            put(out, "heapInserts", heapInserts, u);
            put(out, "heapUpdates", heapUpdates, u);
            put(out, "roundTrips", roundTrips, u);
            put(out, "statements", statementCalls, u);
            put(out, "sharedBuffers", sharedBuffers, u);
            if (claimCalls != null && claimCalls > 0) {
                put(out, "buffersPerClaim", claimBuffers, claimCalls);
                put(out, "rowsPerClaim", claimRows, claimCalls);
                put(out, "msPerClaim", claimMicros, claimCalls * 1000.0);
            }
            put(out, "walBytes", walBytes, u);
            put(out, "walFpiBytes", walFpiBytes, u);
            return out;
        }

        private static void put(Map<String, Double> out, String name, @Nullable Long value, double divisor) {
            if (value != null) {
                out.put(name, value / divisor);
            }
        }
    }

    record StatementCost(String query, long calls, long rows, long sharedBuffers, boolean claim) {}

    CostProbe(VardeBenchmark.BenchDb db, List<String> notes) {
        this.db = db;
        this.ds = db.raw();
        this.walinspect = tryExecute("/*bench*/ CREATE EXTENSION IF NOT EXISTS pg_walinspect", notes,
            "pg_walinspect unavailable, so WAL record, commit and insert counts are skipped");
        boolean preloaded = queryBoolean(
            "/*bench*/ SELECT current_setting('shared_preload_libraries') LIKE '%pg_stat_statements%'");
        this.statements = preloaded && tryExecute("/*bench*/ CREATE EXTENSION IF NOT EXISTS pg_stat_statements", notes,
            "pg_stat_statements unavailable, so statement and buffer counts are skipped");
        if (!preloaded) {
            notes.add("pg_stat_statements is not in shared_preload_libraries, so statement and buffer counts are skipped.");
        }
    }

    boolean statementsAvailable() {
        return statements;
    }

    boolean walinspectAvailable() {
        return walinspect;
    }

    /** Runs {@code CHECKPOINT} if this role may; returns whether it did. */
    boolean checkpoint(List<String> notes) {
        return tryExecute("/*bench*/ CHECKPOINT", notes, "CHECKPOINT not allowed");
    }

    Mark mark() throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            String lsn;
            try (ResultSet rs = st.executeQuery("/*bench*/ SELECT pg_current_wal_insert_lsn()::text")) {
                rs.next();
                lsn = rs.getString(1);
            }
            long roundTrips = db.roundTrips();
            Map<Long, StatementRow> rows = new LinkedHashMap<>();
            if (statements) {
                try (ResultSet rs = st.executeQuery("""
                    /*bench*/ SELECT queryid, regexp_replace(query, '\\s+', ' ', 'g'), calls, rows,
                           shared_blks_hit, shared_blks_read, total_exec_time
                    FROM pg_stat_statements
                    WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                      AND query NOT LIKE '/*bench*/%'
                    """)) {
                    while (rs.next()) {
                        rows.put(rs.getLong(1), new StatementRow(rs.getString(2), rs.getLong(3), rs.getLong(4),
                            rs.getLong(5), rs.getLong(6), rs.getDouble(7)));
                    }
                }
            }
            return new Mark(lsn, roundTrips, rows);
        }
    }

    Cost cost(Mark from, Mark to, long units) throws SQLException {
        long walBytes;
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("/*bench*/ SELECT pg_wal_lsn_diff(?::pg_lsn, ?::pg_lsn)::bigint")) {
            ps.setString(1, to.lsn());
            ps.setString(2, from.lsn());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                walBytes = rs.getLong(1);
            }
        }
        Long recordBytes = null;
        Long fpiBytes = null;
        Long records = null;
        Long commits = null;
        Long btree = null;
        Long heapIns = null;
        Long heapUpd = null;
        if (walinspect && walBytes > 0 && awaitFlushed(to.lsn())) {
            long rb = 0;
            long fb = 0;
            long rc = 0;
            long cm = 0;
            long bt = 0;
            long hi = 0;
            long hu = 0;
            try (Connection conn = ds.getConnection();
                 PreparedStatement ps = conn.prepareStatement("""
                     /*bench*/ SELECT "resource_manager/record_type", count, record_size, fpi_size
                     FROM pg_get_wal_stats(?::pg_lsn, ?::pg_lsn, true)
                     WHERE count > 0
                     """)) {
                ps.setString(1, from.lsn());
                ps.setString(2, to.lsn());
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String type = rs.getString(1);
                        long count = rs.getLong(2);
                        rc += count;
                        rb += rs.getLong(3);
                        fb += rs.getLong(4);
                        if (type.startsWith("Transaction/COMMIT")) {
                            cm += count;
                        } else if (type.equals("Btree/INSERT_LEAF") || type.equals("Btree/INSERT_POST")) {
                            bt += count;
                        } else if (type.startsWith("Heap/INSERT") || type.startsWith("Heap2/MULTI_INSERT")) {
                            hi += count;
                        } else if (type.startsWith("Heap/UPDATE") || type.startsWith("Heap/HOT_UPDATE")) {
                            hu += count;
                        }
                    }
                }
            }
            recordBytes = rb;
            fpiBytes = fb;
            records = rc;
            commits = cm;
            btree = bt;
            heapIns = hi;
            heapUpd = hu;
        } else if (walinspect) {
            recordBytes = 0L;
            fpiBytes = 0L;
            records = 0L;
            commits = 0L;
            btree = 0L;
            heapIns = 0L;
            heapUpd = 0L;
        }

        Long calls = null;
        Long buffers = null;
        Long claimCalls = null;
        Long claimBuffers = null;
        Long claimRows = null;
        Long claimMicros = null;
        List<StatementCost> top = new ArrayList<>();
        if (statements) {
            long c = 0;
            long b = 0;
            long cc = 0;
            long cb = 0;
            long cr = 0;
            double cms = 0;
            for (Map.Entry<Long, StatementRow> e : to.statements().entrySet()) {
                StatementRow after = e.getValue();
                StatementRow before = from.statements().get(e.getKey());
                long dCalls = after.calls() - (before == null ? 0 : before.calls());
                if (dCalls <= 0) {
                    continue;
                }
                long dRows = after.rows() - (before == null ? 0 : before.rows());
                long dBuffers = after.sharedHit() + after.sharedRead()
                    - (before == null ? 0 : before.sharedHit() + before.sharedRead());
                boolean claim = CLAIM.matcher(after.query()).find();
                c += dCalls;
                b += dBuffers;
                if (claim) {
                    cc += dCalls;
                    cb += dBuffers;
                    cr += dRows;
                    cms += after.totalMs() - (before == null ? 0 : before.totalMs());
                }
                top.add(new StatementCost(after.query(), dCalls, dRows, dBuffers, claim));
            }
            top.sort(Comparator.comparingLong(StatementCost::sharedBuffers).reversed());
            if (top.size() > 12) {
                top = new ArrayList<>(top.subList(0, 12));
            }
            calls = c;
            buffers = b;
            claimCalls = cc;
            claimBuffers = cb;
            claimRows = cr;
            claimMicros = Math.round(cms * 1000);
        }
        return new Cost(units, walBytes, recordBytes, fpiBytes, records, commits, btree, heapIns, heapUpd,
            to.roundTrips() - from.roundTrips(), calls, buffers, claimCalls, claimBuffers, claimRows, claimMicros,
            List.copyOf(top));
    }

    /**
     * {@code pg_walinspect} reads only flushed WAL. With {@code synchronous_commit = off} the WAL writer flushes
     * within {@code wal_writer_delay}, so wait up to 5 s for it.
     */
    private boolean awaitFlushed(String lsn) throws SQLException {
        long deadline = System.nanoTime() + 5_000_000_000L;
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "/*bench*/ SELECT pg_current_wal_flush_lsn() >= ?::pg_lsn")) {
            ps.setString(1, lsn);
            while (true) {
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    if (rs.getBoolean(1)) {
                        return true;
                    }
                }
                if (System.nanoTime() > deadline) {
                    return false;
                }
                try {
                    Thread.sleep(20);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
        }
    }

    private boolean tryExecute(String sql, List<String> notes, String failure) {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute(sql);
            return true;
        } catch (SQLException e) {
            notes.add(failure + ": " + e.getMessage());
            return false;
        }
    }

    private boolean queryBoolean(String sql) {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() && rs.getBoolean(1);
        } catch (SQLException e) {
            return false;
        }
    }
}
