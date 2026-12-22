package io.github.khopland.varde.bench;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import javax.sql.DataSource;

import io.github.khopland.varde.bench.SustainedReport.Sample;
import io.github.khopland.varde.bench.SustainedReport.StatementDelta;
import io.github.khopland.varde.bench.SustainedReport.StatementsSnapshot;

import org.HdrHistogram.Histogram;
import org.jspecify.annotations.Nullable;

/**
 * Samples the queue and server every {@code --sample-interval} and the top statements less often, for a sustained
 * run's time series.
 */
final class SustainedMonitor {
    private final DataSource ds;
    private final Bundle bundle;
    private final LatencyRecorder latency;
    private final List<String> notes;
    private final @Nullable LongSupplier executed;
    private final List<Sample> samples = Collections.synchronizedList(new ArrayList<>());
    final Map<String, Long> indexPeak = new ConcurrentHashMap<>();
    final AtomicLong maxReady = new AtomicLong();
    final AtomicLong maxRunQueueBytes = new AtomicLong();
    final AtomicInteger missed = new AtomicInteger();
    private volatile String phase = "run";
    private final long originNs = System.nanoTime();
    private final long walOrigin;
    private final @Nullable Long checkpointOrigin;
    private long lastCompleted = -1;
    private long lastSampleNs;
    private long lastReady;
    private final Map<String, Long> lastIndexReads = new java.util.HashMap<>();
    private final Histogram window = new Histogram(3);
    private final Map<Long, long[]> lastStatements = new HashMap<>();
    private final Map<Long, Double> lastStatementMs = new HashMap<>();

    /**
     * @param executed the local workers' execution count, or null when they run elsewhere: then completions are
     *     counted from {@code task_outcome} inserts, which miss successes unless succeeded outcomes are kept
     */
    SustainedMonitor(DataSource ds, Bundle bundle, LatencyRecorder latency, List<String> notes,
            @Nullable LongSupplier executed) throws SQLException {
        this.ds = ds;
        this.executed = executed;
        this.bundle = bundle;
        this.latency = latency;
        this.notes = notes;
        this.walOrigin = walPosition(ds);
        this.checkpointOrigin = checkpoints(ds);
    }

    void phase(String phase) {
        this.phase = phase;
    }

    void start(String phase) {
        this.phase = phase;
    }

    List<Sample> samples() {
        synchronized (samples) {
            return List.copyOf(samples);
        }
    }

    /** Latency recorded by the samples since the previous call (call {@link #sample()} first to include now). */
    synchronized Histogram takeWindow() {
        Histogram copy = window.copy();
        window.reset();
        return copy;
    }

    /** The ready backlog at the latest sample. */
    synchronized long lastReady() {
        return lastReady;
    }

    synchronized void sample() {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            long ready;
            long active;
            long scheduled;
            long bytes;
            long dead;
            try (ResultSet rs = st.executeQuery("""
                /*bench*/ SELECT count(*) FILTER (WHERE stage = 0 AND node_id IS NULL), count(*) FILTER (WHERE node_id IS NOT NULL),
                       count(*) FILTER (WHERE stage = 2), pg_total_relation_size('varde.run_queue'),
                       (SELECT n_dead_tup FROM pg_stat_user_tables WHERE relid = 'varde.run_queue'::regclass)
                FROM varde.run_queue
                """)) {
                rs.next();
                ready = rs.getLong(1);
                active = rs.getLong(2);
                scheduled = rs.getLong(3);
                bytes = rs.getLong(4);
                dead = rs.getLong(5);
            }
            long indexBytes = 0;
            // Index entries each run_queue index returned since the last sample: claims that walk dead
            // entries at the head of a queue index show up here long before they show up as latency
            Map<String, Long> indexReads = new java.util.TreeMap<>();
            try (ResultSet rs = st.executeQuery(
                "/*bench*/ SELECT indexrelname::text, pg_relation_size(indexrelid), idx_tup_read "
                    + "FROM pg_stat_user_indexes WHERE schemaname = 'varde' AND relname = 'run_queue'")) {
                while (rs.next()) {
                    String index = rs.getString(1);
                    indexPeak.merge(index, rs.getLong(2), Math::max);
                    indexBytes += rs.getLong(2);
                    Long previous = lastIndexReads.put(index, rs.getLong(3));
                    long delta = previous == null ? 0 : rs.getLong(3) - previous;
                    if (delta > 0) {
                        indexReads.put(index.replace("run_queue_", ""), delta);
                    }
                }
            }
            long completed;
            long autovacuums;
            try (ResultSet rs = st.executeQuery("""
                /*bench*/ SELECT COALESCE(sum(n_tup_ins) FILTER (WHERE COALESCE(p.relname, c.relname) = 'task_outcome'), 0),
                       COALESCE(sum(s.autovacuum_count), 0)
                FROM pg_stat_user_tables s
                JOIN pg_class c ON c.oid = s.relid
                LEFT JOIN pg_inherits i ON i.inhrelid = c.oid
                LEFT JOIN pg_class p ON p.oid = i.inhparent
                WHERE s.schemaname = 'varde'
                """)) {
                rs.next();
                LongSupplier local = executed;
                completed = local != null ? local.getAsLong() : rs.getLong(1);
                autovacuums = rs.getLong(2);
            }
            // What the database's active sessions wait on right now: "running" when on CPU, and autovacuum
            // workers apart. A stall shows up as a pile-up on one lock or I/O event.
            Map<String, Integer> waits = new java.util.TreeMap<>();
            double oldestXact = 0;
            try (ResultSet rs = st.executeQuery("""
                /*bench*/ SELECT CASE WHEN backend_type = 'autovacuum worker' THEN 'autovacuum/' ELSE '' END
                           || COALESCE(wait_event_type || ':' || wait_event, 'running'),
                       count(*)::int, COALESCE(max(EXTRACT(EPOCH FROM now() - xact_start)), 0)
                FROM pg_stat_activity
                WHERE datname = current_database() AND pid <> pg_backend_pid()
                  AND (state = 'active' OR backend_type = 'autovacuum worker'
                       OR state = 'idle in transaction')
                GROUP BY 1
                """)) {
                while (rs.next()) {
                    waits.put(rs.getString(1), rs.getInt(2));
                    oldestXact = Math.max(oldestXact, rs.getDouble(3));
                }
            }
            long now = System.nanoTime();
            double rate = lastCompleted < 0 || now == lastSampleNs ? 0
                : (completed - lastCompleted) / ((now - lastSampleNs) / 1e9);
            lastCompleted = completed;
            lastSampleNs = now;
            Histogram h = latency.interval();
            window.add(h);
            lastReady = ready;
            Long cp = checkpoints(ds);
            Long cpOrigin = checkpointOrigin;
            Sample s = new Sample((now - originNs) / 1e9, phase, ready, active, scheduled, rate,
                LatencyRecorder.ms(h, 50), LatencyRecorder.ms(h, 99), LatencyRecorder.maxMs(h), bytes, indexBytes, dead,
                autovacuums, walPosition(ds) - walOrigin, cp == null || cpOrigin == null ? null : cp - cpOrigin,
                SustainedBenchmark.loadAverage(), Collections.unmodifiableMap(waits), oldestXact,
                Collections.unmodifiableMap(indexReads));
            samples.add(s);
            bundle.series(s);
            maxReady.accumulateAndGet(ready, Math::max);
            maxRunQueueBytes.accumulateAndGet(bytes, Math::max);
        } catch (SQLException e) {
            missed.incrementAndGet();
        }
    }

    /** Writes the 20 statements with the most execution time since the previous snapshot. */
    synchronized void statements() {
        if (!PostgresStatsCollector.statementsAvailable(ds)) {
            return;
        }
        List<StatementDelta> deltas = new ArrayList<>();
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("""
                 /*bench*/ SELECT queryid, left(regexp_replace(query, '\\s+', ' ', 'g'), 300), calls, rows,
                        total_exec_time, shared_blks_hit + shared_blks_read
                 FROM pg_stat_statements
                 WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                   AND query NOT LIKE '/*bench*/%'
                 """)) {
            while (rs.next()) {
                long id = rs.getLong(1);
                long calls = rs.getLong(3);
                long rows = rs.getLong(4);
                double ms = rs.getDouble(5);
                long buffers = rs.getLong(6);
                long[] prev = lastStatements.getOrDefault(id, new long[3]);
                double prevMs = lastStatementMs.getOrDefault(id, 0.0);
                long dCalls = calls - prev[0];
                if (dCalls > 0) {
                    deltas.add(new StatementDelta(rs.getString(2), dCalls, rows - prev[1], ms - prevMs,
                        (ms - prevMs) / dCalls, buffers - prev[2]));
                }
                lastStatements.put(id, new long[] {calls, rows, buffers});
                lastStatementMs.put(id, ms);
            }
        } catch (SQLException e) {
            notes.add("Statement snapshot failed: " + e.getMessage());
            return;
        }
        deltas.sort(Comparator.comparingDouble(StatementDelta::totalMs).reversed());
        bundle.statements(new StatementsSnapshot((System.nanoTime() - originNs) / 1e9,
            List.copyOf(deltas.subList(0, Math.min(20, deltas.size())))));
    }

    private static long walPosition(DataSource ds) throws SQLException {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                 "/*bench*/ SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static @Nullable Long checkpoints(DataSource ds) {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                 "/*bench*/ SELECT num_timed + num_requested FROM pg_stat_checkpointer")) {
            rs.next();
            return rs.getLong(1);
        } catch (SQLException e) {
            return null;
        }
    }
}
