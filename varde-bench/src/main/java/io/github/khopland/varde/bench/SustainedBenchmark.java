package io.github.khopland.varde.bench;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;

import com.zaxxer.hikari.HikariDataSource;
import org.jspecify.annotations.Nullable;

/**
 * Sustained-load benchmark: pushes at a fixed rate for a fixed time while workers drain, then reports what
 * the load cost Postgres per task, from statistics snapshots taken before and after the run.
 *
 * <p>The workload mixes a FIFO topic and a SINGULAR topic, and retries a small share of first attempts
 * after one second so the scheduled path (fail, promote, claim again) carries load too. It reports
 * end-to-end latency (push to handler start), transactions, WAL bytes and records, statement calls
 * ({@code pg_stat_statements}, when preloaded), any user function calls ({@code track_functions = pl}), table row
 * churn and autovacuum runs, {@code run_queue} index scans and sizes, and, from a 60-second
 * {@code pg_walinspect} window in steady state, WAL records per task by type (B-tree inserts are the
 * index tuples written).
 */
final class SustainedBenchmark {

    private SustainedBenchmark() {}

    record Options(
        Duration duration,
        int rate,
        int nodes,
        double singularShare,
        int singularKeys,
        double retryShare,
        int payloadBytes
    ) {
        Options {
            if (duration.isNegative() || duration.isZero()) {
                throw new IllegalArgumentException("duration must be positive: " + duration);
            }
            if (rate <= 0) {
                throw new IllegalArgumentException("rate must be positive: " + rate);
            }
        }

        static Options of(Duration duration, int rate, int nodes) {
            return new Options(duration, rate, Math.max(1, nodes), 0.3, 1_000, 0.02, 256);
        }
    }

    record TableStat(
        String table,
        long inserted,
        long updated,
        long hotUpdated,
        long deleted,
        long deadTuplesEnd,
        long autovacuums,
        long autoanalyzes
    ) {}

    record IndexStat(String index, long scans, long tuplesRead, long bytesEnd, long bytesPeak) {}

    record FunctionStat(String function, long calls, double totalMs) {}

    record StatementStat(String query, long calls, long rows, double meanMs) {}

    record WalRecordStat(String recordType, long count, long bytes) {}

    /** WAL block references in the window for one Varde relation (partitions roll up to their parent). */
    record WalRelationStat(String relation, String recordType, long count) {}

    record Sample(double seconds, long ready, long active, long scheduled, long runQueueBytes, long deadTuples) {}

    record Report(
        String server,
        Map<String, String> settings,
        Options options,
        double seconds,
        long pushed,
        long executed,
        long retried,
        double drainSecondsAfterStop,
        double p50Ms,
        double p95Ms,
        double p99Ms,
        double maxMs,
        long maxReady,
        long maxRunQueueBytes,
        int singularOverlaps,
        long transactions,
        long walBytes,
        long walRecords,
        long walFpi,
        long roundTrips,
        long purgedOutcomeRows,
        List<TableStat> tables,
        List<IndexStat> indexes,
        List<FunctionStat> functions,
        List<StatementStat> statements,
        long walWindowTasks,
        List<WalRecordStat> walWindow,
        List<WalRelationStat> walByRelation,
        List<String> notes,
        List<Sample> samples
    ) {
        double perTask(long value) {
            return value / (double) Math.max(1, executed);
        }
    }

    private static final Duration WAL_WINDOW = Duration.ofSeconds(60);

    static Report run(VardeBenchmark.Config cfg, Options opt) throws Exception {
        TopicRef<byte[]> fifo = TopicRef.of("sustained-fifo", byte[].class);
        TopicRef<byte[]> singular = TopicRef.of("sustained-singular", byte[].class);
        List<String> notes = Collections.synchronizedList(new ArrayList<>());

        try (VardeBenchmark.BenchDb db = VardeBenchmark.openDb(cfg)) {
            // Engines go through the round-trip counter (and --simulated-rtt-ms); measurement queries do not
            DataSource ds = db.raw();
            DataSource engineDs = db.dataSource();
            if (cfg.jdbcUrl() != null) {
                // An external database starts without the schema; the first worker node creates it
                Varde migrator = Varde.builder(engineDs).nodeName("bench-migrate").processingEnabled(false).build();
                migrator.start();
                migrator.close();
            }
            prepareStatistics(ds, cfg.jdbcUrl() == null, notes);

            Latency latency = new Latency();
            AtomicLong executed = new AtomicLong();
            AtomicLong retried = new AtomicLong();
            AtomicInteger overlaps = new AtomicInteger();
            Set<String> activeKeys = ConcurrentHashMap.newKeySet();
            long retryThreshold = Math.round(opt.retryShare() * 10_000);

            TaskHandler<byte[]> handler = task -> handle(task, latency, executed, retried, retryThreshold, null, null);
            TaskHandler<byte[]> singularHandler =
                task -> handle(task, latency, executed, retried, retryThreshold, activeKeys, overlaps);

            List<Varde> workers = new ArrayList<>();
            for (int n = 0; n < opt.nodes(); n++) {
                workers.add(Varde.builder(engineDs)
                    .nodeName("bench-sustained-" + n)
                    .migrateSchema(false)
                    .topic(fifo, TopicOptions.builder().concurrency(64).batchSize(16).build(), handler)
                    .topic(singular, TopicOptions.builder().ordering(Ordering.SINGULAR).concurrency(64).batchSize(16).build(),
                        singularHandler)
                    .build());
            }
            Varde producer = Varde.builder(engineDs)
                .nodeName("bench-sustained-producer")
                .migrateSchema(false)
                .processingEnabled(false)
                .build();

            ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
            boolean nodesClosed = false;
            try {
                for (Varde worker : workers) {
                    worker.start();
                }
                producer.start();

                Snapshot before = Snapshot.take(ds);
                resetStatements(ds);
                long roundTripsBefore = db.roundTrips();
                long startNs = System.nanoTime();
                List<Sample> samples = Collections.synchronizedList(new ArrayList<>());
                AtomicInteger missedSamples = new AtomicInteger();
                Map<String, Long> indexPeak = new ConcurrentHashMap<>();
                AtomicReference<long[]> maxima = new AtomicReference<>(new long[2]);
                ScheduledFuture<?> sampling = sampler.scheduleAtFixedRate(
                    () -> sample(ds, startNs, samples, indexPeak, maxima, missedSamples), 0, 5, TimeUnit.SECONDS);
                List<ScheduledFuture<?>> timers = new ArrayList<>();

                Duration windowStart = opt.duration().multipliedBy(2).dividedBy(5);
                AtomicReference<@Nullable WalMark> windowMark = new AtomicReference<>();
                AtomicReference<@Nullable WalWindow> window = new AtomicReference<>();
                if (opt.duration().compareTo(WAL_WINDOW.multipliedBy(2)) >= 0) {
                    timers.add(sampler.schedule(() -> windowMark.set(WalMark.take(ds, executed.get())),
                        windowStart.toMillis(), TimeUnit.MILLISECONDS));
                    // Decode the window as soon as it closes: on a long run its WAL is recycled soon after
                    timers.add(sampler.schedule(() -> window.set(WalWindow.read(ds, windowMark.get(), executed.get(), notes)),
                        windowStart.plus(WAL_WINDOW).toMillis(), TimeUnit.MILLISECONDS));
                } else {
                    notes.add("No WAL record window: runs shorter than 2 minutes skip it.");
                }

                long pushed = produce(producer, fifo, singular, opt, startNs);
                long stopNs = System.nanoTime();
                awaitDrained(ds, executed, pushed);
                double drainSeconds = (System.nanoTime() - stopNs) / 1e9;
                double seconds = (stopNs - startNs) / 1e9;

                sampling.cancel(false);
                for (ScheduledFuture<?> timer : timers) {
                    if (timer.cancel(false)) {
                        notes.add("The WAL record window did not finish before the run ended.");
                    }
                }
                sampler.shutdown();
                if (!sampler.awaitTermination(30, TimeUnit.SECONDS)) {
                    notes.add("Sampler did not stop within 30 s.");
                }
                // Stop every node before the final snapshot so their last commits are counted
                nodesClosed = true;
                closeNodes(producer, workers);
                long roundTrips = db.roundTrips() - roundTripsBefore;
                // Closing the pool's idle connections ends their backends, which flushes their statistics
                if (ds instanceof HikariDataSource hikari && hikari.getHikariPoolMXBean() != null) {
                    hikari.getHikariPoolMXBean().softEvictConnections();
                }
                Thread.sleep(1_500);
                Snapshot after = Snapshot.take(ds);
                if (missedSamples.get() > 0) {
                    notes.add(missedSamples.get() + " backlog sample(s) failed.");
                }

                WalWindow walWindow = Optional.ofNullable(window.get()).orElse(WalWindow.EMPTY);

                long[] max = maxima.get();
                return new Report(
                    serverVersion(ds),
                    settings(ds),
                    opt,
                    seconds,
                    pushed,
                    executed.get(),
                    retried.get(),
                    drainSeconds,
                    latency.percentileMs(50),
                    latency.percentileMs(95),
                    latency.percentileMs(99),
                    latency.maxMs(),
                    max[0],
                    max[1],
                    overlaps.get(),
                    after.transactions() - before.transactions(),
                    after.walBytes() - before.walBytes(),
                    after.walRecords() - before.walRecords(),
                    after.walFpi() - before.walFpi(),
                    roundTrips,
                    deleted(after, before, "task_outcome"),
                    tableDiff(before, after),
                    indexDiff(before, after, indexPeak),
                    functionDiff(before, after),
                    statements(ds, notes),
                    walWindow.tasks(),
                    walWindow.records(),
                    walWindow.relations(),
                    List.copyOf(notes),
                    List.copyOf(samples));
            } finally {
                sampler.shutdownNow();
                if (!nodesClosed) {
                    closeNodes(producer, workers);
                }
            }
        }
    }

    private static void closeNodes(Varde producer, List<Varde> workers) {
        producer.close();
        for (Varde worker : workers) {
            worker.close();
        }
    }

    private static Decision handle(
        Task<byte[]> task,
        Latency latency,
        AtomicLong executed,
        AtomicLong retried,
        long retryThreshold,
        @Nullable Set<String> activeKeys,
        @Nullable AtomicInteger overlaps
    ) {
        if (activeKeys != null && overlaps != null && !activeKeys.add(task.identifier())) {
            overlaps.incrementAndGet();
        }
        try {
            byte[] payload = task.payload();
            if (task.failures() == 0 && payload != null && payload.length >= Long.BYTES) {
                latency.record(System.nanoTime() - ByteBuffer.wrap(payload).getLong());
                if (Math.floorMod(task.id() * 0x9E3779B97F4A7C15L, 10_000L) < retryThreshold) {
                    retried.incrementAndGet();
                    return Decision.retryAfter(Duration.ofSeconds(1), new IllegalStateException("varde-bench retry"));
                }
            }
            executed.incrementAndGet();
            return Decision.success();
        } finally {
            if (activeKeys != null) {
                activeKeys.remove(task.identifier());
            }
        }
    }

    private static long produce(Varde producer, TopicRef<byte[]> fifo, TopicRef<byte[]> singular, Options opt, long startNs)
        throws InterruptedException {
        long endNs = startNs + opt.duration().toNanos();
        Random random = new Random(7);
        byte[] filler = new byte[Math.max(Long.BYTES, opt.payloadBytes())];
        random.nextBytes(filler);
        int singularPerHundred = (int) Math.round(opt.singularShare() * 100);
        long pushed = 0;
        long now;
        while ((now = System.nanoTime()) < endNs) {
            long due = (long) ((now - startNs) / 1e9 * opt.rate());
            int n = (int) Math.min(due - pushed, 5_000);
            if (n <= 0) {
                Thread.sleep(2);
                continue;
            }
            List<TaskDraft<byte[]>> fifoBatch = new ArrayList<>(n);
            List<TaskDraft<byte[]>> singularBatch = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                long seq = pushed + i;
                byte[] payload = filler.clone();
                ByteBuffer.wrap(payload).putLong(System.nanoTime());
                if (Math.floorMod(seq, 100) < singularPerHundred) {
                    singularBatch.add(TaskDraft.of(singular, "s-" + Math.floorMod(seq, opt.singularKeys()), payload));
                } else {
                    fifoBatch.add(TaskDraft.of(fifo, "f-" + seq, payload));
                }
            }
            if (!fifoBatch.isEmpty()) {
                producer.pushAll(fifoBatch);
            }
            if (!singularBatch.isEmpty()) {
                producer.pushAll(singularBatch);
            }
            pushed += n;
        }
        return pushed;
    }

    private static void awaitDrained(DataSource ds, AtomicLong executed, long pushed) throws Exception {
        long deadline = System.nanoTime() + Duration.ofMinutes(5).toNanos();
        while (System.nanoTime() < deadline) {
            if (executed.get() >= pushed && queueSize(ds) == 0) {
                return;
            }
            Thread.sleep(50);
        }
        throw new IllegalStateException("Queue did not drain within 5 minutes after the producer stopped");
    }

    private static long queueSize(DataSource ds) throws SQLException {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM varde.run_queue")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    // -------------------------------------------------------------------------------------------------
    // Statistics
    // -------------------------------------------------------------------------------------------------

    private static void prepareStatistics(DataSource ds, boolean embedded, List<String> notes) {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET track_functions = ''pl''', current_database()); END $$");
        } catch (SQLException e) {
            notes.add("Function statistics unavailable (track_functions): " + e.getMessage());
        }
        tryExecute(ds, "CREATE EXTENSION IF NOT EXISTS pg_walinspect", "pg_walinspect unavailable", notes);
        if (embedded) {
            // Keep the WAL window readable across checkpoints (our own throwaway server only)
            tryExecute(ds, "ALTER SYSTEM SET wal_keep_size = '1GB'", "wal_keep_size not set", notes);
            tryExecute(ds, "SELECT pg_reload_conf()", "reload failed", notes);
            notes.add("Embedded Postgres runs with fsync, synchronous_commit and full_page_writes off, so WAL "
                + "bytes have no full-page images; use --jdbc-url for production-like WAL numbers.");
        }
        if (statementsAvailable(ds)) {
            tryExecute(ds, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements", "pg_stat_statements unavailable", notes);
        } else {
            notes.add("pg_stat_statements is not in shared_preload_libraries; statement counts skipped.");
        }
        // New connections pick up the database-level track_functions setting
        if (ds instanceof HikariDataSource hikari && hikari.getHikariPoolMXBean() != null) {
            hikari.getHikariPoolMXBean().softEvictConnections();
        }
    }

    private static boolean statementsAvailable(DataSource ds) {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT current_setting('shared_preload_libraries') LIKE '%pg_stat_statements%'")) {
            rs.next();
            return rs.getBoolean(1);
        } catch (SQLException e) {
            return false;
        }
    }

    private static void resetStatements(DataSource ds) {
        if (statementsAvailable(ds)) {
            tryExecute(ds, "SELECT pg_stat_statements_reset()", "pg_stat_statements_reset failed", new ArrayList<>());
        }
    }

    private static void tryExecute(DataSource ds, String sql, String failure, List<String> notes) {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute(sql);
        } catch (SQLException e) {
            notes.add(failure + ": " + e.getMessage());
        }
    }

    private record TableRow(long ins, long upd, long hot, long del, long dead, long autovacuum, long autoanalyze) {}

    private record IndexRow(long scans, long tuplesRead, long bytes) {}

    private record FunctionRow(long calls, double totalMs) {}

    private record Snapshot(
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
                    "SELECT xact_commit + xact_rollback FROM pg_stat_database WHERE datname = current_database()")) {
                    rs.next();
                    xacts = rs.getLong(1);
                }
                long walBytes;
                long walRecords;
                long walFpi;
                try (ResultSet rs = st.executeQuery("SELECT wal_bytes::bigint, wal_records, wal_fpi FROM pg_stat_wal")) {
                    rs.next();
                    walBytes = rs.getLong(1);
                    walRecords = rs.getLong(2);
                    walFpi = rs.getLong(3);
                }
                Map<String, TableRow> tables = new LinkedHashMap<>();
                try (ResultSet rs = st.executeQuery("""
                    SELECT COALESCE(p.relname, c.relname)::text, sum(s.n_tup_ins), sum(s.n_tup_upd), sum(s.n_tup_hot_upd),
                           sum(s.n_tup_del), sum(s.n_dead_tup), sum(s.autovacuum_count), sum(s.autoanalyze_count)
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
                    SELECT indexrelname::text, idx_scan, idx_tup_read, pg_relation_size(indexrelid)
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
                    "SELECT funcname::text, sum(calls), sum(total_time) FROM pg_stat_user_functions "
                        + "WHERE schemaname = 'varde' GROUP BY 1 ORDER BY 1")) {
                    while (rs.next()) {
                        functions.put(rs.getString(1), new FunctionRow(rs.getLong(2), rs.getDouble(3)));
                    }
                }
                return new Snapshot(xacts, walBytes, walRecords, walFpi, tables, indexes, functions);
            }
        }
    }

    private record WalMark(String lsn, long executed) {
        static @Nullable WalMark take(DataSource ds, long executed) {
            try (Connection conn = ds.getConnection();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT pg_current_wal_insert_lsn()::text")) {
                rs.next();
                return new WalMark(rs.getString(1), executed);
            } catch (SQLException e) {
                return null;
            }
        }
    }

    private record WalWindow(long tasks, List<WalRecordStat> records, List<WalRelationStat> relations) {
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

    private static List<WalRecordStat> walStats(DataSource ds, String from, String to, List<String> notes) {
        List<WalRecordStat> out = new ArrayList<>();
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT "resource_manager/record_type", count, combined_size
                 FROM pg_get_wal_stats(?::pg_lsn, ?::pg_lsn, true)
                 WHERE count > 0
                 ORDER BY count DESC
                 """)) {
            ps.setString(1, from);
            ps.setString(2, to);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new WalRecordStat(rs.getString(1), rs.getLong(2), rs.getLong(3)));
                }
            }
        } catch (SQLException e) {
            notes.add("WAL record window unavailable (pg_walinspect, or WAL recycled; raise wal_keep_size): "
                + e.getMessage());
        }
        return out;
    }

    private static List<WalRelationStat> walByRelation(DataSource ds, String from, String to, List<String> notes) {
        List<WalRelationStat> out = new ArrayList<>();
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT COALESCE(p.relname, c.relname)::text, b.resource_manager || '/' || b.record_type, count(*)
                 FROM pg_get_wal_block_info(?::pg_lsn, ?::pg_lsn, false) b
                 JOIN pg_class c ON c.relfilenode = b.relfilenode
                 JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'varde'
                 LEFT JOIN pg_inherits i ON i.inhrelid = c.oid
                 LEFT JOIN pg_class p ON p.oid = i.inhparent
                 WHERE b.reldatabase = (SELECT oid FROM pg_database WHERE datname = current_database())
                 GROUP BY 1, 2
                 ORDER BY 3 DESC
                 """)) {
            ps.setString(1, from);
            ps.setString(2, to);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new WalRelationStat(rs.getString(1), rs.getString(2), rs.getLong(3)));
                }
            }
        } catch (SQLException e) {
            notes.add("WAL per-relation window unavailable: " + e.getMessage());
        }
        return out;
    }

    private static List<StatementStat> statements(DataSource ds, List<String> notes) {
        if (!statementsAvailable(ds)) {
            return List.of();
        }
        List<StatementStat> out = new ArrayList<>();
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("""
                 SELECT regexp_replace(query, '\\s+', ' ', 'g'), calls, rows, mean_exec_time
                 FROM pg_stat_statements
                 WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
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

    private static void sample(
        DataSource ds,
        long startNs,
        List<Sample> samples,
        Map<String, Long> indexPeak,
        AtomicReference<long[]> maxima,
        AtomicInteger missed
    ) {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            long ready;
            long active;
            long scheduled;
            long bytes;
            long dead;
            try (ResultSet rs = st.executeQuery("""
                SELECT count(*) FILTER (WHERE state = 0), count(*) FILTER (WHERE state = 1),
                       count(*) FILTER (WHERE state = 2), pg_total_relation_size('varde.run_queue'),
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
            try (ResultSet rs = st.executeQuery(
                "SELECT indexrelname::text, pg_relation_size(indexrelid) FROM pg_stat_user_indexes "
                    + "WHERE schemaname = 'varde' AND relname = 'run_queue'")) {
                while (rs.next()) {
                    indexPeak.merge(rs.getString(1), rs.getLong(2), Math::max);
                }
            }
            samples.add(new Sample((System.nanoTime() - startNs) / 1e9, ready, active, scheduled, bytes, dead));
            maxima.updateAndGet(m -> new long[] {Math.max(m[0], ready), Math.max(m[1], bytes)});
        } catch (SQLException e) {
            missed.incrementAndGet();
        }
    }

    private static List<TableStat> tableDiff(Snapshot before, Snapshot after) {
        List<TableStat> out = new ArrayList<>();
        after.tables().forEach((table, a) -> {
            TableRow b = Optional.ofNullable(before.tables().get(table)).orElse(new TableRow(0, 0, 0, 0, 0, 0, 0));
            out.add(new TableStat(table, a.ins() - b.ins(), a.upd() - b.upd(), a.hot() - b.hot(), a.del() - b.del(),
                a.dead(), a.autovacuum() - b.autovacuum(), a.autoanalyze() - b.autoanalyze()));
        });
        return out;
    }

    private static long deleted(Snapshot after, Snapshot before, String table) {
        TableRow a = after.tables().get(table);
        TableRow b = before.tables().get(table);
        return (a != null ? a.del() : 0) - (b != null ? b.del() : 0);
    }

    private static List<IndexStat> indexDiff(Snapshot before, Snapshot after, Map<String, Long> peak) {
        List<IndexStat> out = new ArrayList<>();
        after.indexes().forEach((index, a) -> {
            IndexRow b = Optional.ofNullable(before.indexes().get(index)).orElse(new IndexRow(0, 0, 0));
            out.add(new IndexStat(index, a.scans() - b.scans(), a.tuplesRead() - b.tuplesRead(), a.bytes(),
                Math.max(a.bytes(), peak.getOrDefault(index, 0L))));
        });
        out.sort(Comparator.comparingLong(IndexStat::scans).reversed());
        return out;
    }

    private static List<FunctionStat> functionDiff(Snapshot before, Snapshot after) {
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

    private static String serverVersion(DataSource ds) throws SQLException {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT current_setting('server_version')")) {
            rs.next();
            return "PostgreSQL " + rs.getString(1);
        }
    }

    private static Map<String, String> settings(DataSource ds) throws SQLException {
        Map<String, String> out = new LinkedHashMap<>();
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("""
                 SELECT name, setting || COALESCE(unit, '') FROM pg_settings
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

    /** End-to-end latency histogram with 0.1 ms buckets up to 60 s. */
    private static final class Latency {
        private static final int BUCKETS = 600_000;
        private final AtomicLongArray counts = new AtomicLongArray(BUCKETS + 1);
        private final AtomicLong total = new AtomicLong();
        private final AtomicLong maxNs = new AtomicLong();

        void record(long nanos) {
            long n = Math.max(0, nanos);
            counts.incrementAndGet((int) Math.min(BUCKETS, n / 100_000));
            total.incrementAndGet();
            maxNs.accumulateAndGet(n, Math::max);
        }

        double percentileMs(double pct) {
            long target = (long) Math.ceil(total.get() * pct / 100.0);
            long seen = 0;
            for (int i = 0; i <= BUCKETS; i++) {
                seen += counts.get(i);
                if (seen >= target && target > 0) {
                    return (i + 1) / 10.0;
                }
            }
            return 0.0;
        }

        double maxMs() {
            return maxNs.get() / 1e6;
        }
    }

    // -------------------------------------------------------------------------------------------------
    // Output
    // -------------------------------------------------------------------------------------------------

    static void print(Report r) {
        System.out.println();
        System.out.printf(Locale.ROOT, "Sustained run: %s, %d tasks/s target for %s, %d worker node(s)%n",
            r.server(), r.options().rate(), r.options().duration(), r.options().nodes());
        System.out.println("Settings: " + r.settings());
        System.out.printf(Locale.ROOT,
            "Pushed %,d, executed %,d (%.0f/s), retried %,d, drained %.1f s after the producer stopped%n",
            r.pushed(), r.executed(), r.executed() / r.seconds(), r.retried(), r.drainSecondsAfterStop());
        System.out.printf(Locale.ROOT, "Push-to-start latency: p50 %.1f ms, p95 %.1f ms, p99 %.1f ms, max %.1f ms%n",
            r.p50Ms(), r.p95Ms(), r.p99Ms(), r.maxMs());
        System.out.printf(Locale.ROOT, "Max ready backlog %,d, max run_queue size %.1f MB, SINGULAR overlaps %d%n",
            r.maxReady(), r.maxRunQueueBytes() / 1048576.0, r.singularOverlaps());
        System.out.printf(Locale.ROOT,
            "Per task: %.2f transactions, %.2f round trips, %.0f WAL bytes, %.1f WAL records, %.3f full-page images%n",
            r.perTask(r.transactions()), r.perTask(r.roundTrips()), r.perTask(r.walBytes()), r.perTask(r.walRecords()),
            r.perTask(r.walFpi()));
        System.out.printf(Locale.ROOT, "task_outcome rows purged by purgeShortRetention: %,d%n", r.purgedOutcomeRows());

        System.out.println();
        System.out.printf(Locale.ROOT, "%-34s %12s %10s %12s%n", "Function", "Calls", "Per task", "Total ms");
        for (FunctionStat f : r.functions()) {
            System.out.printf(Locale.ROOT, "%-34s %,12d %10.3f %,12.0f%n", f.function(), f.calls(), r.perTask(f.calls()),
                f.totalMs());
        }
        if (!r.statements().isEmpty()) {
            System.out.println();
            System.out.printf(Locale.ROOT, "%-80s %12s %10s %9s%n", "Statement (top by calls)", "Calls", "Per task", "Mean ms");
            for (StatementStat s : r.statements()) {
                String q = s.query().length() > 80 ? s.query().substring(0, 77) + "..." : s.query();
                System.out.printf(Locale.ROOT, "%-80s %,12d %10.3f %9.3f%n", q, s.calls(), r.perTask(s.calls()), s.meanMs());
            }
        }
        System.out.println();
        System.out.printf(Locale.ROOT, "%-14s %10s %10s %10s %10s %9s %8s %8s%n",
            "Table", "Ins/task", "Upd/task", "HOT %", "Del/task", "Dead end", "Autovac", "Autoanl");
        for (TableStat t : r.tables()) {
            double hot = t.updated() == 0 ? 0 : 100.0 * t.hotUpdated() / t.updated();
            System.out.printf(Locale.ROOT, "%-14s %10.3f %10.3f %9.1f%% %10.3f %,9d %8d %8d%n", t.table(),
                r.perTask(t.inserted()), r.perTask(t.updated()), hot, r.perTask(t.deleted()), t.deadTuplesEnd(),
                t.autovacuums(), t.autoanalyzes());
        }
        System.out.println();
        System.out.printf(Locale.ROOT, "%-34s %12s %10s %10s %10s%n", "run_queue index", "Scans", "Scans/task", "End KB", "Peak KB");
        for (IndexStat i : r.indexes()) {
            System.out.printf(Locale.ROOT, "%-34s %,12d %10.3f %10.0f %10.0f%n", i.index(), i.scans(), r.perTask(i.scans()),
                i.bytesEnd() / 1024.0, i.bytesPeak() / 1024.0);
        }
        if (!r.walWindow().isEmpty()) {
            System.out.println();
            System.out.printf(Locale.ROOT, "WAL records per task over a 60 s steady-state window (%,d tasks)%n", r.walWindowTasks());
            System.out.printf(Locale.ROOT, "%-34s %12s %12s%n", "Record type", "Per task", "Bytes/task");
            for (WalRecordStat w : r.walWindow().subList(0, Math.min(15, r.walWindow().size()))) {
                double tasks = Math.max(1, r.walWindowTasks());
                System.out.printf(Locale.ROOT, "%-34s %12.2f %12.0f%n", w.recordType(), w.count() / tasks, w.bytes() / tasks);
            }
        }
        if (!r.walByRelation().isEmpty()) {
            System.out.println();
            System.out.println("WAL block references per task by relation (same window; Btree/INSERT_LEAF = index tuples)");
            System.out.printf(Locale.ROOT, "%-34s %-28s %10s%n", "Relation", "Record type", "Per task");
            double tasks = Math.max(1, r.walWindowTasks());
            for (WalRelationStat w : r.walByRelation()) {
                if (w.count() / tasks >= 0.01) {
                    System.out.printf(Locale.ROOT, "%-34s %-28s %10.2f%n", w.relation(), w.recordType(), w.count() / tasks);
                }
            }
        }
        for (String note : r.notes()) {
            System.out.println("Note: " + note);
        }
        System.out.println();
    }

    static String toJson(Report r) {
        StringBuilder sb = new StringBuilder("{\n");
        field(sb, "server", r.server());
        sb.append("  \"settings\": {");
        int i = 0;
        for (Map.Entry<String, String> e : r.settings().entrySet()) {
            sb.append(i++ > 0 ? ", " : "").append(quote(e.getKey())).append(": ").append(quote(e.getValue()));
        }
        sb.append("},\n");
        sb.append(String.format(Locale.ROOT,
            "  \"durationSeconds\": %.1f, \"rate\": %d, \"nodes\": %d, \"pushed\": %d, \"executed\": %d, \"retried\": %d,%n"
                + "  \"drainSecondsAfterStop\": %.2f, \"p50Ms\": %.2f, \"p95Ms\": %.2f, \"p99Ms\": %.2f, \"maxMs\": %.2f,%n"
                + "  \"maxReady\": %d, \"maxRunQueueBytes\": %d, \"singularOverlaps\": %d,%n"
                + "  \"transactions\": %d, \"roundTrips\": %d, \"walBytes\": %d, \"walRecords\": %d, \"walFpi\": %d,%n"
                + "  \"purgedOutcomeRows\": %d,%n",
            r.seconds(), r.options().rate(), r.options().nodes(), r.pushed(), r.executed(), r.retried(),
            r.drainSecondsAfterStop(), r.p50Ms(), r.p95Ms(), r.p99Ms(), r.maxMs(), r.maxReady(), r.maxRunQueueBytes(),
            r.singularOverlaps(), r.transactions(), r.roundTrips(), r.walBytes(), r.walRecords(), r.walFpi(),
            r.purgedOutcomeRows()));
        array(sb, "functions", r.functions(), f -> String.format(Locale.ROOT,
            "{\"function\": %s, \"calls\": %d, \"totalMs\": %.1f}", quote(f.function()), f.calls(), f.totalMs()));
        array(sb, "statements", r.statements(), s -> String.format(Locale.ROOT,
            "{\"query\": %s, \"calls\": %d, \"rows\": %d, \"meanMs\": %.4f}", quote(s.query()), s.calls(), s.rows(), s.meanMs()));
        array(sb, "tables", r.tables(), t -> String.format(Locale.ROOT,
            "{\"table\": %s, \"inserted\": %d, \"updated\": %d, \"hotUpdated\": %d, \"deleted\": %d, \"deadTuplesEnd\": %d, "
                + "\"autovacuums\": %d, \"autoanalyzes\": %d}",
            quote(t.table()), t.inserted(), t.updated(), t.hotUpdated(), t.deleted(), t.deadTuplesEnd(), t.autovacuums(),
            t.autoanalyzes()));
        array(sb, "indexes", r.indexes(), x -> String.format(Locale.ROOT,
            "{\"index\": %s, \"scans\": %d, \"tuplesRead\": %d, \"bytesEnd\": %d, \"bytesPeak\": %d}",
            quote(x.index()), x.scans(), x.tuplesRead(), x.bytesEnd(), x.bytesPeak()));
        sb.append(String.format(Locale.ROOT, "  \"walWindowTasks\": %d,%n", r.walWindowTasks()));
        array(sb, "walWindow", r.walWindow(), w -> String.format(Locale.ROOT,
            "{\"recordType\": %s, \"count\": %d, \"bytes\": %d}", quote(w.recordType()), w.count(), w.bytes()));
        array(sb, "walByRelation", r.walByRelation(), w -> String.format(Locale.ROOT,
            "{\"relation\": %s, \"recordType\": %s, \"count\": %d}", quote(w.relation()), quote(w.recordType()), w.count()));
        array(sb, "notes", r.notes(), SustainedBenchmark::quote);
        sb.append("  \"samples\": [");
        for (int s = 0; s < r.samples().size(); s++) {
            Sample x = r.samples().get(s);
            sb.append(s > 0 ? ", " : "").append(String.format(Locale.ROOT,
                "{\"t\": %.1f, \"ready\": %d, \"active\": %d, \"scheduled\": %d, \"runQueueBytes\": %d, \"deadTuples\": %d}",
                x.seconds(), x.ready(), x.active(), x.scheduled(), x.runQueueBytes(), x.deadTuples()));
        }
        return sb.append("]\n}\n").toString();
    }

    private static void field(StringBuilder sb, String name, String value) {
        sb.append("  ").append(quote(name)).append(": ").append(quote(value)).append(",\n");
    }

    private static <T> void array(StringBuilder sb, String name, List<T> items, java.util.function.Function<T, String> fmt) {
        sb.append("  ").append(quote(name)).append(": [");
        for (int i = 0; i < items.size(); i++) {
            sb.append(i > 0 ? ",\n    " : "\n    ").append(fmt.apply(items.get(i)));
        }
        sb.append(items.isEmpty() ? "],\n" : "\n  ],\n");
    }

    private static String quote(String s) {
        StringBuilder sb = new StringBuilder("\"");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.append('"').toString();
    }
}
