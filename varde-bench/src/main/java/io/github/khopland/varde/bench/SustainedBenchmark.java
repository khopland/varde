package io.github.khopland.varde.bench;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.bench.SustainedReport.Report;
import io.github.khopland.varde.bench.SustainedReport.Sample;
import io.github.khopland.varde.bench.SustainedReport.Step;
import io.github.khopland.varde.bench.SustainedReport.WorkerReport;
import io.github.khopland.varde.extension.InternalTopic;

import com.zaxxer.hikari.HikariDataSource;
import org.HdrHistogram.Histogram;
import org.jspecify.annotations.Nullable;

/**
 * Load runs: pushes at a fixed rate for a fixed time while workers drain, then reports what the load cost
 * Postgres per task, from statistics snapshots before and after the measured window, plus a time series.
 *
 * <p>The workload mixes a FIFO topic and a SINGULAR topic, and retries a share of first attempts after one
 * second so the scheduled path (fail, promote, claim again) carries load too.
 *
 * <p><b>Roles.</b> {@code --role=all} (the default) runs the producer and {@code --nodes} worker nodes in this
 * JVM. To spread the load over several JVMs (pods), start one {@code --role=producer} and any number of
 * {@code --role=worker}, all with the same {@code --run-id} and {@code --jdbc-url}. They coordinate through
 * {@code varde_bench.control}: the producer resets the schema, seeds any backlog, then marks the run
 * {@code ready}; workers wait for that before starting their nodes, and stop when the producer marks it
 * {@code done}. {@code merge} then combines the producer's bundle with the workers' latency histograms.
 *
 * <p><b>Latency</b> is push to handler start, measured from each task's intended push time (see
 * {@link LatencyRecorder}). Tasks pushed during {@code --warmup} aren't counted at all; tasks from the
 * backlog seeder count as executed but have no latency (they wait on purpose).
 */
final class SustainedBenchmark {

    private SustainedBenchmark() {}

    enum Role { ALL, PRODUCER, WORKER }

    record Options(
        Duration duration,
        int rate,
        int nodes,
        double singularShare,
        int singularKeys,
        double retryShare,
        int payloadBytes,
        Duration warmup,
        long seedReady,
        Role role,
        String runId,
        Duration sampleInterval,
        Duration statementsInterval,
        int concurrency,
        int batchSize,
        Duration drainTimeout,
        double deadLetterShare,
        boolean listen,
        int keepSucceededDays,
        Duration handlerTime,
        boolean batchHandler,
        Duration oldTransaction
    ) {
        Options {
            if (duration.isNegative() || duration.isZero()) {
                throw new IllegalArgumentException("duration must be positive: " + duration);
            }
            if (rate < 0) {
                throw new IllegalArgumentException("rate must not be negative: " + rate);
            }
            if (rate == 0 && seedReady == 0 && role != Role.WORKER) {
                throw new IllegalArgumentException("--rate=0 needs --seed-ready: there would be nothing to run");
            }
            if (payloadBytes < PAYLOAD_HEADER) {
                throw new IllegalArgumentException("payload must be at least " + PAYLOAD_HEADER + " bytes: " + payloadBytes);
            }
            if (keepSucceededDays < 0) {
                throw new IllegalArgumentException("--keep-succeeded-days must not be negative: " + keepSucceededDays);
            }
            if (handlerTime.isNegative()) {
                throw new IllegalArgumentException("--handler-ms must not be negative: " + handlerTime);
            }
            if (warmup.isNegative() || seedReady < 0) {
                throw new IllegalArgumentException("warmup and seed-ready must not be negative");
            }
            if (!(singularShare >= 0 && singularShare <= 1) || retryShare < 0 || deadLetterShare < 0
                || retryShare + deadLetterShare > 1) {
                throw new IllegalArgumentException("--singular-share must be in 0..1, and --retry-share plus "
                    + "--dead-letter-share at most 1");
            }
        }

        Options withRate(int newRate) {
            return new Options(duration, newRate, nodes, singularShare, singularKeys, retryShare, payloadBytes, warmup,
                seedReady, role, runId, sampleInterval, statementsInterval, concurrency, batchSize, drainTimeout,
                deadLetterShare, listen, keepSucceededDays, handlerTime, batchHandler, oldTransaction);
        }

        static Options of(Duration duration, int rate, int nodes) {
            return new Options(duration, rate, Math.max(1, nodes), 0.3, 1_000, 0.02, 256, Duration.ZERO, 0, Role.ALL,
                "local", Duration.ofSeconds(10), Duration.ofMinutes(5), 64, 16, Duration.ofMinutes(10), 0, true, 0,
                Duration.ZERO, false, Duration.ZERO);
        }

        /**
         * The load options from the command line: {@code --singular-share} (0.3), {@code --singular-keys} (1,000),
         * {@code --retry-share} (0.02, fail the first attempt and retry after 1 s),
         * {@code --dead-letter-share} (0: fail twice, then dead-letter),
         * {@code --listen=false} (workers poll instead of holding a {@code LISTEN} connection) and
         * {@code --keep-succeeded-days} (0, Varde's default: succeeded tasks leave no {@code task_outcome} row) and
         * {@code --handler-ms} (0: each handler call sleeps this long first, standing in for I/O, so
         * {@code --concurrency} matters as it does for a handler that calls another service; a batch handler sleeps once
         * per batch), {@code --handler=batch} (see {@link Claiming}) and {@code --old-transaction} (0: see
         * {@link OldTransaction}).
         */
        static Options from(VardeBenchmark.Config cfg, Duration duration) {
            double singular = 0.3;
            int singularKeys = 1_000;
            double retry = 0.02;
            double deadLetter = 0;
            boolean listen = true;
            int keepSucceededDays = 0;
            Duration handlerTime = Duration.ZERO;
            Duration oldTransaction = Duration.ZERO;
            Claiming claiming = Claiming.from(cfg.args());
            for (String arg : cfg.args()) {
                String value = arg.substring(arg.indexOf('=') + 1).trim();
                if (arg.startsWith("--singular-share=")) {
                    singular = Double.parseDouble(value);
                } else if (arg.startsWith("--singular-keys=")) {
                    singularKeys = Integer.parseInt(value);
                } else if (arg.startsWith("--retry-share=")) {
                    retry = Double.parseDouble(value);
                } else if (arg.startsWith("--dead-letter-share=")) {
                    deadLetter = Double.parseDouble(value);
                } else if (arg.startsWith("--listen=")) {
                    listen = Boolean.parseBoolean(value);
                } else if (arg.startsWith("--keep-succeeded-days=")) {
                    keepSucceededDays = Integer.parseInt(value);
                } else if (arg.startsWith("--handler-ms=")) {
                    handlerTime = Duration.ofNanos(Math.round(Double.parseDouble(value) * 1e6));
                } else if (arg.startsWith("--old-transaction=")) {
                    oldTransaction = BenchArgs.parseDuration(value);
                }
            }
            return new Options(duration, cfg.rate(), cfg.nodes(), singular, singularKeys, retry, 256, cfg.warmup(),
                cfg.seedReady(), cfg.role(), cfg.runId(), cfg.sampleInterval(), Duration.ofMinutes(5),
                claiming.concurrency(), claiming.batchSize(),
                Duration.ofMinutes(10), deadLetter, listen, keepSucceededDays, handlerTime, claiming.batchHandler(), oldTransaction);
        }
    }

    /**
     * Bytes 0-7: intended push time (epoch nanos); byte 8: the task's kind, {@link #WARMUP} (not counted),
     * {@link #MEASURED} (counted, latency recorded) or {@link #SEEDED} (counted, no latency: it waited on purpose).
     */
    static final int PAYLOAD_HEADER = 9;

    static final byte WARMUP = 0;
    static final byte MEASURED = 1;
    static final byte SEEDED = 2;

    /**
     * A stepped rate ({@code --ramp-step}): start at {@code --rate}, add {@code step} tasks/s every {@code every}, and
     * stop at the first step whose p99 is over {@code maxP99Ms}, once the ready backlog has grown by more than a
     * second of work for three steps in a row, when the producer falls behind, or at {@code --duration}.
     *
     * @param step tasks/s added per step
     * @param every how long each step lasts
     * @param maxP99Ms the p99 that ends the ramp
     */
    record Ramp(int step, Duration every, double maxP99Ms) {
        Ramp {
            if (step <= 0 || every.isNegative() || every.isZero() || maxP99Ms <= 0) {
                throw new IllegalArgumentException("--ramp-step, --ramp-every and --ramp-max-p99 must be positive");
            }
        }

        /** {@code --ramp-step=<n>} (required for a ramp), {@code --ramp-every} (5m), {@code --ramp-max-p99} (1000 ms). */
        static @Nullable Ramp from(List<String> args) {
            Integer step = null;
            Duration every = Duration.ofMinutes(5);
            double maxP99 = 1000;
            for (String arg : args) {
                String value = arg.substring(arg.indexOf('=') + 1);
                if (arg.startsWith("--ramp-step=")) {
                    step = Integer.parseInt(value.trim());
                } else if (arg.startsWith("--ramp-every=")) {
                    every = BenchArgs.parseDuration(value);
                } else if (arg.startsWith("--ramp-max-p99=")) {
                    maxP99 = Double.parseDouble(value.trim().replace("ms", ""));
                }
            }
            return step == null ? null : new Ramp(step, every, maxP99);
        }
    }

    /**
     * A transaction that reads once and then stays open, as a report or a backup does. Until it ends, vacuum can remove
     * nothing that was deleted after it began, so every claim meets more dead rows. It begins a fifth into the run.
     */
    private static final class OldTransaction implements AutoCloseable {
        private final DataSource ds;
        private final List<String> notes;
        private @Nullable Connection conn;

        OldTransaction(DataSource ds, List<String> notes) {
            this.ds = ds;
            this.notes = notes;
        }

        List<ScheduledFuture<?>> schedule(ScheduledExecutorService timer, Options opt) {
            long beginsAt = opt.duration().dividedBy(5).toMillis();
            notes.add("A transaction was held open for " + opt.oldTransaction().toSeconds() + " s, from "
                + TimeUnit.MILLISECONDS.toSeconds(beginsAt) + " s on.");
            return List.of(timer.schedule(this::begin, beginsAt, TimeUnit.MILLISECONDS),
                timer.schedule(this::close, beginsAt + opt.oldTransaction().toMillis(), TimeUnit.MILLISECONDS));
        }

        private synchronized void begin() {
            try {
                Connection opened = ds.getConnection();
                conn = opened;
                opened.setAutoCommit(false);
                opened.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
                try (Statement st = opened.createStatement()) {
                    st.execute("SELECT 1");
                }
            } catch (SQLException e) {
                notes.add("Could not hold a transaction open: " + e.getMessage());
            }
        }

        @Override
        public synchronized void close() {
            Connection held = conn;
            conn = null;
            if (held != null) {
                try (held) {
                    held.rollback();
                    held.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
                } catch (SQLException e) {
                    notes.add("The open transaction did not last: " + e.getMessage());
                }
            }
        }
    }

    private static final Duration WAL_WINDOW = Duration.ofSeconds(60);
    private static final TypeRef<byte[]> BYTES = TypeRef.of(byte[].class);
    private static final String FIFO = "sustained-fifo";
    private static final String SINGULAR = "sustained-singular";

    static Report run(VardeBenchmark.Config cfg, Options opt) throws Exception {
        return run(cfg, opt, Bundle.open(null, opt.runId(), "sustained", opt.role().name().toLowerCase(Locale.ROOT),
            List.of()), "sustained");
    }

    /** Runs the producer side ({@code all} or {@code producer}). */
    static Report run(VardeBenchmark.Config cfg, Options opt, Bundle bundle, String scenario) throws Exception {
        if (opt.role() == Role.WORKER) {
            throw new IllegalArgumentException("use runWorker for --role=worker");
        }
        Ramp ramp = Ramp.from(cfg.args());
        if (ramp != null && opt.role() != Role.ALL) {
            throw new IllegalArgumentException("--ramp-step needs --role=all: the ramp reads the workers' latency");
        }
        List<String> notes = Collections.synchronizedList(new ArrayList<>());
        try (BenchDb db = BenchDb.open(cfg)) {
            DataSource ds = db.raw();
            DataSource engineDs = db.dataSource();
            Varde migrator = Varde.builder(engineDs).nodeName("bench-migrate").processingEnabled(false).build();
            migrator.start();
            migrator.close();
            ClusterControl control = ClusterControl.create(ds, opt.runId());
            PostgresStatsCollector.prepareStatistics(ds, cfg.jdbcUrl() == null, notes);
            bundle.fingerprint(Fingerprint.collect(ds, cfg.fingerprintExtras()));

            WorkerState workers = new WorkerState(opt);
            Varde producer = Varde.builder(engineDs)
                .nodeName("bench-producer")
                .migrateSchema(false)
                .processingEnabled(false)
                .build();
            ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
            List<Varde> nodes = List.of();
            boolean nodesClosed = false;
            try (OldTransaction oldTransaction = new OldTransaction(ds, notes)) {
                producer.start();
                SustainedMonitor monitor = new SustainedMonitor(ds, bundle, workers.latency, notes,
                    opt.role() == Role.ALL ? workers.executed::get : null);

                // Seed the backlog before any worker runs, so it really is a backlog
                double seedSeconds = 0;
                if (opt.seedReady() > 0) {
                    monitor.phase("seed");
                    ScheduledFuture<?> seedSampling = sampler.scheduleAtFixedRate(monitor::sample, 0,
                        opt.sampleInterval().toMillis(), TimeUnit.MILLISECONDS);
                    long t0 = System.nanoTime();
                    seed(producer, opt, notes);
                    seedSeconds = (System.nanoTime() - t0) / 1e9;
                    seedSampling.cancel(false);
                }
                if (opt.role() == Role.ALL) {
                    nodes = workers.startNodes(engineDs, "bench-sustained-");
                }
                control.mark("ready");

                long startEpoch = LatencyRecorder.epochNanos();
                double warmupSeconds = 0;
                if (!opt.warmup().isZero() && opt.rate() > 0) {
                    monitor.phase("warmup");
                    ScheduledFuture<?> warmSampling = sampler.scheduleAtFixedRate(monitor::sample, 0,
                        opt.sampleInterval().toMillis(), TimeUnit.MILLISECONDS);
                    long t0 = System.nanoTime();
                    produce(producer, opt, startEpoch, startEpoch + opt.warmup().toNanos(), 0, WARMUP);
                    warmupSeconds = (System.nanoTime() - t0) / 1e9;
                    warmSampling.cancel(false);
                    startEpoch = LatencyRecorder.epochNanos();
                }

                workers.latency.reset();
                PostgresStatsCollector.Snapshot before = PostgresStatsCollector.Snapshot.take(ds);
                PostgresStatsCollector.resetStatements(ds);
                long roundTripsBefore = db.roundTrips();
                long startNs = System.nanoTime();
                monitor.start("run");
                List<ScheduledFuture<?>> timers = new ArrayList<>();
                timers.add(sampler.scheduleAtFixedRate(monitor::sample, 0, opt.sampleInterval().toMillis(),
                    TimeUnit.MILLISECONDS));
                timers.add(sampler.scheduleAtFixedRate(monitor::statements, opt.statementsInterval().toMillis(),
                    opt.statementsInterval().toMillis(), TimeUnit.MILLISECONDS));

                if (opt.oldTransaction().isPositive()) {
                    timers.addAll(oldTransaction.schedule(sampler, opt));
                }

                Duration windowStart = opt.duration().multipliedBy(2).dividedBy(5);
                AtomicReference<PostgresStatsCollector.@Nullable WalMark> windowMark = new AtomicReference<>();
                AtomicReference<PostgresStatsCollector.@Nullable WalWindow> window = new AtomicReference<>();
                AtomicLong measuredExecuted = workers.executed;
                if (opt.duration().compareTo(WAL_WINDOW.multipliedBy(2)) >= 0 && opt.role() == Role.ALL) {
                    timers.add(sampler.schedule(() -> windowMark.set(PostgresStatsCollector.WalMark.take(ds, measuredExecuted.get())),
                        windowStart.toMillis(), TimeUnit.MILLISECONDS));
                    // Decode the window as soon as it closes: on a long run its WAL is recycled soon after
                    timers.add(sampler.schedule(
                        () -> window.set(PostgresStatsCollector.WalWindow.read(ds, windowMark.get(), measuredExecuted.get(), notes)),
                        windowStart.plus(WAL_WINDOW).toMillis(), TimeUnit.MILLISECONDS));
                } else if (opt.role() == Role.ALL) {
                    notes.add("No WAL record window: runs shorter than 2 minutes skip it.");
                }

                long pushed = 0;
                RampOutcome rampOutcome = null;
                if (ramp != null) {
                    rampOutcome = ramp(producer, opt, ramp, startEpoch, monitor, workers);
                    pushed = rampOutcome.pushed();
                } else if (opt.rate() > 0) {
                    pushed = produce(producer, opt, startEpoch, startEpoch + opt.duration().toNanos(), 0, MEASURED);
                }
                long stopNs = System.nanoTime();
                monitor.phase("drain");
                // A ramp ends past the knee, and a seeded run with live pushes may still hold most of its seed
                Duration drainLimit = opt.rate() <= 0 ? opt.duration()
                    : ramp != null ? Duration.ofMinutes(30)
                    : opt.seedReady() > 0 ? opt.drainTimeout().plus(opt.duration()) : opt.drainTimeout();
                awaitDrained(ds, drainLimit);
                double drainSeconds = (System.nanoTime() - stopNs) / 1e9;
                double seconds = (opt.rate() > 0 ? stopNs : System.nanoTime()) - startNs;
                seconds /= 1e9;
                if (opt.rate() == 0) {
                    pushed = opt.seedReady();
                }
                control.mark("done");

                for (ScheduledFuture<?> timer : timers) {
                    timer.cancel(false);
                }
                sampler.shutdown();
                if (!sampler.awaitTermination(30, TimeUnit.SECONDS)) {
                    notes.add("Sampler did not stop within 30 s.");
                }
                monitor.sample();
                // Stop every node before the final snapshot so their last commits are counted
                nodesClosed = true;
                closeNodes(producer, nodes);
                long roundTrips = db.roundTrips() - roundTripsBefore;
                // Closing the pool's idle connections ends their backends, which flushes their statistics
                if (ds instanceof HikariDataSource hikari && hikari.getHikariPoolMXBean() != null) {
                    hikari.getHikariPoolMXBean().softEvictConnections();
                }
                Thread.sleep(1_500);
                PostgresStatsCollector.Snapshot after = PostgresStatsCollector.Snapshot.take(ds);
                if (monitor.missed.get() > 0) {
                    notes.add(monitor.missed.get() + " sample(s) failed.");
                }
                if (opt.role() == Role.PRODUCER) {
                    notes.add("Producer role: latency, executions and SINGULAR overlaps come from the workers' bundles "
                        + "(run merge). Per-task figures here divide by tasks pushed.");
                }

                PostgresStatsCollector.WalWindow walWindow = Optional.ofNullable(window.get()).orElse(PostgresStatsCollector.WalWindow.EMPTY);
                Histogram latency = workers.latency.total();
                long executed = opt.role() == Role.ALL ? workers.executed.get() : pushed;
                Report report = new Report(
                    scenario,
                    opt.role().name().toLowerCase(Locale.ROOT),
                    opt.runId(),
                    PostgresStatsCollector.serverVersion(ds),
                    PostgresStatsCollector.settings(ds),
                    opt,
                    seedSeconds,
                    seedSeconds > 0 ? opt.seedReady() / seedSeconds : 0,
                    warmupSeconds,
                    seconds,
                    pushed,
                    executed,
                    workers.retried.get(),
                    workers.deadLettered.get(),
                    drainSeconds,
                    LatencyRecorder.ms(latency, 50),
                    LatencyRecorder.ms(latency, 95),
                    LatencyRecorder.ms(latency, 99),
                    LatencyRecorder.ms(latency, 99.9),
                    LatencyRecorder.maxMs(latency),
                    latency.getTotalCount() > 0 ? LatencyRecorder.encode(latency) : null,
                    monitor.maxReady.get(),
                    monitor.maxRunQueueBytes.get(),
                    workers.overlaps.get(),
                    after.transactions() - before.transactions(),
                    after.walBytes() - before.walBytes(),
                    after.walRecords() - before.walRecords(),
                    after.walFpi() - before.walFpi(),
                    roundTrips,
                    PostgresStatsCollector.deleted(after, before, "task_outcome"),
                    PostgresStatsCollector.tableDiff(before, after),
                    PostgresStatsCollector.indexDiff(before, after, monitor.indexPeak),
                    PostgresStatsCollector.functionDiff(before, after),
                    PostgresStatsCollector.statements(ds, notes),
                    walWindow.tasks(),
                    walWindow.records(),
                    walWindow.relations(),
                    List.copyOf(notes),
                    monitor.samples(),
                    rampOutcome == null ? List.of() : rampOutcome.steps(),
                    rampOutcome == null ? null : rampOutcome.knee(),
                    rampOutcome == null ? null : rampOutcome.stop());
                if (cfg.dropAfter() && cfg.jdbcUrl() != null) {
                    BenchDb.dropSchemas(ds);
                }
                return report;
            } finally {
                sampler.shutdownNow();
                if (!nodesClosed) {
                    closeNodes(producer, nodes);
                }
            }
        }
    }

    /** Runs a {@code --role=worker} JVM until the producer marks the run done. */
    static WorkerReport runWorker(VardeBenchmark.Config cfg, Options opt, Bundle bundle, String scenario) throws Exception {
        List<String> notes = Collections.synchronizedList(new ArrayList<>());
        try (BenchDb db = BenchDb.open(cfg)) {
            DataSource ds = db.raw();
            ClusterControl control = ClusterControl.await(ds, opt.runId(), Duration.ofHours(12));
            control.awaitEvent("ready", Duration.ofHours(12));
            bundle.fingerprint(Fingerprint.collect(ds, cfg.fingerprintExtras()));
            WorkerState workers = new WorkerState(opt);
            List<Varde> nodes = workers.startNodes(db.dataSource(), "bench-worker-" + opt.runId() + "-");
            long startNs = System.nanoTime();
            long roundTripsBefore = db.roundTrips();
            long lastExecuted = 0;
            try {
                while (!control.has("done")) {
                    Thread.sleep(opt.sampleInterval().toMillis());
                    Histogram h = workers.latency.interval();
                    long executed = workers.executed.get();
                    double seconds = opt.sampleInterval().toMillis() / 1000.0;
                    bundle.series(new Sample((System.nanoTime() - startNs) / 1e9, "worker", 0, 0, 0,
                        (executed - lastExecuted) / seconds, LatencyRecorder.ms(h, 50), LatencyRecorder.ms(h, 99),
                        LatencyRecorder.maxMs(h), 0, 0, 0, 0, 0, null, loadAverage(), Map.of(), 0, Map.of()));
                    lastExecuted = executed;
                }
            } finally {
                for (Varde node : nodes) {
                    node.close();
                }
            }
            if (opt.nodes() > 1 || nodes.size() > 1) {
                notes.add("SINGULAR overlaps are checked within this JVM only.");
            }
            Histogram latency = workers.latency.total();
            return new WorkerReport(scenario, "worker", opt.runId(), nodes.size(), (System.nanoTime() - startNs) / 1e9,
                workers.executed.get(), workers.retried.get(), workers.deadLettered.get(), workers.overlaps.get(), LatencyRecorder.ms(latency, 50),
                LatencyRecorder.ms(latency, 99), LatencyRecorder.maxMs(latency),
                latency.getTotalCount() > 0 ? LatencyRecorder.encode(latency) : null, db.roundTrips() - roundTripsBefore,
                List.copyOf(notes));
        }
    }

    /** The worker side's counters and nodes, shared by {@code all} and {@code worker}. */
    private static final class WorkerState {
        final Options opt;
        final LatencyRecorder latency = new LatencyRecorder();
        final AtomicLong executed = new AtomicLong();
        final AtomicLong retried = new AtomicLong();
        final AtomicLong deadLettered = new AtomicLong();
        final AtomicInteger overlaps = new AtomicInteger();
        final Set<String> activeKeys = ConcurrentHashMap.newKeySet();

        final long handlerNanos;

        WorkerState(Options opt) {
            this.opt = opt;
            this.handlerNanos = opt.handlerTime().toNanos();
        }

        List<Varde> startNodes(DataSource engineDs, String namePrefix) {
            long retryThreshold = Math.round(opt.retryShare() * 10_000);
            long deadLetterThreshold = retryThreshold + Math.round(opt.deadLetterShare() * 10_000);
            Retention retention = Retention.defaults().withSucceeded(Duration.ofDays(opt.keepSucceededDays()));
            List<Varde> nodes = new ArrayList<>();
            for (int n = 0; n < opt.nodes(); n++) {
                Varde node = Varde.builder(engineDs)
                    .nodeName(namePrefix + n)
                    .migrateSchema(false)
                    .listenNotifications(opt.listen())
                    .internalTopic(topic(FIFO,
                        TopicOptions.builder().concurrency(opt.concurrency()).batchSize(opt.batchSize())
                            .retention(retention).build(),
                        retryThreshold, deadLetterThreshold, null))
                    .internalTopic(topic(SINGULAR,
                        TopicOptions.builder().ordering(Ordering.SINGULAR).concurrency(opt.concurrency())
                            .batchSize(opt.batchSize()).retention(retention).build(),
                        retryThreshold, deadLetterThreshold, activeKeys))
                    .build();
                node.start();
                nodes.add(node);
            }
            return nodes;
        }

        /**
         * A task handler that sleeps {@code --handler-ms} per task, or with {@code --handler=batch} a batch handler
         * that sleeps it once per claimed batch and then decides each task the same way.
         */
        private InternalTopic<byte[]> topic(
            String name, TopicOptions options, long retryThreshold, long deadLetterThreshold, @Nullable Set<String> keys
        ) {
            if (!opt.batchHandler()) {
                return InternalTopic.of(name, BYTES, options, task -> {
                    List<Task<byte[]>> one = List.of(task);
                    hold(keys, one);
                    try {
                        return pause()
                            ? decide(task, retryThreshold, deadLetterThreshold)
                            : Decision.retryAfter(Duration.ofSeconds(1), new InterruptedException());
                    } finally {
                        release(keys, one);
                    }
                });
            }
            return InternalTopic.batch(name, BYTES, options, batch -> {
                hold(keys, batch);
                try {
                    Map<Long, Decision> decisions = HashMap.newHashMap(batch.size());
                    boolean ran = pause();
                    for (Task<byte[]> task : batch) {
                        decisions.put(task.id(), ran
                            ? decide(task, retryThreshold, deadLetterThreshold)
                            : Decision.retryAfter(Duration.ofSeconds(1), new InterruptedException()));
                    }
                    return decisions;
                } finally {
                    release(keys, batch);
                }
            });
        }

        /** Marks the SINGULAR keys running, counting one already running as an overlap. */
        private void hold(@Nullable Set<String> keys, List<Task<byte[]>> tasks) {
            if (keys != null) {
                for (Task<byte[]> task : tasks) {
                    if (!keys.add(task.identifier())) {
                        overlaps.incrementAndGet();
                    }
                }
            }
        }

        private static void release(@Nullable Set<String> keys, List<Task<byte[]>> tasks) {
            if (keys != null) {
                for (Task<byte[]> task : tasks) {
                    keys.remove(task.identifier());
                }
            }
        }

        /** Sleeps {@code --handler-ms}; false if interrupted. */
        private boolean pause() {
            if (handlerNanos > 0) {
                try {
                    Thread.sleep(Duration.ofNanos(handlerNanos));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return true;
        }

        /**
         * Tasks are bucketed by a hash of their id: below {@code retryThreshold} (of 10,000) the first attempt fails
         * and retries after a second; from there to {@code deadLetterThreshold} the first two attempts fail and the
         * third goes to dead letters. Either way the task counts as executed once, when it is finished.
         */
        private Decision decide(Task<byte[]> task, long retryThreshold, long deadLetterThreshold) {
            byte[] payload = task.payload();
            byte kind = payload != null && payload.length >= PAYLOAD_HEADER ? payload[8] : WARMUP;
            long bucket = Math.floorMod(task.id() * 0x9E3779B97F4A7C15L, 10_000L);
            if (task.failures() == 0 && payload != null && kind != WARMUP) {
                if (kind == MEASURED) {
                    latency.recordSince(ByteBuffer.wrap(payload).getLong());
                }
                if (bucket < deadLetterThreshold) {
                    retried.incrementAndGet();
                    return Decision.retryAfter(Duration.ofSeconds(1), new IllegalStateException("varde-bench retry"));
                }
            } else if (kind != WARMUP && bucket >= retryThreshold && bucket < deadLetterThreshold) {
                if (task.failures() < 2) {
                    retried.incrementAndGet();
                    return Decision.retryAfter(Duration.ofSeconds(1), new IllegalStateException("varde-bench retry"));
                }
                deadLettered.incrementAndGet();
                executed.incrementAndGet();
                return Decision.deadLetter(new IllegalStateException("varde-bench dead letter"));
            }
            if (kind != WARMUP) {
                executed.incrementAndGet();
            }
            return Decision.success();
        }
    }

    private static void closeNodes(Varde producer, List<Varde> nodes) {
        producer.close();
        for (Varde node : nodes) {
            node.close();
        }
    }

    record RampOutcome(long pushed, List<Step> steps, @Nullable Integer knee, String stop) {}

    /** Runs {@link Ramp} steps from {@code startEpoch}; each step's intended push times follow on from the last. */
    private static RampOutcome ramp(
        Varde producer, Options opt, Ramp ramp, long startEpoch, SustainedMonitor monitor, WorkerState workers
    ) throws InterruptedException {
        List<Step> steps = new ArrayList<>();
        long endAll = startEpoch + opt.duration().toNanos();
        long stepStart = startEpoch;
        int rate = opt.rate();
        long pushed = 0;
        int growing = 0;
        long lastReady = -1;
        Integer knee = null;
        String stop;
        monitor.takeWindow();
        while (true) {
            long stepEnd = Math.min(stepStart + ramp.every().toNanos(), endAll);
            long executedBefore = workers.executed.get();
            long t0 = System.nanoTime();
            long n = produce(producer, opt.withRate(rate), stepStart, stepEnd, pushed, MEASURED);
            pushed += n;
            monitor.sample();
            Histogram window = monitor.takeWindow();
            double seconds = (System.nanoTime() - t0) / 1e9;
            long ready = monitor.lastReady();
            long target = (long) ((stepEnd - stepStart) / 1e9 * rate);
            double p99 = LatencyRecorder.ms(window, 99);
            boolean producerBehind = n < target * 0.95;
            boolean healthy = p99 <= ramp.maxP99Ms() && ready <= 2L * rate && !producerBehind;
            growing = lastReady >= 0 && ready > lastReady + rate ? growing + 1 : 0;
            Step step = new Step(rate, seconds, target, n, (workers.executed.get() - executedBefore) / seconds,
                LatencyRecorder.ms(window, 50), p99, LatencyRecorder.maxMs(window), ready, healthy);
            steps.add(step);
            System.out.printf(Locale.ROOT, "  step %,6d/s: pushed %,d of %,d, completed %,.0f/s, p50 %.1f ms, p99 %.1f ms, "
                + "ready %,d%s%n", rate, n, target, step.completedPerSec(), step.p50Ms(), p99, ready,
                healthy ? "" : "  (over the limit)");
            if (healthy) {
                knee = rate;
            }
            lastReady = ready;
            if (p99 > ramp.maxP99Ms()) {
                stop = String.format(Locale.ROOT, "p99 %.0f ms over %.0f ms at %d/s", p99, ramp.maxP99Ms(), rate);
                break;
            }
            if (growing >= 3) {
                stop = "ready backlog grew for 3 steps in a row at " + rate + "/s";
                break;
            }
            if (producerBehind) {
                stop = "the producer could not push " + rate + "/s (" + n + " of " + target + "): the harness is the limit";
                break;
            }
            if (stepEnd >= endAll) {
                stop = "reached --duration at " + rate + "/s";
                break;
            }
            stepStart = stepEnd;
            rate += ramp.step();
        }
        return new RampOutcome(pushed, List.copyOf(steps), knee, stop);
    }

    /**
     * Pushes at {@code opt.rate()} from {@code startEpoch} until {@code endEpoch}. Task {@code k} is due at
     * {@code startEpoch + k / rate} and carries that time, whenever it actually goes out.
     *
     * @return tasks pushed
     */
    static long produce(Varde producer, Options opt, long startEpoch, long endEpoch, long firstSeq, byte kind)
        throws InterruptedException {
        Random random = new Random(7);
        byte[] filler = new byte[opt.payloadBytes()];
        random.nextBytes(filler);
        int singularPerHundred = (int) Math.round(opt.singularShare() * 100);
        double nanosPerTask = 1e9 / opt.rate();
        long pushed = 0;
        long now;
        while ((now = LatencyRecorder.epochNanos()) < endEpoch) {
            long due = (long) ((now - startEpoch) / nanosPerTask);
            int n = (int) Math.min(due - pushed, 5_000);
            if (n <= 0) {
                Thread.sleep(1);
                continue;
            }
            List<TaskDraft<byte[]>> fifoBatch = new ArrayList<>(n);
            List<TaskDraft<byte[]>> singularBatch = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                long k = pushed + i;
                long seq = firstSeq + k;
                byte[] payload = payload(filler, startEpoch + (long) (k * nanosPerTask), kind);
                if (Math.floorMod(seq, 100) < singularPerHundred) {
                    singularBatch.add(TaskDraft.ofInternal(SINGULAR, BYTES, "s-" + Math.floorMod(seq, opt.singularKeys()), payload));
                } else {
                    fifoBatch.add(TaskDraft.ofInternal(FIFO, BYTES, "f-" + seq, payload));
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

    static byte[] payload(byte[] filler, long intendedEpochNanos, byte kind) {
        byte[] payload = filler.clone();
        ByteBuffer.wrap(payload).putLong(intendedEpochNanos).put(kind);
        return payload;
    }

    /** Pushes {@code opt.seedReady()} FIFO tasks from 8 threads in batches of 1,000, with no worker running. */
    private static void seed(Varde producer, Options opt, List<String> notes) throws Exception {
        byte[] filler = new byte[opt.payloadBytes()];
        new Random(11).nextBytes(filler);
        byte[] payload = payload(filler, 0, SEEDED);
        int threads = 8;
        AtomicLong next = new AtomicLong();
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(pool.submit(() -> {
                    long from;
                    while ((from = next.getAndAdd(1_000)) < opt.seedReady()) {
                        long to = Math.min(opt.seedReady(), from + 1_000);
                        List<TaskDraft<byte[]>> batch = new ArrayList<>((int) (to - from));
                        for (long i = from; i < to; i++) {
                            batch.add(TaskDraft.ofInternal(FIFO, BYTES, "seed-" + i, payload));
                        }
                        producer.pushAll(batch);
                    }
                    return null;
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
        } finally {
            pool.shutdownNow();
        }
        notes.add(String.format(Locale.ROOT, "Seeded %,d ready FIFO tasks before the run.", opt.seedReady()));
    }

    private static void awaitDrained(DataSource ds, Duration limit) throws Exception {
        long deadline = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < deadline) {
            if (queueSize(ds) == 0) {
                return;
            }
            Thread.sleep(200);
        }
        throw new IllegalStateException("Queue did not drain within " + limit);
    }

    private static long queueSize(DataSource ds) throws SQLException {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("/*bench*/ SELECT EXISTS (SELECT 1 FROM varde.run_queue)")) {
            rs.next();
            return rs.getBoolean(1) ? 1 : 0;
        }
    }

    /**
     * The load average per CPU of the host. The load average counts every CPU of the host, so it is divided by those
     * ({@code /sys/devices/system/cpu/online} on Linux), not by the CPUs a container's quota gives this JVM.
     */
    static double loadAverage() {
        double load = java.lang.management.ManagementFactory.getOperatingSystemMXBean().getSystemLoadAverage();
        return load < 0 ? -1 : load / hostCpus();
    }

    private static final int HOST_CPUS = readHostCpus();

    static int hostCpus() {
        return HOST_CPUS;
    }

    private static int readHostCpus() {
        try {
            String online = java.nio.file.Files.readString(java.nio.file.Path.of("/sys/devices/system/cpu/online"));
            return Math.max(1, countCpus(online));
        } catch (java.io.IOException | RuntimeException e) {
            return Runtime.getRuntime().availableProcessors();
        }
    }

    /** Counts the CPUs in a kernel CPU list such as {@code 0-3,6,8-9}. */
    static int countCpus(String list) {
        int n = 0;
        for (String part : list.trim().split(",", -1)) {
            int dash = part.indexOf('-');
            n += dash < 0 ? 1 : Integer.parseInt(part.substring(dash + 1)) - Integer.parseInt(part.substring(0, dash)) + 1;
        }
        return n;
    }
}
